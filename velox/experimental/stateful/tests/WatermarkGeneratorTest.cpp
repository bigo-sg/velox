/*
 * Copyright (c) Facebook, Inc. and its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "velox/experimental/stateful/WatermarkGenerator.h"
#include "velox/experimental/stateful/StatefulOperator.h"
#include "velox/experimental/stateful/StatefulPlanNode.h"
#include "velox/experimental/stateful/StatefulPlanner.h"
#include "velox/experimental/stateful/StatefulTask.h"
#include "velox/experimental/stateful/WatermarkAssigner.h"
#include "velox/experimental/stateful/WatermarkSource.h"
#include "velox/experimental/stateful/window/TimeWindowUtil.h"

#include <folly/ScopeGuard.h>
#include <folly/init/Init.h>
#include <folly/synchronization/Baton.h>
#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <tuple>
#include <utility>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/core/PlanFragment.h"
#include "velox/exec/Driver.h"
#include "velox/exec/Task.h"
#include "velox/exec/Values.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"

namespace facebook::velox::stateful::test {
namespace {

class NullableWatermarkProjectionOperator : public exec::Operator {
 public:
  explicit NullableWatermarkProjectionOperator(exec::DriverCtx* driverCtx)
      : Operator(
            driverCtx,
            ROW({"timestamp"}, {BIGINT()}),
            0,
            "nullable_watermark_projection",
            "NullableWatermarkProjection") {}

  bool needsInput() const override {
    return !input_;
  }

  void addInput(RowVectorPtr input) override {
    input_ = std::move(input);
  }

  RowVectorPtr getOutput() override {
    VELOX_CHECK_NOT_NULL(input_);
    const auto size = input_->size();
    auto* values = input_->childAt(0)->asFlatVector<int64_t>();
    auto outputVector = BaseVector::create(BIGINT(), size, input_->pool());
    auto* output = outputVector->asFlatVector<int64_t>();
    for (vector_size_t i = 0; i < size; ++i) {
      if (size > 1 && i == 1) {
        output->setNull(i, true);
      } else {
        output->set(i, values->valueAt(i));
      }
    }
    auto pool = input_->pool();
    input_.reset();
    return std::make_shared<RowVector>(
        pool,
        ROW({"timestamp"}, {BIGINT()}),
        nullptr,
        size,
        std::vector<VectorPtr>{outputVector});
  }

  exec::BlockingReason isBlocked(ContinueFuture*) override {
    return exec::BlockingReason::kNotBlocked;
  }

  bool isFinished() override {
    return false;
  }

 private:
  RowVectorPtr input_;
};

class TimestampProjectionOperator : public exec::Operator {
 public:
  explicit TimestampProjectionOperator(exec::DriverCtx* driverCtx)
      : Operator(
            driverCtx,
            ROW({"timestamp"}, {BIGINT()}),
            0,
            "timestamp_projection",
            "TimestampProjection") {}

  bool needsInput() const override {
    return !input_;
  }

  void addInput(RowVectorPtr input) override {
    input_ = std::move(input);
  }

  RowVectorPtr getOutput() override {
    if (!input_) {
      return nullptr;
    }
    auto output = std::make_shared<RowVector>(
        input_->pool(),
        outputType_,
        nullptr,
        input_->size(),
        std::vector<VectorPtr>{input_->childAt(0)});
    input_.reset();
    return output;
  }

  exec::BlockingReason isBlocked(ContinueFuture*) override {
    return exec::BlockingReason::kNotBlocked;
  }

  bool isFinished() override {
    return false;
  }

 private:
  RowVectorPtr input_;
};

class BufferedFinishProjectionOperator : public TimestampProjectionOperator {
 public:
  BufferedFinishProjectionOperator(
      exec::DriverCtx* driverCtx,
      RowVectorPtr tail)
      : TimestampProjectionOperator(driverCtx), tail_(std::move(tail)) {}

  void noMoreInput() override {
    TimestampProjectionOperator::noMoreInput();
    finishing_ = true;
  }

  RowVectorPtr getOutput() override {
    return finishing_ ? std::exchange(tail_, nullptr)
                      : TimestampProjectionOperator::getOutput();
  }

  bool isFinished() override {
    return finishing_ && !tail_;
  }

 private:
  RowVectorPtr tail_;
  bool finishing_{false};
};

class QueuedOutputOperator : public exec::Operator {
 public:
  QueuedOutputOperator(
      exec::DriverCtx* driverCtx,
      std::vector<RowVectorPtr> outputs,
      std::string planNodeId = "queued_output")
      : Operator(
            driverCtx,
            ROW({"timestamp"}, {BIGINT()}),
            0,
            std::move(planNodeId),
            "QueuedOutput"),
        outputs_(std::move(outputs)) {}

  bool needsInput() const override {
    return false;
  }

  void addInput(RowVectorPtr) override {}

  RowVectorPtr getOutput() override {
    if (nextOutput_ >= outputs_.size()) {
      return nullptr;
    }
    return outputs_[nextOutput_++];
  }

  exec::BlockingReason isBlocked(ContinueFuture*) override {
    return exec::BlockingReason::kNotBlocked;
  }

  bool isFinished() override {
    return nextOutput_ >= outputs_.size();
  }

 private:
  std::vector<RowVectorPtr> outputs_;
  size_t nextOutput_{0};
};

class BlockingOutputOperator : public exec::Operator {
 public:
  BlockingOutputOperator(exec::DriverCtx* driverCtx, RowVectorPtr firstOutput)
      : Operator(
            driverCtx,
            ROW({"timestamp"}, {BIGINT()}),
            0,
            "blocking_output",
            "BlockingOutput"),
        firstOutput_(std::move(firstOutput)) {}

  bool needsInput() const override {
    return false;
  }

  void addInput(RowVectorPtr) override {}

  RowVectorPtr getOutput() override {
    if (firstOutput_) {
      return std::move(firstOutput_);
    }
    return nullptr;
  }

  exec::BlockingReason isBlocked(ContinueFuture* future) override {
    auto [promise, blockedFuture] = makeVeloxContinuePromiseContract(
        "WatermarkGeneratorTest.BlockingOutputOperator");
    promises_.push_back(std::move(promise));
    *future = std::move(blockedFuture);
    return exec::BlockingReason::kWaitForConnector;
  }

  bool isFinished() override {
    return false;
  }

 private:
  RowVectorPtr firstOutput_;
  std::vector<ContinuePromise> promises_;
};

class NoOutputOperator : public exec::Operator {
 public:
  explicit NoOutputOperator(exec::DriverCtx* driverCtx)
      : Operator(
            driverCtx,
            ROW({"timestamp"}, {BIGINT()}),
            0,
            "spy_target",
            "SpyTarget") {}

  bool needsInput() const override {
    return true;
  }

  void addInput(RowVectorPtr) override {}

  RowVectorPtr getOutput() override {
    return nullptr;
  }

  exec::BlockingReason isBlocked(ContinueFuture*) override {
    return exec::BlockingReason::kNotBlocked;
  }

  bool isFinished() override {
    return false;
  }
};

class SpyStatefulOperator : public StatefulOperator {
 public:
  explicit SpyStatefulOperator(exec::DriverCtx* driverCtx)
      : StatefulOperator(std::make_unique<NoOutputOperator>(driverCtx), {}) {}

  void addInput(StreamElementPtr input) override {
    if (input->isRecord()) {
      ++numRecords_;
      events_.push_back("record");

      auto record = std::static_pointer_cast<StreamRecord>(input);
      recordSizes_.push_back(record->record()->size());
    }
  }

  void advance() override {}

  void processWatermark(int64_t timestamp) override {
    events_.push_back("watermark");
    watermarks_.push_back(timestamp);
  }

  void processWatermarkStatus(bool idle) override {
    events_.push_back(idle ? "idle" : "active");
    watermarkStatuses_.push_back(idle);
  }

  size_t numRecords() const {
    return numRecords_;
  }

  const std::vector<int64_t>& watermarks() const {
    return watermarks_;
  }

  const std::vector<std::string>& events() const {
    return events_;
  }

  const std::vector<bool>& watermarkStatuses() const {
    return watermarkStatuses_;
  }

  const std::vector<vector_size_t>& recordSizes() const {
    return recordSizes_;
  }

 private:
  size_t numRecords_{0};
  std::vector<std::string> events_;
  std::vector<vector_size_t> recordSizes_;
  std::vector<int64_t> watermarks_;
  std::vector<bool> watermarkStatuses_;
};

class WatermarkGeneratorTest : public exec::test::OperatorTestBase {
 protected:
  void SetUp() override {
    OperatorTestBase::SetUp();

    core::PlanFragment planFragment;
    planFragment.planNode = std::make_shared<core::ValuesNode>(
        core::PlanNodeId{"values"}, std::vector<RowVectorPtr>{batch({0})});
    executor_ = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    task_ = exec::Task::create(
        "WatermarkGeneratorTest_task",
        std::move(planFragment),
        0,
        core::QueryCtx::create(executor_.get()),
        exec::Task::ExecutionMode::kParallel);
    driver_ = exec::Driver::testingCreate();
    driverCtx_ = std::make_unique<exec::DriverCtx>(task_, 0, 0, 0, 0);
    driverCtx_->driver = driver_.get();
  }

  void TearDown() override {
    driverCtx_.reset();
    driver_.reset();
    task_.reset();
    executor_.reset();
    OperatorTestBase::TearDown();
  }

  RowVectorPtr batch(const std::vector<int64_t>& timestamps) {
    return makeRowVector({makeFlatVector<int64_t>(timestamps)});
  }

  RowVectorPtr nullableBatch(
      const std::vector<std::optional<int64_t>>& timestamps) {
    return makeRowVector({makeNullableFlatVector<int64_t>(timestamps)});
  }

  WatermarkGenerator makeGenerator(int64_t watermarkInterval) {
    return WatermarkGenerator(
        std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
        0,
        watermarkInterval);
  }

  std::shared_ptr<StatefulTask> makeWatermarkTask(
      size_t batchCount,
      int64_t timestamp,
      int64_t watermarkInterval,
      core::QueryConfig queryConfig = core::QueryConfig{{}}) {
    const auto rows = batch({timestamp});
    auto values = std::make_shared<core::ValuesNode>(
        "values", std::vector<RowVectorPtr>(batchCount, rows));
    std::shared_ptr<const core::ProjectNode> project =
        std::make_shared<core::ProjectNode>(
            "projection",
            std::vector<std::string>{"timestamp"},
            std::vector<core::TypedExprPtr>{
                std::make_shared<core::FieldAccessTypedExpr>(
                    BIGINT(), rows->type()->asRow().nameOf(0))},
            values);
    auto assigner = std::make_shared<WatermarkAssignerNode>(
        "assigner", project, 0, 0, watermarkInterval);
    auto target = std::make_shared<StatefulPlanNode>(
        assigner, std::vector<core::PlanNodePtr>{});
    core::PlanFragment fragment;
    fragment.planNode = std::make_shared<StatefulPlanNode>(
        values, std::vector<core::PlanNodePtr>{target});
    return StatefulTask::create(
        "watermark-task",
        std::move(fragment),
        core::QueryCtx::create(nullptr, std::move(queryConfig)));
  }

  std::shared_ptr<folly::CPUThreadPoolExecutor> executor_;
  std::shared_ptr<exec::Task> task_;
  std::shared_ptr<exec::Driver> driver_;
  std::unique_ptr<exec::DriverCtx> driverCtx_;
};

// Verifies that WatermarkGenerator only emits after max event time crosses
// lastWatermark + watermarkInterval.
TEST_F(WatermarkGeneratorTest, emitsOnlyWhenIntervalIsCrossed) {
  auto generator = makeGenerator(1'000);

  EXPECT_EQ(std::nullopt, generator.generate(batch({100, 200})));
  EXPECT_EQ(200, generator.currentWatermark());
  EXPECT_EQ(watermark::kInitialSourceWatermark, generator.lastWatermark());

  EXPECT_EQ(std::nullopt, generator.generate(batch({800})));
  EXPECT_EQ(800, generator.currentWatermark());
  EXPECT_EQ(watermark::kInitialSourceWatermark, generator.lastWatermark());

  EXPECT_EQ(1001, generator.generate(batch({1001})));
  EXPECT_EQ(1001, generator.currentWatermark());
  EXPECT_EQ(1001, generator.lastWatermark());
}

TEST_F(WatermarkGeneratorTest, eagerThresholdHandlesFullTimestampRange) {
  const auto values = batch({watermark::kMaxWatermark});
  const auto projection = watermark::decodeWatermarkProjection(values);
  std::vector<int64_t> emitted;
  EXPECT_EQ(
      watermark::kMaxWatermark,
      watermark::extractWatermark(
          projection,
          /*currentWatermark=*/-1,
          /*lastWatermark=*/-1,
          /*watermarkInterval=*/1'000,
          [&](int64_t timestamp, vector_size_t) {
            emitted.push_back(timestamp);
          }));
  EXPECT_EQ((std::vector<int64_t>{watermark::kMaxWatermark}), emitted);
}

// Verifies that a previously emitted watermark is not emitted again for
// later batches that do not cross the next interval.
TEST_F(WatermarkGeneratorTest, doesNotRepeatPreviousWatermark) {
  auto generator = makeGenerator(1'000);

  EXPECT_EQ(1'500, generator.generate(batch({1'500})));
  EXPECT_EQ(std::nullopt, generator.generate(batch({1'200})));
  EXPECT_EQ(std::nullopt, generator.generate(batch({1'900})));
  EXPECT_EQ(2'501, generator.generate(batch({2'501})));
}

// Verifies Flink's periodic path: small progress that does not cross the
// interval is emitted by advancePending().
TEST_F(WatermarkGeneratorTest, advancePendingEmitsSmallProgress) {
  auto generator = makeGenerator(1'000);

  EXPECT_EQ(std::nullopt, generator.generate(batch({500})));
  EXPECT_EQ(500, generator.currentWatermark());
  EXPECT_EQ(watermark::kInitialSourceWatermark, generator.lastWatermark());

  EXPECT_EQ(500, generator.advancePending());
  EXPECT_EQ(500, generator.lastWatermark());
  EXPECT_EQ(std::nullopt, generator.advancePending());
}

// Verifies that when one batch crosses multiple intervals, generate() returns
// the last watermark emitted from that batch.
TEST_F(WatermarkGeneratorTest, returnsLastWatermarkEmittedWithinBatch) {
  auto generator = makeGenerator(1'000);

  EXPECT_EQ(4'000, generator.generate(batch({1'100, 2'500, 4'000})));
  EXPECT_EQ(4'000, generator.currentWatermark());
  EXPECT_EQ(4'000, generator.lastWatermark());
}

TEST_F(WatermarkGeneratorTest, nullProjectedWatermarksLeaveInitialProgress) {
  auto generator = makeGenerator(1'000);
  EXPECT_EQ(std::nullopt, generator.generate(nullableBatch({std::nullopt})));
  EXPECT_EQ(watermark::kInitialSourceWatermark, generator.currentWatermark());
  EXPECT_EQ(std::nullopt, generator.advancePending());
}

TEST_F(WatermarkGeneratorTest, rejectsNullRowtimeInDictionaryBase) {
  auto rowtime = makeNullableFlatVector<int64_t>({100, std::nullopt});
  auto wrapped =
      BaseVector::wrapInDictionary(nullptr, makeIndices({1, 0}), 2, rowtime);
  VELOX_ASSERT_THROW(
      watermark::validateRowtimeNoNulls(makeRowVector({wrapped}), 0),
      "RowTime field should not be null");
}

TEST_F(WatermarkGeneratorTest, readsEncodedBigintProjections) {
  WatermarkGenerator generator(
      std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
      0,
      1'000);
  EXPECT_EQ(
      2'000,
      generator.generate(makeRowVector({makeConstant<int64_t>(2'000, 3)})));

  auto timestamps = makeNullableFlatVector<int64_t>({4'000, std::nullopt});
  auto wrapped =
      BaseVector::wrapInDictionary(nullptr, makeIndices({1, 0}), 2, timestamps);
  EXPECT_EQ(4'000, generator.generate(makeRowVector({wrapped})));
  EXPECT_EQ(
      std::nullopt,
      generator.generate(makeRowVector(
          {BaseVector::createNullConstant(BIGINT(), 3, pool())})));
}

TEST_F(WatermarkGeneratorTest, convertsLegacyTimestampProjectionsToMillis) {
  auto timestamps = makeNullableFlatVector<Timestamp>(
      {Timestamp::fromMillis(1'234),
       std::nullopt,
       Timestamp::fromMillis(2'001)});
  auto projection =
      watermark::decodeWatermarkProjection(makeRowVector({timestamps}));
  std::vector<std::pair<int64_t, vector_size_t>> emitted;
  const auto current = watermark::extractWatermark(
      projection, 0, 0, 1'000, [&](int64_t millis, vector_size_t index) {
        emitted.emplace_back(millis, index);
      });
  EXPECT_EQ(2'001, current);
  EXPECT_EQ(
      (std::vector<std::pair<int64_t, vector_size_t>>{{1'234, 0}}), emitted);
}

TEST_F(WatermarkGeneratorTest, skipsNullProjectedWatermark) {
  WatermarkGenerator generator(
      std::make_unique<NullableWatermarkProjectionOperator>(driverCtx_.get()),
      0,
      1'000);
  generator.initialize();

  EXPECT_EQ(2'000, generator.generate(batch({100, 200, 2'000})));
  EXPECT_EQ(2'000, generator.currentWatermark());
  EXPECT_EQ(2'000, generator.lastWatermark());
}

// Verifies planner fail-fast behavior for TableScanNodeWithWatermark without
// a WatermarkPushDownSpec.
TEST_F(WatermarkGeneratorTest, plannerRejectsTableScanWithNullWatermarkSpec) {
  auto tableHandle =
      std::make_shared<connector::ConnectorTableHandle>("test_connector");
  std::unordered_map<std::string, std::shared_ptr<connector::ColumnHandle>>
      assignments = {
          {"timestamp", std::make_shared<connector::ColumnHandle>()}};
  std::shared_ptr<WatermarkPushDownSpec> nullWatermarkSpec;
  auto tableScan = std::make_shared<TableScanNodeWithWatermark>(
      "scan",
      ROW({"timestamp"}, {BIGINT()}),
      tableHandle,
      assignments,
      nullWatermarkSpec);

  core::PlanFragment planFragment;
  planFragment.planNode = std::make_shared<StatefulPlanNode>(
      tableScan, std::vector<core::PlanNodePtr>{});

  VELOX_ASSERT_THROW(
      StatefulPlanner::plan(planFragment, driverCtx_.get(), nullptr),
      "TableScanNodeWithWatermark requires watermarkPushDownSpec");
}

// Verifies WatermarkSource forwards watermarks only when WatermarkGenerator
// reports a newly generated watermark.
TEST_F(WatermarkGeneratorTest, watermarkSourceEmitsOnlyGeneratedWatermarks) {
  auto spy = std::make_unique<SpyStatefulOperator>(driverCtx_.get());
  auto* spyPtr = spy.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(spy));

  WatermarkSource watermarkSource(
      std::make_unique<QueuedOutputOperator>(
          driverCtx_.get(),
          std::vector<RowVectorPtr>{
              batch({100, 200}), batch({1001}), batch({1200}), batch({2501})}),
      std::move(targets),
      std::make_unique<WatermarkGenerator>(
          std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
          0,
          1000));

  watermarkSource.advance();
  EXPECT_EQ(1, spyPtr->numRecords());
  EXPECT_TRUE(spyPtr->watermarks().empty());

  watermarkSource.advance();
  EXPECT_EQ(2, spyPtr->numRecords());
  EXPECT_EQ((std::vector<int64_t>{1001}), spyPtr->watermarks());

  watermarkSource.advance();
  EXPECT_EQ(3, spyPtr->numRecords());
  EXPECT_EQ((std::vector<int64_t>{1001}), spyPtr->watermarks());

  watermarkSource.advance();
  EXPECT_EQ(4, spyPtr->numRecords());
  EXPECT_EQ((std::vector<int64_t>{1001, 2501}), spyPtr->watermarks());
}

TEST_F(
    WatermarkGeneratorTest,
    watermarkAssignerEmitsWatermarksWithRecordSlices) {
  auto spy = std::make_unique<SpyStatefulOperator>(driverCtx_.get());
  auto* spyPtr = spy.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(spy));

  WatermarkAssigner watermarkAssigner(
      std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
      std::move(targets),
      0,
      0,
      1000);

  watermarkAssigner.addInput(
      std::make_shared<StreamRecord>("input", batch({100, 1001, 1200, 2501})));
  watermarkAssigner.advance();

  EXPECT_EQ(
      (std::vector<std::string>{"record", "watermark", "record", "watermark"}),
      spyPtr->events());
  EXPECT_EQ((std::vector<vector_size_t>{2, 2}), spyPtr->recordSizes());
  EXPECT_EQ((std::vector<int64_t>{1001, 2501}), spyPtr->watermarks());
}

TEST_F(WatermarkGeneratorTest, watermarkAssignerDoesNotRepeatWatermark) {
  auto spy = std::make_unique<SpyStatefulOperator>(driverCtx_.get());
  auto* spyPtr = spy.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(spy));

  WatermarkAssigner watermarkAssigner(
      std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
      std::move(targets),
      0,
      0,
      1000);

  watermarkAssigner.addInput(
      std::make_shared<StreamRecord>("input", batch({100, 200})));
  watermarkAssigner.advance();
  watermarkAssigner.addInput(
      std::make_shared<StreamRecord>("input", batch({1001})));
  watermarkAssigner.advance();
  watermarkAssigner.addInput(
      std::make_shared<StreamRecord>("input", batch({1200})));
  watermarkAssigner.advance();

  EXPECT_EQ(
      (std::vector<std::string>{"record", "record", "watermark", "record"}),
      spyPtr->events());
  EXPECT_EQ((std::vector<vector_size_t>{2, 1, 1}), spyPtr->recordSizes());
  EXPECT_EQ((std::vector<int64_t>{1001}), spyPtr->watermarks());
}

TEST_F(WatermarkGeneratorTest, watermarkAssignerEmitsMaxWatermarkOnFinish) {
  auto captured = std::make_shared<std::vector<int64_t>>();
  class CapturingSpy : public SpyStatefulOperator {
   public:
    CapturingSpy(
        exec::DriverCtx* driverCtx,
        std::shared_ptr<std::vector<int64_t>> out)
        : SpyStatefulOperator(driverCtx), out_(std::move(out)) {}

    void processWatermark(int64_t timestamp) override {
      SpyStatefulOperator::processWatermark(timestamp);
      out_->push_back(timestamp);
    }

   private:
    std::shared_ptr<std::vector<int64_t>> out_;
  };

  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::make_unique<CapturingSpy>(driverCtx_.get(), captured));

  WatermarkAssigner watermarkAssigner(
      std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
      std::move(targets),
      0,
      0,
      1000);

  watermarkAssigner.addInput(
      std::make_shared<StreamRecord>("input", batch({100, 200})));
  watermarkAssigner.advance();
  EXPECT_TRUE(captured->empty());

  watermarkAssigner.finish();
  EXPECT_EQ((std::vector<int64_t>{watermark::kMaxWatermark}), *captured);
  watermarkAssigner.close();
  EXPECT_EQ((std::vector<int64_t>{watermark::kMaxWatermark}), *captured);
}

// Verifies Flink processWatermark(MAX): upstream end-of-event-time is forwarded
// once, while ordinary upstream watermarks are ignored.
TEST_F(
    WatermarkGeneratorTest,
    watermarkAssignerForwardsOnlyMaxUpstreamWatermark) {
  auto spy = std::make_unique<SpyStatefulOperator>(driverCtx_.get());
  auto* spyPtr = spy.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(spy));

  WatermarkAssigner watermarkAssigner(
      std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
      std::move(targets),
      0,
      0,
      1000);

  StatefulOperator& chainHead = watermarkAssigner;
  chainHead.processWatermark(1'000, 0);
  EXPECT_TRUE(spyPtr->watermarks().empty());

  chainHead.processWatermark(watermark::kMaxWatermark, 0);
  EXPECT_EQ(
      (std::vector<int64_t>{watermark::kMaxWatermark}), spyPtr->watermarks());

  watermarkAssigner.processWatermark(watermark::kMaxWatermark);
  EXPECT_EQ(
      (std::vector<int64_t>{watermark::kMaxWatermark}), spyPtr->watermarks());
}

TEST_F(WatermarkGeneratorTest, watermarkAssignerEmitsMaxWatermarkOnce) {
  auto watermarks = std::make_shared<std::vector<int64_t>>();
  class CapturingSpy : public SpyStatefulOperator {
   public:
    CapturingSpy(
        exec::DriverCtx* driverCtx,
        std::shared_ptr<std::vector<int64_t>> watermarks)
        : SpyStatefulOperator(driverCtx), watermarks_(std::move(watermarks)) {}

    void processWatermark(int64_t timestamp) override {
      SpyStatefulOperator::processWatermark(timestamp);
      watermarks_->push_back(timestamp);
    }

   private:
    std::shared_ptr<std::vector<int64_t>> watermarks_;
  };

  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(
      std::make_unique<CapturingSpy>(driverCtx_.get(), watermarks));

  WatermarkAssigner watermarkAssigner(
      std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
      std::move(targets),
      0,
      0,
      0);

  watermarkAssigner.addInput(std::make_shared<StreamRecord>(
      "input", batch({watermark::kMaxWatermark})));
  watermarkAssigner.advance();
  watermarkAssigner.finish();
  watermarkAssigner.close();
  ASSERT_EQ(1, watermarks->size());
  EXPECT_EQ(watermark::kMaxWatermark, watermarks->front());
}

TEST_F(WatermarkGeneratorTest, watermarkSourceEmitsMaxWatermarkOnlyOnFinish) {
  class CapturingSpy : public SpyStatefulOperator {
   public:
    CapturingSpy(
        exec::DriverCtx* driverCtx,
        std::shared_ptr<std::vector<int64_t>> out)
        : SpyStatefulOperator(driverCtx), out_(std::move(out)) {}

    void processWatermark(int64_t timestamp) override {
      SpyStatefulOperator::processWatermark(timestamp);
      out_->push_back(timestamp);
    }

   private:
    std::shared_ptr<std::vector<int64_t>> out_;
  };

  for (const bool finish : {false, true}) {
    exec::DriverCtx driverCtx(task_, finish ? 1 : 0, 0, 0, 0);
    driverCtx.driver = driver_.get();
    auto captured = std::make_shared<std::vector<int64_t>>();
    std::vector<StatefulOperatorPtr> targets;
    targets.push_back(std::make_unique<CapturingSpy>(&driverCtx, captured));

    WatermarkSource watermarkSource(
        std::make_unique<QueuedOutputOperator>(
            &driverCtx, std::vector<RowVectorPtr>{batch({100})}),
        std::move(targets),
        std::make_unique<WatermarkGenerator>(
            std::make_unique<TimestampProjectionOperator>(&driverCtx),
            0,
            1000));

    watermarkSource.advance();
    EXPECT_TRUE(captured->empty());
    if (finish) {
      watermarkSource.finish();
    }
    watermarkSource.close();
    const auto expected = finish
        ? std::vector<int64_t>{watermark::kMaxWatermark}
        : std::vector<int64_t>{};
    EXPECT_EQ(expected, *captured);
  }
}

// Verifies Flink onProcessingTime path: pending progress below the interval
// is emitted when notifyProcessingTime runs.
TEST_F(WatermarkGeneratorTest, watermarkAssignerEmitsPendingOnProcessingTime) {
  auto spy = std::make_unique<SpyStatefulOperator>(driverCtx_.get());
  auto* spyPtr = spy.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(spy));

  WatermarkAssigner watermarkAssigner(
      std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
      std::move(targets),
      0,
      0,
      1000);

  watermarkAssigner.addInput(
      std::make_shared<StreamRecord>("input", batch({100, 200})));
  watermarkAssigner.advance();
  EXPECT_TRUE(spyPtr->watermarks().empty());

  watermarkAssigner.notifyProcessingTime(1'000);
  EXPECT_EQ((std::vector<int64_t>{200}), spyPtr->watermarks());

  // No further progress: periodic tick must not re-emit.
  watermarkAssigner.notifyProcessingTime(2'000);
  EXPECT_EQ((std::vector<int64_t>{200}), spyPtr->watermarks());
}

TEST_F(WatermarkGeneratorTest, watermarkSourceEmitsPendingOnProcessingTime) {
  auto spy = std::make_unique<SpyStatefulOperator>(driverCtx_.get());
  auto* spyPtr = spy.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(spy));

  WatermarkSource watermarkSource(
      std::make_unique<QueuedOutputOperator>(
          driverCtx_.get(), std::vector<RowVectorPtr>{batch({100, 200})}),
      std::move(targets),
      std::make_unique<WatermarkGenerator>(
          std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
          0,
          1000));

  watermarkSource.advance();
  EXPECT_TRUE(spyPtr->watermarks().empty());

  watermarkSource.notifyProcessingTime(1'000);
  EXPECT_EQ((std::vector<int64_t>{200}), spyPtr->watermarks());
}

TEST_F(
    WatermarkGeneratorTest,
    watermarkSourceDefersPeriodicWatermarkWhileIdle) {
  auto spy = std::make_unique<SpyStatefulOperator>(driverCtx_.get());
  auto* capture = spy.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(spy));
  WatermarkSource source(
      std::make_unique<QueuedOutputOperator>(
          driverCtx_.get(),
          std::vector<RowVectorPtr>{batch({50}), batch({60})}),
      std::move(targets),
      std::make_unique<WatermarkGenerator>(
          std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
          100,
          1'000));

  source.advance();
  const auto recordTime = TimeWindowUtil::getCurrentProcessingTime();
  source.checkWatermarkStatus(recordTime + 101);
  source.notifyProcessingTime(recordTime + 1'000);
  EXPECT_EQ((std::vector<bool>{true}), capture->watermarkStatuses());
  EXPECT_TRUE(capture->watermarks().empty());

  source.advance();
  EXPECT_EQ((std::vector<bool>{true, false}), capture->watermarkStatuses());
  source.notifyProcessingTime(TimeWindowUtil::getCurrentProcessingTime());
  EXPECT_EQ((std::vector<int64_t>{60}), capture->watermarks());
  source.close();
}

TEST_F(WatermarkGeneratorTest, watermarkAssignerRejectsNullRowtime) {
  auto spy = std::make_unique<SpyStatefulOperator>(driverCtx_.get());
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(spy));

  WatermarkAssigner watermarkAssigner(
      std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
      std::move(targets),
      0,
      0,
      1000);

  watermarkAssigner.addInput(std::make_shared<StreamRecord>(
      "input", nullableBatch({100, std::nullopt, 2000})));
  VELOX_ASSERT_THROW(
      watermarkAssigner.advance(), "RowTime field should not be null");
}

TEST_F(WatermarkGeneratorTest, watermarkAssignerIdleFinishEmitsActiveThenMax) {
  auto watermarkStatuses = std::make_shared<std::vector<bool>>();
  auto watermarks = std::make_shared<std::vector<int64_t>>();
  class CapturingSpy : public SpyStatefulOperator {
   public:
    CapturingSpy(
        exec::DriverCtx* driverCtx,
        std::shared_ptr<std::vector<bool>> statuses,
        std::shared_ptr<std::vector<int64_t>> watermarks)
        : SpyStatefulOperator(driverCtx),
          statuses_(std::move(statuses)),
          watermarks_(std::move(watermarks)) {}

    void processWatermark(int64_t timestamp) override {
      SpyStatefulOperator::processWatermark(timestamp);
      watermarks_->push_back(timestamp);
    }

    void processWatermarkStatus(bool idle) override {
      SpyStatefulOperator::processWatermarkStatus(idle);
      statuses_->push_back(idle);
    }

   private:
    std::shared_ptr<std::vector<bool>> statuses_;
    std::shared_ptr<std::vector<int64_t>> watermarks_;
  };

  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::make_unique<CapturingSpy>(
      driverCtx_.get(), watermarkStatuses, watermarks));

  WatermarkAssigner watermarkAssigner(
      std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
      std::move(targets),
      100,
      0,
      1000);

  watermarkAssigner.addInput(
      std::make_shared<StreamRecord>("input", batch({1'000})));
  watermarkAssigner.advance();
  const auto recordTime = TimeWindowUtil::getCurrentProcessingTime();
  watermarkAssigner.checkWatermarkStatus(recordTime + 101);
  ASSERT_EQ((std::vector<bool>{true}), *watermarkStatuses);

  watermarkAssigner.finish();
  EXPECT_EQ((std::vector<bool>{true, false}), *watermarkStatuses);
  EXPECT_EQ((std::vector<int64_t>{watermark::kMaxWatermark}), *watermarks);
}

TEST_F(WatermarkGeneratorTest, watermarkSourceIdleFinishEmitsActiveThenMax) {
  auto watermarkStatuses = std::make_shared<std::vector<bool>>();
  auto watermarks = std::make_shared<std::vector<int64_t>>();
  class CapturingSpy : public SpyStatefulOperator {
   public:
    CapturingSpy(
        exec::DriverCtx* driverCtx,
        std::shared_ptr<std::vector<bool>> statuses,
        std::shared_ptr<std::vector<int64_t>> watermarks)
        : SpyStatefulOperator(driverCtx),
          statuses_(std::move(statuses)),
          watermarks_(std::move(watermarks)) {}

    void processWatermark(int64_t timestamp) override {
      SpyStatefulOperator::processWatermark(timestamp);
      watermarks_->push_back(timestamp);
    }

    void processWatermarkStatus(bool idle) override {
      SpyStatefulOperator::processWatermarkStatus(idle);
      statuses_->push_back(idle);
    }

   private:
    std::shared_ptr<std::vector<bool>> statuses_;
    std::shared_ptr<std::vector<int64_t>> watermarks_;
  };

  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::make_unique<CapturingSpy>(
      driverCtx_.get(), watermarkStatuses, watermarks));

  WatermarkSource watermarkSource(
      std::make_unique<QueuedOutputOperator>(
          driverCtx_.get(), std::vector<RowVectorPtr>{batch({1'000})}),
      std::move(targets),
      std::make_unique<WatermarkGenerator>(
          std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
          100,
          1000));

  watermarkSource.advance();
  const auto recordTime = TimeWindowUtil::getCurrentProcessingTime();
  watermarkSource.checkWatermarkStatus(recordTime + 101);
  ASSERT_EQ((std::vector<bool>{true}), *watermarkStatuses);

  watermarkSource.finish();
  EXPECT_EQ((std::vector<bool>{true, false}), *watermarkStatuses);
  EXPECT_EQ((std::vector<int64_t>{watermark::kMaxWatermark}), *watermarks);
}

TEST_F(WatermarkGeneratorTest, watermarkSourceEmitsMaxWatermarkOnce) {
  auto watermarks = std::make_shared<std::vector<int64_t>>();
  class CapturingSpy : public SpyStatefulOperator {
   public:
    CapturingSpy(
        exec::DriverCtx* driverCtx,
        std::shared_ptr<std::vector<int64_t>> watermarks)
        : SpyStatefulOperator(driverCtx), watermarks_(std::move(watermarks)) {}

    void processWatermark(int64_t timestamp) override {
      SpyStatefulOperator::processWatermark(timestamp);
      watermarks_->push_back(timestamp);
    }

   private:
    std::shared_ptr<std::vector<int64_t>> watermarks_;
  };

  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(
      std::make_unique<CapturingSpy>(driverCtx_.get(), watermarks));

  WatermarkSource watermarkSource(
      std::make_unique<QueuedOutputOperator>(
          driverCtx_.get(),
          std::vector<RowVectorPtr>{batch({watermark::kMaxWatermark})}),
      std::move(targets),
      std::make_unique<WatermarkGenerator>(
          std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
          0,
          0));

  watermarkSource.advance();
  watermarkSource.finish();
  watermarkSource.close();
  ASSERT_EQ(1, watermarks->size());
  EXPECT_EQ(watermark::kMaxWatermark, watermarks->front());
}

TEST_F(WatermarkGeneratorTest, watermarkSourceRejectsNullGenerator) {
  EXPECT_THROW(
      WatermarkSource(
          std::make_unique<QueuedOutputOperator>(
              driverCtx_.get(), std::vector<RowVectorPtr>{}),
          {},
          nullptr),
      VeloxRuntimeError);
}

TEST_F(WatermarkGeneratorTest, watermarkSourceTracksSourceEmpty) {
  auto spy = std::make_unique<SpyStatefulOperator>(driverCtx_.get());
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(spy));

  WatermarkSource watermarkSource(
      std::make_unique<QueuedOutputOperator>(
          driverCtx_.get(), std::vector<RowVectorPtr>{batch({100})}),
      std::move(targets),
      std::make_unique<WatermarkGenerator>(
          std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
          0,
          1000));

  EXPECT_TRUE(watermarkSource.sourceEmpty());

  watermarkSource.advance();
  EXPECT_FALSE(watermarkSource.sourceEmpty());

  watermarkSource.advance();
  EXPECT_TRUE(watermarkSource.sourceEmpty());
}

TEST_F(WatermarkGeneratorTest, watermarkAssignerIdleActiveAndSecondIdle) {
  auto spy = std::make_unique<SpyStatefulOperator>(driverCtx_.get());
  auto* spyPtr = spy.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(spy));

  WatermarkAssigner watermarkAssigner(
      std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
      std::move(targets),
      100,
      0,
      1000);

  watermarkAssigner.addInput(
      std::make_shared<StreamRecord>("input", batch({1'000})));
  watermarkAssigner.advance();
  const auto firstRecordTime = TimeWindowUtil::getCurrentProcessingTime();

  watermarkAssigner.checkWatermarkStatus(firstRecordTime + 99);
  EXPECT_TRUE(spyPtr->watermarkStatuses().empty());

  watermarkAssigner.checkWatermarkStatus(firstRecordTime + 101);
  EXPECT_EQ((std::vector<bool>{true}), spyPtr->watermarkStatuses());

  // Already-idle inputs must not re-emit IDLE on later checks.
  watermarkAssigner.checkWatermarkStatus(10'000);
  EXPECT_EQ((std::vector<bool>{true}), spyPtr->watermarkStatuses());

  watermarkAssigner.addInput(
      std::make_shared<StreamRecord>("input", batch({2'000})));
  watermarkAssigner.advance();
  const auto secondRecordTime = TimeWindowUtil::getCurrentProcessingTime();
  EXPECT_EQ((std::vector<bool>{true, false}), spyPtr->watermarkStatuses());

  watermarkAssigner.checkWatermarkStatus(secondRecordTime + 101);
  EXPECT_EQ(
      (std::vector<bool>{true, false, true}), spyPtr->watermarkStatuses());
}

TEST_F(WatermarkGeneratorTest, watermarkSourceIdleActiveAndSecondIdle) {
  auto spy = std::make_unique<SpyStatefulOperator>(driverCtx_.get());
  auto* spyPtr = spy.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(spy));

  WatermarkSource watermarkSource(
      std::make_unique<QueuedOutputOperator>(
          driverCtx_.get(),
          std::vector<RowVectorPtr>{batch({1'000}), batch({2'000})}),
      std::move(targets),
      std::make_unique<WatermarkGenerator>(
          std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
          100,
          1000));

  watermarkSource.advance();
  const auto firstRecordTime = TimeWindowUtil::getCurrentProcessingTime();

  watermarkSource.checkWatermarkStatus(firstRecordTime + 99);
  EXPECT_TRUE(spyPtr->watermarkStatuses().empty());

  watermarkSource.checkWatermarkStatus(firstRecordTime + 101);
  EXPECT_EQ((std::vector<bool>{true}), spyPtr->watermarkStatuses());

  // Already-idle sources must not re-emit IDLE on later checks.
  watermarkSource.checkWatermarkStatus(10'000);
  EXPECT_EQ((std::vector<bool>{true}), spyPtr->watermarkStatuses());

  watermarkSource.advance();
  const auto secondRecordTime = TimeWindowUtil::getCurrentProcessingTime();
  EXPECT_EQ((std::vector<bool>{true, false}), spyPtr->watermarkStatuses());
  EXPECT_EQ(
      (std::vector<std::string>{
          "record", "idle", "record", "active", "watermark"}),
      spyPtr->events());

  watermarkSource.checkWatermarkStatus(secondRecordTime + 101);
  EXPECT_EQ(
      (std::vector<bool>{true, false, true}), spyPtr->watermarkStatuses());
}

TEST_F(WatermarkGeneratorTest, blockedSourceCheckEmitsIdleInSameDrainCycle) {
  auto spy = std::make_unique<SpyStatefulOperator>(driverCtx_.get());
  auto* spyPtr = spy.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(spy));

  WatermarkSource watermarkSource(
      std::make_unique<BlockingOutputOperator>(
          driverCtx_.get(), batch({1'000})),
      std::move(targets),
      std::make_unique<WatermarkGenerator>(
          std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
          100,
          1000));

  watermarkSource.advance();
  const auto recordTime = TimeWindowUtil::getCurrentProcessingTime();

  ContinueFuture future = ContinueFuture::makeEmpty();
  watermarkSource.advanceWithFuture(&future);
  EXPECT_TRUE(future.valid());

  // Mirrors StatefulTask::next(): after a source blocks, the same drain cycle
  // gives the operator a chance to emit WatermarkStatus.IDLE.
  watermarkSource.checkWatermarkStatus(recordTime + 101);
  EXPECT_EQ((std::vector<bool>{true}), spyPtr->watermarkStatuses());
}

TEST_F(WatermarkGeneratorTest, upstreamIdleIsClearedBeforeTerminalWatermark) {
  auto spy = std::make_unique<SpyStatefulOperator>(driverCtx_.get());
  auto* capture = spy.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(spy));
  WatermarkAssigner assigner(
      std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
      std::move(targets),
      100,
      0,
      1'000);

  assigner.initialize();
  assigner.processWatermarkStatus(true, 0);
  assigner.finish();
  EXPECT_EQ(
      (std::vector<std::string>{"idle", "active", "watermark"}),
      capture->events());
  EXPECT_EQ(
      (std::vector<int64_t>{watermark::kMaxWatermark}), capture->watermarks());
  assigner.close();
}

TEST_F(WatermarkGeneratorTest, idleDisabledDoesNotReactivateBeforeMax) {
  auto spy = std::make_unique<SpyStatefulOperator>(driverCtx_.get());
  auto* capture = spy.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(spy));
  WatermarkAssigner assigner(
      std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
      std::move(targets),
      /*idleTimeout=*/0,
      /*rowtimeFieldIndex=*/0,
      /*watermarkInterval=*/1'000);

  assigner.initialize();
  assigner.processWatermarkStatus(true, 0);
  assigner.finish();
  EXPECT_EQ((std::vector<std::string>{"idle", "watermark"}), capture->events());
  EXPECT_EQ(
      (std::vector<int64_t>{watermark::kMaxWatermark}), capture->watermarks());
  assigner.close();
}

TEST_F(WatermarkGeneratorTest, drainsWrappedOutputBeforeTerminalWatermark) {
  auto spy = std::make_unique<SpyStatefulOperator>(driverCtx_.get());
  auto* capture = spy.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(spy));
  WatermarkAssigner assigner(
      std::make_unique<BufferedFinishProjectionOperator>(
          driverCtx_.get(), batch({100})),
      std::move(targets),
      /*idleTimeout=*/0,
      /*rowtimeFieldIndex=*/0,
      /*watermarkInterval=*/1'000);

  assigner.initialize();
  assigner.finish();
  EXPECT_EQ(
      (std::vector<std::string>{"record", "watermark"}), capture->events());
  EXPECT_EQ(
      (std::vector<int64_t>{watermark::kMaxWatermark}), capture->watermarks());
  assigner.close();
}

TEST_F(WatermarkGeneratorTest, upstreamActivePreservesIdleDeadline) {
  auto spy = std::make_unique<SpyStatefulOperator>(driverCtx_.get());
  auto* capture = spy.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(spy));
  constexpr int64_t idleTimeout = 100;
  WatermarkAssigner assigner(
      std::make_unique<TimestampProjectionOperator>(driverCtx_.get()),
      std::move(targets),
      idleTimeout,
      0,
      1'000);
  assigner.initialize();

  const auto now = TimeWindowUtil::getCurrentProcessingTime();
  assigner.checkWatermarkStatus(now - idleTimeout - 1);
  assigner.checkWatermarkStatus(now);
  assigner.processWatermarkStatus(false, 0);
  EXPECT_EQ((std::vector<bool>{true, false}), capture->watermarkStatuses());
  assigner.checkWatermarkStatus(now);
  EXPECT_EQ(
      (std::vector<bool>{true, false, true}), capture->watermarkStatuses());
  assigner.close();
}

TEST_F(WatermarkGeneratorTest, periodicWatermarkWhileTaskProducesRecords) {
  class Bridge : public NativeCallbackBridge {
   public:
    void onProcessingTime(int64_t) override {
      const auto count = wakeCount_.fetch_add(1);
      if (count == 0) {
        firstWake.post();
      } else if (count == 1) {
        secondWake.post();
      }
    }

    folly::Baton<> firstWake;
    folly::Baton<> secondWake;

   private:
    std::atomic<int> wakeCount_{0};
  };

  auto task = makeWatermarkTask(8, 50, 100);
  const auto bridge = std::make_shared<Bridge>();
  task->setNativeCallbackBridge(bridge);
  task->init();

  int32_t code;
  auto output = task->next(code);
  ASSERT_TRUE(output && output->isRecord());
  ASSERT_TRUE(bridge->firstWake.try_wait_for(std::chrono::seconds(3)));
  output = task->next(code);
  EXPECT_TRUE(output && output->isRecord());
  output = task->next(code);
  EXPECT_TRUE(output && output->isWatermark());
  if (output && output->isWatermark()) {
    EXPECT_EQ(50, std::static_pointer_cast<Watermark>(output)->timestamp());
  }
  EXPECT_TRUE(bridge->secondWake.try_wait_for(std::chrono::seconds(3)));
  task->finish();
}

TEST_F(WatermarkGeneratorTest, terminalWatermarkRequiresEndOfInput) {
  for (const bool exhaustInput : {false, true}) {
    SCOPED_TRACE(exhaustInput);
    auto task = makeWatermarkTask(2, 50, 100);
    task->init();
    auto closeTask = folly::makeGuard([&] { task->finish(); });

    int32_t code;
    auto output = task->next(code);
    ASSERT_TRUE(output && output->isRecord());
    if (exhaustInput) {
      output = task->next(code);
      ASSERT_TRUE(output && output->isRecord());
      output = task->next(code);
      ASSERT_TRUE(output && output->isWatermark());
      EXPECT_EQ(
          watermark::kMaxWatermark,
          std::static_pointer_cast<Watermark>(output)->timestamp());
    } else {
      task->addOutput(std::move(output));
      task->cancel();
    }
    EXPECT_EQ(nullptr, task->next(code));
    EXPECT_EQ(1, code);
    EXPECT_EQ(exec::TaskState::kFinished, task->state());
    VELOX_ASSERT_THROW(task->snapshotState(1), "no active operator chain");
  }
}

TEST_F(WatermarkGeneratorTest, checkpointCallbacksAfterEndOfInput) {
  auto task = makeWatermarkTask(
      1,
      50,
      100,
      core::QueryConfig{{{StatefulTask::kRetainAfterEndOfInput, "true"}}});
  task->init();
  auto closeTask = folly::makeGuard([&] { task->finish(); });

  int32_t code;
  auto output = task->next(code);
  ASSERT_TRUE(output && output->isRecord());
  output = task->next(code);
  ASSERT_TRUE(output && output->isWatermark());
  EXPECT_EQ(nullptr, task->next(code));
  EXPECT_EQ(1, code);

  EXPECT_TRUE(task->snapshotState(1).empty());
  EXPECT_TRUE(task->notifyCheckpointComplete(1).empty());
  EXPECT_NO_THROW(task->notifyCheckpointAborted(2));
  EXPECT_FALSE(task->statefulTaskStats().pipelineStats.empty());
  EXPECT_EQ(nullptr, task->next(code));
  EXPECT_EQ(1, code);
}

TEST_F(WatermarkGeneratorTest, finishReportsUnreadOutput) {
  auto task = makeWatermarkTask(1, 50, 100);
  task->init();
  int32_t code;
  auto output = task->next(code);
  ASSERT_TRUE(output && output->isRecord());
  task->addOutput(std::move(output));

  VELOX_ASSERT_THROW(
      task->finish(), "Cannot finish a task with 1 unread outputs");
  EXPECT_EQ(nullptr, task->next(code));
  EXPECT_EQ(1, code);
}

TEST_F(WatermarkGeneratorTest, yieldsAfterDrainingEachSourceBatch) {
  auto task = makeWatermarkTask(
      2,
      1'200,
      1'000,
      core::QueryConfig{{{StatefulTask::kYieldAfterSourceBatch, "true"}}});
  task->init();
  auto closeTask = folly::makeGuard([&] { task->finish(); });

  int32_t code;
  auto output = task->next(code);
  ASSERT_TRUE(output && output->isRecord());
  output = task->next(code);
  ASSERT_TRUE(output && output->isWatermark());
  EXPECT_EQ(nullptr, task->next(code));
  EXPECT_EQ(0, code);

  output = task->next(code);
  ASSERT_TRUE(output && output->isRecord());
  EXPECT_EQ(nullptr, task->next(code));
  EXPECT_EQ(0, code);

  output = task->next(code);
  ASSERT_TRUE(output && output->isWatermark());
  EXPECT_EQ(
      watermark::kMaxWatermark,
      std::static_pointer_cast<Watermark>(output)->timestamp());
  EXPECT_EQ(nullptr, task->next(code));
  EXPECT_EQ(1, code);
}

TEST_F(WatermarkGeneratorTest, watermarkSourceEmitsBatchBeforePeriodicWatermark) {
  auto spy = std::make_unique<SpyStatefulOperator>(driverCtx_.get());
  auto* capture = spy.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(spy));
  WatermarkSource source(
      std::make_unique<QueuedOutputOperator>(
          driverCtx_.get(),
          std::vector<RowVectorPtr>{batch({1001, 2202, 900})}),
      std::move(targets),
      std::make_unique<WatermarkGenerator>(makeGenerator(1'000)));

  source.advance();
  EXPECT_EQ(
      (std::vector<std::string>{"record"}),
      capture->events());
  EXPECT_EQ((std::vector<vector_size_t>{3}), capture->recordSizes());
  EXPECT_TRUE(capture->watermarks().empty());
  source.notifyProcessingTime(2'000);
  EXPECT_EQ((std::vector<int64_t>{2'202}), capture->watermarks());
  source.close();
}

TEST_F(WatermarkGeneratorTest, watermarkSourcePreservesNullRowtime) {
  auto spy = std::make_unique<SpyStatefulOperator>(driverCtx_.get());
  auto* capture = spy.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(spy));
  WatermarkSource source(
      std::make_unique<QueuedOutputOperator>(
          driverCtx_.get(),
          std::vector<RowVectorPtr>{nullableBatch({100, std::nullopt, 2'000})}),
      std::move(targets),
      std::make_unique<WatermarkGenerator>(makeGenerator(1'000)));

  source.advance();
  EXPECT_EQ((std::vector<std::string>{"record"}), capture->events());
  EXPECT_EQ((std::vector<vector_size_t>{3}), capture->recordSizes());
  EXPECT_TRUE(capture->watermarks().empty());
  source.notifyProcessingTime(2'000);
  EXPECT_EQ((std::vector<int64_t>{2'000}), capture->watermarks());
  source.close();
}

class WatermarkSourceInitialProgressTest
    : public WatermarkGeneratorTest,
      public testing::WithParamInterface<std::tuple<int64_t, int64_t>> {};

TEST_P(WatermarkSourceInitialProgressTest, emitsNonPositiveFirstProgress) {
  const auto [interval, firstWatermark] = GetParam();
  auto spy = std::make_unique<SpyStatefulOperator>(driverCtx_.get());
  auto* capture = spy.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(spy));
  WatermarkSource source(
      std::make_unique<QueuedOutputOperator>(
          driverCtx_.get(), std::vector<RowVectorPtr>{batch({firstWatermark})}),
      std::move(targets),
      std::make_unique<WatermarkGenerator>(makeGenerator(interval)));

  source.advance();
  const std::vector<int64_t> expected{firstWatermark};
  if (interval > 0) {
    EXPECT_TRUE(capture->watermarks().empty());
    source.notifyProcessingTime(interval);
  }
  EXPECT_EQ(expected, capture->watermarks());
  source.notifyProcessingTime(2'000);
  EXPECT_EQ(expected, capture->watermarks());
  source.close();
}

INSTANTIATE_TEST_SUITE_P(
    InitialProgress,
    WatermarkSourceInitialProgressTest,
    testing::Combine(
        testing::Values<int64_t>(0, 1'000),
        testing::Values<int64_t>(-1, 0)));

} // namespace
} // namespace facebook::velox::stateful::test

int main(int argc, char* argv[]) {
  testing::InitGoogleTest(&argc, argv);
  folly::Init init(&argc, &argv, false);
  gflags::ParseCommandLineFlags(&argc, &argv, true);
  return RUN_ALL_TESTS();
}
