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
#include "velox/experimental/stateful/rank/RowTimeDeduplicateRanker.h"
#include "velox/experimental/stateful/rank/StreamDeduplicateOperator.h"

#include <folly/init/Init.h>
#include <gtest/gtest.h>

#include "velox/common/memory/Memory.h"
#include "velox/core/PlanFragment.h"
#include "velox/exec/Driver.h"
#include "velox/experimental/stateful/RowKind.h"
#include "velox/experimental/stateful/StatefulPlanNode.h"
#include "velox/experimental/stateful/StatefulTask.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/experimental/stateful/state/heap/HashMapStateBackend.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::stateful::test {
namespace {

/// A minimal concrete exec::Operator used only as the wrapped operator of a
/// CaptureTarget; it has no data-plane behavior.
class DummyOperator : public exec::Operator {
 public:
  DummyOperator(exec::DriverCtx* driverCtx, std::string planNodeId)
      : Operator(
            driverCtx,
            ROW({"c"}, {BIGINT()}),
            0,
            std::move(planNodeId),
            "Dummy") {}

  bool needsInput() const override {
    return false;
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

/// A StatefulOperator that records the last StreamRecord it receives, used to
/// capture the deduplicate output for assertions.
class CaptureTarget : public StatefulOperator {
 public:
  CaptureTarget(exec::DriverCtx* driverCtx, std::string planNodeId)
      : StatefulOperator(
            std::make_unique<DummyOperator>(driverCtx, std::move(planNodeId)),
            {}) {}

  void addInput(StreamElementPtr input) override {
    lastInput_ = std::move(input);
    receiveCount_++;
  }

  void advance() override {}

  StreamRecord* lastRecord() const {
    if (!lastInput_ || !lastInput_->isRecord()) {
      return nullptr;
    }
    return std::static_pointer_cast<StreamRecord>(lastInput_).get();
  }

  int receiveCount() const {
    return receiveCount_;
  }

 private:
  StreamElementPtr lastInput_;
  int receiveCount_{0};
};

class DeduplicateTest : public testing::Test,
                        public velox::test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance({});
  }

  void SetUp() override {
    core::PlanFragment planFragment;
    planFragment.planNode = std::make_shared<core::ValuesNode>(
        core::PlanNodeId{"values"},
        std::vector<RowVectorPtr>{
            makeRowVector({makeFlatVector<int64_t>(std::vector<int64_t>{1})})});
    executor_ = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    task_ = StatefulTask::create(
        "DeduplicateTest_task",
        std::move(planFragment),
        core::QueryCtx::create(executor_.get()));
    driver_ = exec::Driver::testingCreate();
    driverCtx_ = std::make_unique<exec::DriverCtx>(task_, 0, 0, 0, 0);
    driverCtx_->driver = driver_.get();
  }

  void TearDown() override {
    driverCtx_.reset();
    driver_.reset();
    task_.reset();
    executor_.reset();
  }

  /// Builds a StreamDeduplicateOperator over 'rowType' with the given key
  /// channels and dedup parameters, wrapping a CaptureTarget.
  std::unique_ptr<StreamDeduplicateOperator> makeOperator(
      const RowTypePtr& rowType,
      std::vector<column_index_t> keyChannels,
      int rowtimeIndex,
      bool generateUpdateBefore,
      bool generateInsert,
      bool keepLastRow,
      CaptureTarget** capture) {
    std::vector<TypePtr> keyTypes;
    keyTypes.reserve(keyChannels.size());
    for (auto channel : keyChannels) {
      keyTypes.push_back(rowType->childAt(channel));
    }
    // Unique plan-node id and operator id per call: the task names operator
    // pools by (planNodeId, pipelineId, driverId, operatorType).
    auto planNodeId = "dedup" + std::to_string(nextOperatorId_);
    auto operatorId = static_cast<int32_t>(nextOperatorId_++);
    auto dedupNode = std::make_shared<DeduplicateNode>(
        planNodeId,
        rowType,
        /*minRetentionTime=*/0,
        rowtimeIndex,
        generateUpdateBefore,
        generateInsert,
        keepLastRow);
    auto ranker = std::make_unique<RowTimeDeduplicateRanker>(
        operatorId,
        driverCtx_.get(),
        dedupNode,
        /*minRetentionTime=*/0,
        rowtimeIndex,
        generateUpdateBefore,
        generateInsert,
        keepLastRow);
    auto captureOp = std::make_unique<CaptureTarget>(
        driverCtx_.get(), planNodeId + "-capture");
    *capture = captureOp.get();
    std::vector<StatefulOperatorPtr> targets;
    targets.push_back(std::move(captureOp));
    auto op = std::make_unique<StreamDeduplicateOperator>(
        std::move(ranker),
        std::move(keyChannels),
        std::move(keyTypes),
        std::move(targets));
    op->initialize();
    op->initializeStateBackend(&stateBackend_);
    op->initializeState();
    return op;
  }

  /// Feeds one batch of 'input' and drains the operator. Returns the captured
  /// record when the operator emitted something, or nullptr when it emitted
  /// nothing (the previous capture is NOT returned, so "no output" is
  /// distinguishable from "output identical to the previous emission").
  StreamRecord* feed(
      StreamDeduplicateOperator& op,
      RowVectorPtr input,
      CaptureTarget* capture) {
    const int before = capture->receiveCount();
    op.addInput(std::make_shared<StreamRecord>("src", std::move(input)));
    op.advance();
    if (capture->receiveCount() == before) {
      return nullptr;
    }
    return capture->lastRecord();
  }

  HashMapStateBackend stateBackend_{
      std::make_shared<const KeyedStateBackendParameters>(
          StateBackendType::HEAP,
          "job",
          "op",
          /*maxParallelism=*/128,
          /*startKeyGroup=*/0,
          /*numKeyGroups=*/128)};

  int64_t nextOperatorId_{0};
  std::shared_ptr<folly::CPUThreadPoolExecutor> executor_;
  std::shared_ptr<StatefulTask> task_;
  std::shared_ptr<exec::Driver> driver_;
  std::unique_ptr<exec::DriverCtx> driverCtx_;
};

TEST_F(DeduplicateTest, rowtimeKeepLast) {
  auto rowType = ROW({"a", "ts"}, {BIGINT(), TIMESTAMP()});
  CaptureTarget* capture = nullptr;
  auto op = makeOperator(
      rowType, {0}, /*rowtimeIndex=*/1, true, true, true, &capture);

  // First row -> +I.
  auto out = feed(
      *op,
      makeRowVector(
          {"a", "ts"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<Timestamp>({Timestamp::fromMicros(100)})}),
      capture);
  ASSERT_NE(out, nullptr);
  EXPECT_FALSE(out->appendOnly());
  EXPECT_EQ(out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::INSERT));

  // Later rowtime -> -U old +U new.
  out = feed(
      *op,
      makeRowVector(
          {"a", "ts"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<Timestamp>({Timestamp::fromMicros(200)})}),
      capture);
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(
      out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::UPDATE_BEFORE));
  EXPECT_EQ(
      out->rowKind()->valueAt(1), static_cast<int8_t>(RowKind::UPDATE_AFTER));

  // Earlier rowtime -> suppressed (no emission).
  out = feed(
      *op,
      makeRowVector(
          {"a", "ts"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<Timestamp>({Timestamp::fromMicros(50)})}),
      capture);
  EXPECT_EQ(out, nullptr);
}

TEST_F(DeduplicateTest, rowtimeKeepLastGenerateUpdateBeforeOnly) {
  auto rowType = ROW({"a", "ts"}, {BIGINT(), TIMESTAMP()});
  CaptureTarget* capture = nullptr;
  // generateUpdateBefore=true, generateInsert=false: the first row must still
  // be +I (Flink emits +I whenever either flag is on), not +U.
  auto op = makeOperator(
      rowType, {0}, /*rowtimeIndex=*/1, true, false, true, &capture);

  auto out = feed(
      *op,
      makeRowVector(
          {"a", "ts"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<Timestamp>({Timestamp::fromMicros(100)})}),
      capture);
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::INSERT));

  // Later rowtime -> -U +U.
  out = feed(
      *op,
      makeRowVector(
          {"a", "ts"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<Timestamp>({Timestamp::fromMicros(200)})}),
      capture);
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(
      out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::UPDATE_BEFORE));
  EXPECT_EQ(
      out->rowKind()->valueAt(1), static_cast<int8_t>(RowKind::UPDATE_AFTER));
}

TEST_F(DeduplicateTest, rowtimeKeepLastNoGenerateFlags) {
  auto rowType = ROW({"a", "ts"}, {BIGINT(), TIMESTAMP()});
  CaptureTarget* capture = nullptr;
  // Both flags off -> every row is +U (no INSERT, no UPDATE_BEFORE).
  auto op = makeOperator(
      rowType, {0}, /*rowtimeIndex=*/1, false, false, true, &capture);

  auto out = feed(
      *op,
      makeRowVector(
          {"a", "ts"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<Timestamp>({Timestamp::fromMicros(100)})}),
      capture);
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(
      out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::UPDATE_AFTER));

  out = feed(
      *op,
      makeRowVector(
          {"a", "ts"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<Timestamp>({Timestamp::fromMicros(200)})}),
      capture);
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(
      out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::UPDATE_AFTER));
}

TEST_F(DeduplicateTest, rowtimeKeepFirst) {
  auto rowType = ROW({"a", "ts"}, {BIGINT(), TIMESTAMP()});
  CaptureTarget* capture = nullptr;
  auto op = makeOperator(
      rowType, {0}, /*rowtimeIndex=*/1, true, true, false, &capture);

  // First row -> +I.
  auto out = feed(
      *op,
      makeRowVector(
          {"a", "ts"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<Timestamp>({Timestamp::fromMicros(100)})}),
      capture);
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::INSERT));

  // Earlier rowtime -> -U old +U new.
  out = feed(
      *op,
      makeRowVector(
          {"a", "ts"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<Timestamp>({Timestamp::fromMicros(99)})}),
      capture);
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(
      out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::UPDATE_BEFORE));
  EXPECT_EQ(
      out->rowKind()->valueAt(1), static_cast<int8_t>(RowKind::UPDATE_AFTER));
  // The UPDATE_AFTER carries the earlier rowtime.
  auto ts = out->record()->childAt(1)->asFlatVector<Timestamp>();
  EXPECT_EQ(ts->valueAt(1), Timestamp::fromMicros(99));
}

TEST_F(DeduplicateTest, rowtimeEqualTimestampKeepLast) {
  auto rowType = ROW({"a", "ts"}, {BIGINT(), TIMESTAMP()});
  CaptureTarget* capture = nullptr;
  auto op = makeOperator(
      rowType, {0}, /*rowtimeIndex=*/1, true, true, true, &capture);

  feed(
      *op,
      makeRowVector(
          {"a", "ts"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<Timestamp>({Timestamp::fromMicros(100)})}),
      capture);
  // Equal rowtime: keep-last replaces (later arrival wins).
  auto out = feed(
      *op,
      makeRowVector(
          {"a", "ts"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<Timestamp>({Timestamp::fromMicros(100)})}),
      capture);
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(
      out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::UPDATE_BEFORE));
  EXPECT_EQ(
      out->rowKind()->valueAt(1), static_cast<int8_t>(RowKind::UPDATE_AFTER));
}

TEST_F(DeduplicateTest, rowtimeEqualTimestampKeepFirst) {
  auto rowType = ROW({"a", "ts"}, {BIGINT(), TIMESTAMP()});
  CaptureTarget* capture = nullptr;
  auto op = makeOperator(
      rowType, {0}, /*rowtimeIndex=*/1, true, true, false, &capture);

  auto out = feed(
      *op,
      makeRowVector(
          {"a", "ts"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<Timestamp>({Timestamp::fromMicros(100)})}),
      capture);
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::INSERT));

  // Equal rowtime: keep-first does not replace (no emission).
  out = feed(
      *op,
      makeRowVector(
          {"a", "ts"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<Timestamp>({Timestamp::fromMicros(100)})}),
      capture);
  EXPECT_EQ(out, nullptr);
}

TEST_F(DeduplicateTest, multiKeyIsolation) {
  auto rowType = ROW({"a", "ts"}, {BIGINT(), TIMESTAMP()});
  CaptureTarget* capture = nullptr;
  auto op = makeOperator(
      rowType, {0}, /*rowtimeIndex=*/1, true, true, true, &capture);

  // Key 1 -> +I.
  auto out = feed(
      *op,
      makeRowVector(
          {"a", "ts"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<Timestamp>({Timestamp::fromMicros(100)})}),
      capture);
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(out->record()->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 1);
  EXPECT_EQ(out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::INSERT));

  // Key 2 -> +I, independent of key 1.
  out = feed(
      *op,
      makeRowVector(
          {"a", "ts"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{2}),
           makeFlatVector<Timestamp>({Timestamp::fromMicros(100)})}),
      capture);
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(out->record()->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 2);
  EXPECT_EQ(out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::INSERT));

  // Updating key 1 does not touch key 2's state.
  out = feed(
      *op,
      makeRowVector(
          {"a", "ts"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<Timestamp>({Timestamp::fromMicros(200)})}),
      capture);
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(out->record()->childAt(0)->asFlatVector<int64_t>()->valueAt(1), 1);
  EXPECT_EQ(
      out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::UPDATE_BEFORE));
  EXPECT_EQ(
      out->rowKind()->valueAt(1), static_cast<int8_t>(RowKind::UPDATE_AFTER));
}

TEST_F(DeduplicateTest, thousandKeysIsolation) {
  auto rowType = ROW({"a", "ts"}, {BIGINT(), TIMESTAMP()});
  CaptureTarget* capture = nullptr;
  auto op = makeOperator(
      rowType, {0}, /*rowtimeIndex=*/1, true, true, true, &capture);

  // First arrival for keys 0..999 -> +I each, with per-key state independent.
  for (int64_t k = 0; k < 1000; ++k) {
    auto out = feed(
        *op,
        makeRowVector(
            {"a", "ts"},
            {makeFlatVector<int64_t>(std::vector<int64_t>{k}),
             makeFlatVector<Timestamp>({Timestamp::fromMicros(k)})}),
        capture);
    ASSERT_NE(out, nullptr);
    EXPECT_EQ(out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::INSERT));
    EXPECT_EQ(
        out->record()->childAt(0)->asFlatVector<int64_t>()->valueAt(0), k);
  }

  // Update key 500 with a later rowtime -> -U +U. The -U must retract key
  // 500's previously stored row (ts=500), proving per-key state survived the
  // 1000-key population.
  auto out = feed(
      *op,
      makeRowVector(
          {"a", "ts"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{500}),
           makeFlatVector<Timestamp>({Timestamp::fromMicros(500000)})}),
      capture);
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(
      out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::UPDATE_BEFORE));
  EXPECT_EQ(
      out->rowKind()->valueAt(1), static_cast<int8_t>(RowKind::UPDATE_AFTER));
  auto tsCol = out->record()->childAt(1)->asFlatVector<Timestamp>();
  EXPECT_EQ(tsCol->valueAt(0), Timestamp::fromMicros(500));
  EXPECT_EQ(tsCol->valueAt(1), Timestamp::fromMicros(500000));
}

TEST_F(DeduplicateTest, nonInsertInputFails) {
  auto rowType = ROW({"a", "v", "ts"}, {BIGINT(), BIGINT(), TIMESTAMP()});
  CaptureTarget* capture = nullptr;
  auto op = makeOperator(
      rowType, {0}, /*rowtimeIndex=*/2, true, true, false, &capture);

  auto input = makeRowVector(
      {"a", "v", "ts"},
      {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
       makeFlatVector<int64_t>(std::vector<int64_t>{10}),
       makeFlatVector<Timestamp>({Timestamp::fromMillis(100)})});
  auto rowKind = makeFlatVector<int8_t>(
      std::vector<int8_t>{static_cast<int8_t>(RowKind::UPDATE_AFTER)});
  EXPECT_THROW(
      op->addInput(std::make_shared<StreamRecord>("src", input, rowKind)),
      VeloxUserError);
}

TEST_F(DeduplicateTest, globalDeduplicate) {
  auto rowType = ROW({"v", "ts"}, {BIGINT(), TIMESTAMP()});
  CaptureTarget* capture = nullptr;
  // Empty key channels -> the framework's global state: one key row shared by
  // every input row.
  auto op =
      makeOperator(rowType, {}, /*rowtimeIndex=*/1, true, true, true, &capture);

  // First row (any key) -> +I.
  auto out = feed(
      *op,
      makeRowVector(
          {"v", "ts"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{10}),
           makeFlatVector<Timestamp>({Timestamp::fromMicros(100)})}),
      capture);
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::INSERT));
  EXPECT_EQ(out->record()->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 10);

  // A different "v" with a later rowtime replaces the global representative.
  out = feed(
      *op,
      makeRowVector(
          {"v", "ts"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{20}),
           makeFlatVector<Timestamp>({Timestamp::fromMicros(200)})}),
      capture);
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(
      out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::UPDATE_BEFORE));
  EXPECT_EQ(
      out->rowKind()->valueAt(1), static_cast<int8_t>(RowKind::UPDATE_AFTER));
  // The -U retracts the previous global row (v=10).
  EXPECT_EQ(out->record()->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 10);
  EXPECT_EQ(out->record()->childAt(0)->asFlatVector<int64_t>()->valueAt(1), 20);
}

TEST_F(DeduplicateTest, insertOnlyRowKindColumnAccepted) {
  auto rowType = ROW({"a", "v", "ts"}, {BIGINT(), BIGINT(), TIMESTAMP()});
  CaptureTarget* capture = nullptr;
  auto op = makeOperator(
      rowType, {0}, /*rowtimeIndex=*/2, true, true, false, &capture);

  auto input = makeRowVector(
      {"a", "v", "ts"},
      {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
       makeFlatVector<int64_t>(std::vector<int64_t>{10}),
       makeFlatVector<Timestamp>({Timestamp::fromMillis(100)})});
  auto rowKind = makeFlatVector<int8_t>(
      std::vector<int8_t>{static_cast<int8_t>(RowKind::INSERT)});
  const int before = capture->receiveCount();
  op->addInput(std::make_shared<StreamRecord>("src", input, rowKind));
  op->advance();
  ASSERT_EQ(capture->receiveCount(), before + 1);
  auto out = capture->lastRecord();
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::INSERT));
}

TEST_F(DeduplicateTest, rowtimeKeepLastCompactsChangesWithinBatch) {
  auto rowType = ROW({"a", "v", "ts"}, {BIGINT(), BIGINT(), TIMESTAMP()});
  CaptureTarget* capture = nullptr;
  auto op = makeOperator(
      rowType, {0}, /*rowtimeIndex=*/2, true, true, true, &capture);
  auto makeRows = [&](std::vector<int64_t> values,
                      std::vector<int64_t> millis) {
    std::vector<int64_t> keys(values.size(), 1);
    std::vector<Timestamp> timestamps;
    for (auto ms : millis) {
      timestamps.push_back(Timestamp::fromMillis(ms));
    }
    return makeRowVector(
        {"a", "v", "ts"},
        {makeFlatVector<int64_t>(keys),
         makeFlatVector<int64_t>(values),
         makeFlatVector<Timestamp>(timestamps)});
  };

  // A new key keeps its newest row of the batch and emits a single +I.
  auto out = feed(*op, makeRows({10, 20, 15}, {100, 200, 150}), capture);
  ASSERT_NE(out, nullptr);
  ASSERT_EQ(out->record()->size(), 1);
  EXPECT_EQ(out->record()->childAt(1)->asFlatVector<int64_t>()->valueAt(0), 20);
  EXPECT_EQ(out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::INSERT));

  // An existing key emits one -U/+U pair: the row kept in state, then the
  // newest row of the batch. Older rows of the same batch change nothing.
  out = feed(*op, makeRows({30, 25, 5}, {300, 250, 50}), capture);
  ASSERT_NE(out, nullptr);
  ASSERT_EQ(out->record()->size(), 2);
  EXPECT_EQ(out->record()->childAt(1)->asFlatVector<int64_t>()->valueAt(0), 20);
  EXPECT_EQ(
      out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::UPDATE_BEFORE));
  EXPECT_EQ(out->record()->childAt(1)->asFlatVector<int64_t>()->valueAt(1), 30);
  EXPECT_EQ(
      out->rowKind()->valueAt(1), static_cast<int8_t>(RowKind::UPDATE_AFTER));

  // A batch whose rows are all older emits nothing and leaves the state.
  EXPECT_EQ(feed(*op, makeRows({1, 2}, {10, 20}), capture), nullptr);
  out = feed(*op, makeRows({40}, {400}), capture);
  ASSERT_NE(out, nullptr);
  ASSERT_EQ(out->record()->size(), 2);
  EXPECT_EQ(out->record()->childAt(1)->asFlatVector<int64_t>()->valueAt(0), 30);
  EXPECT_EQ(out->record()->childAt(1)->asFlatVector<int64_t>()->valueAt(1), 40);
}

TEST_F(DeduplicateTest, rowtimeKeepFirstCompactsChangesWithinBatch) {
  auto rowType = ROW({"a", "v", "ts"}, {BIGINT(), BIGINT(), TIMESTAMP()});
  CaptureTarget* capture = nullptr;
  auto op = makeOperator(
      rowType, {0}, /*rowtimeIndex=*/2, true, true, false, &capture);
  auto makeRows = [&](std::vector<int64_t> values,
                      std::vector<int64_t> millis) {
    std::vector<int64_t> keys(values.size(), 1);
    std::vector<Timestamp> timestamps;
    for (auto ms : millis) {
      timestamps.push_back(Timestamp::fromMillis(ms));
    }
    return makeRowVector(
        {"a", "v", "ts"},
        {makeFlatVector<int64_t>(keys),
         makeFlatVector<int64_t>(values),
         makeFlatVector<Timestamp>(timestamps)});
  };

  // Keep-first keeps the oldest row of the batch.
  auto out = feed(*op, makeRows({10, 20, 30}, {300, 200, 250}), capture);
  ASSERT_NE(out, nullptr);
  ASSERT_EQ(out->record()->size(), 1);
  EXPECT_EQ(out->record()->childAt(1)->asFlatVector<int64_t>()->valueAt(0), 20);
  EXPECT_EQ(out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::INSERT));

  // Only an older row replaces the kept row.
  out = feed(*op, makeRows({40, 50}, {400, 100}), capture);
  ASSERT_NE(out, nullptr);
  ASSERT_EQ(out->record()->size(), 2);
  EXPECT_EQ(out->record()->childAt(1)->asFlatVector<int64_t>()->valueAt(0), 20);
  EXPECT_EQ(
      out->rowKind()->valueAt(0), static_cast<int8_t>(RowKind::UPDATE_BEFORE));
  EXPECT_EQ(out->record()->childAt(1)->asFlatVector<int64_t>()->valueAt(1), 50);
  EXPECT_EQ(
      out->rowKind()->valueAt(1), static_cast<int8_t>(RowKind::UPDATE_AFTER));
}

TEST_F(DeduplicateTest, replacedRowsLeaveTheRowContainer) {
  auto rowType = ROW({"a", "ts"}, {BIGINT(), TIMESTAMP()});
  // A replaced row leaves the row container whether or not it is part of
  // the changelog as a -U row.
  for (bool generateUpdateBefore : {false, true}) {
    CaptureTarget* capture = nullptr;
    auto op = makeOperator(
        rowType,
        {0},
        /*rowtimeIndex=*/1,
        generateUpdateBefore,
        true,
        true,
        &capture);
    for (int64_t millis = 100; millis <= 500; millis += 100) {
      feed(
          *op,
          makeRowVector(
              {"a", "ts"},
              {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
               makeFlatVector<Timestamp>({Timestamp::fromMillis(millis)})}),
          capture);
    }
    // The only key keeps one row.
    EXPECT_EQ(
        static_cast<const DeduplicateRankerBase*>(op->op().get())
            ->numRowsKept(),
        1);
  }
}

} // namespace
} // namespace facebook::velox::stateful::test

int main(int argc, char* argv[]) {
  testing::InitGoogleTest(&argc, argv);
  folly::Init init(&argc, &argv, false);
  gflags::ParseCommandLineFlags(&argc, &argv, true);
  return RUN_ALL_TESTS();
}
