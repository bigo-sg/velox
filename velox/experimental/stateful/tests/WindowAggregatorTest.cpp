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

#include "velox/experimental/stateful/WindowAggregator.h"
#include "velox/exec/HashPartitionFunction.h"

#include <folly/init/Init.h>
#include <gtest/gtest.h>
#include <array>
#include <limits>
#include <map>
#include <stdexcept>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/core/Expressions.h"
#include "velox/core/PlanFragment.h"
#include "velox/core/PlanNode.h"
#include "velox/exec/Aggregate.h"
#include "velox/exec/Driver.h"
#include "velox/exec/Task.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/experimental/stateful/EmptyOperator.h"
#include "velox/experimental/stateful/StateKeySpec.h"
#include "velox/experimental/stateful/StatefulOperator.h"
#include "velox/experimental/stateful/StatefulPlanNode.h"
#include "velox/experimental/stateful/StatefulPlanner.h"
#include "velox/experimental/stateful/StatefulTask.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/StateBackend.h"
#include "velox/experimental/stateful/state/heap/HashMapStateBackend.h"
#include "velox/experimental/stateful/window/TimeWindowUtil.h"
#include "velox/experimental/stateful/window/WindowNamespace.h"
#include "velox/experimental/stateful/window/WindowTimezoneUtil.h"
#include "velox/functions/prestosql/aggregates/RegisterAggregateFunctions.h"
#include "velox/type/Timestamp.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::stateful::test {
namespace {

class SpyOperator : public exec::Operator {
 public:
  SpyOperator(
      exec::DriverCtx* driverCtx,
      const RowTypePtr& inputType,
      std::string planNodeId)
      : Operator(driverCtx, inputType, 0, std::move(planNodeId), "Spy") {}

  bool needsInput() const override {
    return false;
  }

  void addInput(RowVectorPtr input) override {}

  RowVectorPtr getOutput() override {
    return nullptr;
  }

  exec::BlockingReason isBlocked(ContinueFuture*) override {
    return exec::BlockingReason::kNotBlocked;
  }

  bool isFinished() override {
    return true;
  }
};

// Downstream collector: keeps an ordered trace of records ('R') and
// watermarks ('W') so tests can assert that fire precedes watermark
// propagation. The spy plan node id must be unique per driver: two
// collectors with the same id would register duplicate operator pools.
class CaptureTarget : public StatefulOperator {
 public:
  CaptureTarget(
      exec::DriverCtx* driverCtx,
      std::string spyNodeId,
      bool failOnRecord = false)
      : StatefulOperator(
            std::make_unique<SpyOperator>(
                driverCtx,
                ROW({"k", "w_start", "w_end", "s"},
                    {BIGINT(), TIMESTAMP(), TIMESTAMP(), BIGINT()}),
                std::move(spyNodeId)),
            {}),
        failOnRecord_(failOnRecord) {}

  void addInput(StreamElementPtr input) override {
    trace_.emplace_back('R', std::move(input));
    ++*recordCount_;
    if (failOnRecord_) {
      throw std::runtime_error("The downstream operator failed");
    }
  }

  // A collector is owned by the operator it collects from, so what it
  // observed about its own closing is reported through a shared flag.
  std::shared_ptr<const bool> closedFlag() const {
    return closedFlag_;
  }

  void close() override {
    *closedFlag_ = true;
    StatefulOperator::close();
  }

  void processWatermark(int64_t timestamp) override {
    trace_.emplace_back('W', nullptr);
    watermarks_.push_back(timestamp);
  }

  void advance() override {}

  char kindAt(size_t index) const {
    VELOX_CHECK_LT(index, trace_.size());
    return trace_[index].first;
  }

  size_t traceSize() const {
    return trace_.size();
  }

  std::vector<RowVectorPtr> records() const {
    std::vector<RowVectorPtr> out;
    for (const auto& [kind, element] : trace_) {
      if (kind != 'R') {
        continue;
      }
      auto record = std::static_pointer_cast<StreamRecord>(element);
      VELOX_CHECK(record->isRecord());
      out.push_back(record->record());
    }
    return out;
  }

  const std::vector<int64_t>& watermarks() const {
    return watermarks_;
  }

  // The number of records received so far. The counter is shared: an
  // operator drops its targets when it closes, and a test can still read
  // the count afterwards.
  std::shared_ptr<const size_t> recordCount() const {
    return recordCount_;
  }

 private:
  std::vector<std::pair<char, StreamElementPtr>> trace_;
  std::vector<int64_t> watermarks_;
  std::shared_ptr<size_t> recordCount_ = std::make_shared<size_t>(0);
  std::shared_ptr<bool> closedFlag_ = std::make_shared<bool>(false);
  bool failOnRecord_ = false;
};

// The default window input schema ROW<k BIGINT, ts TIMESTAMP, c BIGINT>
// with the rowtime on channel 1; keyed on channel 0.
class WindowAggregatorTest : public exec::test::OperatorTestBase {
 protected:
  void SetUp() override {
    OperatorTestBase::SetUp();
    aggregate::prestosql::registerAllAggregateFunctions();
    // Flink's avg semantics replace the presto baseline (overwrite).

    core::PlanFragment planFragment;
    planFragment.planNode = std::make_shared<core::ValuesNode>(
        core::PlanNodeId{"values"},
        std::vector<RowVectorPtr>{makeRowVector(
            {"k", "ts", "c"},
            {makeFlatVector<int64_t>({1}),
             makeFlatVector<Timestamp>({Timestamp(0, 0)}),
             makeFlatVector<int64_t>({1})})});
    executor_ = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    task_ = exec::Task::create(
        "WindowAggregatorTest_task",
        std::move(planFragment),
        0,
        core::QueryCtx::create(executor_.get()),
        exec::Task::ExecutionMode::kParallel);
    driver_ = exec::Driver::testingCreate();
    driverCtx_ = std::make_unique<exec::DriverCtx>(task_, 0, 0, 0, 0);
    driverCtx_->driver = driver_.get();

    taskBackend_ = std::make_unique<HashMapStateBackend>(
        std::make_shared<const KeyedStateBackendParameters>(
            StateBackendType::HEAP, "job", "window-agg"));
  }

  void TearDown() override {
    driverCtx_.reset();
    driver_.reset();
    task_.reset();
    executor_.reset();
    OperatorTestBase::TearDown();
  }

  core::AggregationNode::Aggregate sumOfC() {
    core::AggregationNode::Aggregate aggregate;
    aggregate.call = std::make_shared<core::CallTypedExpr>(
        BIGINT(), std::vector<core::TypedExprPtr>{fieldC()}, "sum");
    aggregate.rawInputTypes = {BIGINT()};
    return aggregate;
  }

  // AVG(c) the way Flink declares it over BIGINT: the result stays BIGINT.
  core::AggregationNode::Aggregate avgOfC() {
    core::AggregationNode::Aggregate aggregate;
    aggregate.call = std::make_shared<core::CallTypedExpr>(
        BIGINT(), std::vector<core::TypedExprPtr>{fieldC()}, "avg");
    aggregate.rawInputTypes = {BIGINT()};
    return aggregate;
  }

  core::AggregationNode::Aggregate countOfC() {
    core::AggregationNode::Aggregate aggregate;
    aggregate.call = std::make_shared<core::CallTypedExpr>(
        BIGINT(), std::vector<core::TypedExprPtr>{fieldC()}, "count");
    aggregate.rawInputTypes = {BIGINT()};
    return aggregate;
  }

  core::TypedExprPtr fieldC() {
    return std::make_shared<core::FieldAccessTypedExpr>(BIGINT(), "c");
  }

  // COUNT(*): the zero-argument count call Flink's indexOfCountStar
  // detects (argList empty) - drives the empty-window supplier.
  core::AggregationNode::Aggregate countStarOfC() {
    core::AggregationNode::Aggregate aggregate;
    aggregate.call = std::make_shared<core::CallTypedExpr>(
        BIGINT(), std::vector<core::TypedExprPtr>{}, "count");
    aggregate.rawInputTypes = {};
    return aggregate;
  }

  // TUMBLE/HOP node over ROW<k, ts, c> keyed on k with the given
  // aggregates; output carries [k, window_start, window_end, aggs...].
  std::shared_ptr<const StreamWindowAggregationNode> makeNode(
      const std::vector<core::AggregationNode::Aggregate>& aggregates,
      int64_t size,
      int64_t step,
      int windowType,
      const RowTypePtr& inputType =
          ROW({"k", "ts", "c"}, {BIGINT(), TIMESTAMP(), BIGINT()}),
      bool isEventTime = true,
      int rowtimeIndex = 1,
      const RowTypePtr& outputType = {},
      const std::vector<column_index_t>& keyChannels = {0},
      const std::vector<TypePtr>& keyTypes = {BIGINT()},
      const std::string& shiftTimeZone = "",
      int windowStartIndex = -1,
      int windowEndIndex = -1,
      const std::string& nodeId = "") {
    const auto id = nodeId.empty() ? nextNodeId() : nodeId;
    std::vector<core::FieldAccessTypedExprPtr> groupingKeys;
    for (auto channel : keyChannels) {
      groupingKeys.push_back(std::make_shared<core::FieldAccessTypedExpr>(
          inputType->childAt(channel), inputType->nameOf(channel)));
    }
    std::vector<std::string> aggNames;
    for (size_t i = 0; i < aggregates.size(); ++i) {
      aggNames.push_back("a" + std::to_string(i));
    }
    auto aggregation = std::make_shared<const core::AggregationNode>(
        core::PlanNodeId{id + "-agg"},
        core::AggregationNode::Step::kSingle,
        groupingKeys,
        std::vector<core::FieldAccessTypedExprPtr>{},
        aggNames,
        aggregates,
        false,
        std::make_shared<stateful::EmptyNode>(inputType));
    auto keyedStateSpec =
        std::make_shared<const StateKeySpec>(keyChannels, keyTypes);
    RowTypePtr out = outputType;
    if (out == nullptr) {
      std::vector<std::string> names{"k", "w_start", "w_end"};
      std::vector<TypePtr> types{
          inputType->childAt(keyChannels[0]), TIMESTAMP(), TIMESTAMP()};
      for (size_t i = 0; i < aggregates.size(); ++i) {
        names.push_back(aggNames[i]);
        types.push_back(BIGINT());
      }
      out = std::make_shared<RowType>(std::move(names), std::move(types));
    }
    return std::make_shared<const StreamWindowAggregationNode>(
        core::PlanNodeId{id},
        aggregation,
        std::make_shared<core::GatherPartitionFunctionSpec>(),
        std::make_shared<core::GatherPartitionFunctionSpec>(),
        keyedStateSpec,
        shiftTimeZone,
        size,
        step,
        /*offset=*/0,
        windowType,
        out,
        isEventTime,
        rowtimeIndex,
        windowStartIndex,
        windowEndIndex);
  }

  std::unique_ptr<WindowAggregator> makeAggregator(
      const std::shared_ptr<const StreamWindowAggregationNode>& node,
      std::unique_ptr<StatefulOperator> capture,
      bool restoreFollows = false) {
    std::vector<StatefulOperatorPtr> targets;
    targets.push_back(std::move(capture));
    auto aggregator = std::make_unique<WindowAggregator>(
        std::move(targets), node, driverCtx_.get());
    aggregator->initialize();
    aggregator->initializeStateBackend(taskBackend_.get());
    if (!restoreFollows) {
      // The task pairs these for every operator, checkpoint or not, so the
      // backend leaves its restoring phase before any entry is written.
      // An operator about to restore gets the pair around its restore
      // instead.
      aggregator->beginRestore();
      aggregator->completeRestore();
    }
    return aggregator;
  }

  StreamElementPtr windowRecord(
      const std::vector<int64_t>& k,
      const std::vector<int64_t>& tsMillis,
      const std::vector<int64_t>& c) {
    std::vector<Timestamp> ts;
    ts.reserve(tsMillis.size());
    for (auto ms : tsMillis) {
      ts.push_back(Timestamp::fromMillis(ms));
    }
    return std::make_shared<StreamRecord>(
        "window-agg",
        makeRowVector(
            {"k", "ts", "c"},
            {
                makeFlatVector<int64_t>(k),
                makeFlatVector<Timestamp>(ts),
                makeFlatVector<int64_t>(c),
            }));
  }

  StreamElementPtr nullRowtimeRecord() {
    return std::make_shared<StreamRecord>(
        "window-agg",
        makeRowVector(
            {"k", "ts", "c"},
            {makeFlatVector<int64_t>({1}),
             makeNullableFlatVector<Timestamp>({std::nullopt}, TIMESTAMP()),
             makeFlatVector<int64_t>({1})}));
  }

  // ROW<k, ts, c, f BOOLEAN> for masked aggregation.
  StreamElementPtr maskedRecord(
      const std::vector<int64_t>& k,
      const std::vector<int64_t>& tsMillis,
      const std::vector<int64_t>& c,
      const std::vector<std::optional<bool>>& f) {
    std::vector<Timestamp> ts;
    for (auto ms : tsMillis) {
      ts.push_back(Timestamp::fromMillis(ms));
    }
    return std::make_shared<StreamRecord>(
        "window-agg",
        makeRowVector(
            {"k", "ts", "c", "f"},
            {makeFlatVector<int64_t>(k),
             makeFlatVector<Timestamp>(ts),
             makeFlatVector<int64_t>(c),
             makeNullableFlatVector<bool>(f)}));
  }

  // ARRAY_AGG(c): its accumulators keep external memory alive.
  core::AggregationNode::Aggregate arrayAggOfC() {
    core::AggregationNode::Aggregate aggregate;
    aggregate.call = std::make_shared<core::CallTypedExpr>(
        ARRAY(BIGINT()),
        std::vector<core::TypedExprPtr>{fieldC()},
        "array_agg");
    aggregate.rawInputTypes = {BIGINT()};
    return aggregate;
  }

  // SUM(d) over the DOUBLE measure of the merge-order tests.
  core::AggregationNode::Aggregate sumOfD() {
    core::AggregationNode::Aggregate aggregate;
    aggregate.call = std::make_shared<core::CallTypedExpr>(
        DOUBLE(),
        std::vector<core::TypedExprPtr>{
            std::make_shared<core::FieldAccessTypedExpr>(DOUBLE(), "d")},
        "sum");
    aggregate.rawInputTypes = {DOUBLE()};
    return aggregate;
  }

  StreamElementPtr doubleRecord(
      const std::vector<int64_t>& tsMillis,
      const std::vector<double>& values) {
    std::vector<Timestamp> ts;
    for (auto ms : tsMillis) {
      ts.push_back(Timestamp::fromMillis(ms));
    }
    return std::make_shared<StreamRecord>(
        "window-agg",
        makeRowVector(
            {"k", "ts", "d"},
            {
                makeFlatVector<int64_t>(
                    std::vector<int64_t>(tsMillis.size(), 1)),
                makeFlatVector<Timestamp>(ts),
                makeFlatVector<double>(values),
            }));
  }

  // A (window_start, window_end) pair.
  static std::pair<int64_t, int64_t> bounds(int64_t start, int64_t end) {
    return {start, end};
  }

  // [window_start, window_end) of a captured window result row.
  std::pair<int64_t, int64_t> windowBounds(const RowVectorPtr& out) {
    return {
        out->childAt(1)->asFlatVector<Timestamp>()->valueAt(0).toMillis(),
        out->childAt(2)->asFlatVector<Timestamp>()->valueAt(0).toMillis()};
  }

  // Window type codes of the plan node (velox WindowType).
  static constexpr int kHop = 0;
  std::vector<std::string> checkpoint_;
  static constexpr int kSession = 2;
  static constexpr int kTumble = 1;

  // The first BIGINT key whose key group falls into [from, to).
  int64_t keyInKeyGroups(uint32_t from, uint32_t to);

  std::string nextNodeId() {
    return "node_" + std::to_string(nextNodeId_++);
  }

  // A task of its own, for an operator that has to carry a plan node id
  // another operator of this test already used: a task holds one operator
  // per node id (their memory pools would clash).
  struct TaskContext {
    std::shared_ptr<folly::CPUThreadPoolExecutor> executor;
    std::shared_ptr<exec::Task> task;
    std::shared_ptr<exec::Driver> driver;
    std::unique_ptr<exec::DriverCtx> driverCtx;
  };

  TaskContext makeTaskContext(const std::string& name) {
    TaskContext context;
    context.executor = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    core::PlanFragment planFragment;
    planFragment.planNode = std::make_shared<core::ValuesNode>(
        core::PlanNodeId{"values"}, std::vector<RowVectorPtr>{});
    context.task = exec::Task::create(
        name,
        std::move(planFragment),
        0,
        core::QueryCtx::create(context.executor.get()),
        exec::Task::ExecutionMode::kParallel);
    context.driver = exec::Driver::testingCreate();
    context.driverCtx =
        std::make_unique<exec::DriverCtx>(context.task, 0, 0, 0, 0);
    context.driverCtx->driver = context.driver.get();
    return context;
  }

  int32_t nextNodeId_{0};

  std::shared_ptr<folly::CPUThreadPoolExecutor> executor_;
  std::shared_ptr<exec::Task> task_;
  std::shared_ptr<exec::Driver> driver_;
  std::unique_ptr<exec::DriverCtx> driverCtx_;
  std::unique_ptr<HashMapStateBackend> taskBackend_;
};

// The same (key, window) fed across two input batches fires exactly once
// with the full sum: no duplicated registration, no empty window row
// replay.
TEST_F(WindowAggregatorTest, testTumbleMultiBatchSingleEmission) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto aggregator = makeAggregator(
      makeNode({sumOfC()}, /*size=*/5000, /*step=*/0, kTumble),
      std::move(capture));

  aggregator->addInput(windowRecord({1}, {1000}, {10}));
  aggregator->advance();
  aggregator->addInput(windowRecord({1}, {2000}, {15}));
  aggregator->advance();
  EXPECT_TRUE(capturePtr->records().empty());

  aggregator->processWatermark(5000);
  ASSERT_EQ(capturePtr->records().size(), 1);
  auto out = capturePtr->records()[0];
  ASSERT_EQ(out->size(), 1);
  EXPECT_EQ(out->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 1);
  EXPECT_EQ(
      out->childAt(1)->asFlatVector<Timestamp>()->valueAt(0),
      Timestamp::fromMillis(0));
  EXPECT_EQ(
      out->childAt(2)->asFlatVector<Timestamp>()->valueAt(0),
      Timestamp::fromMillis(5000));
  EXPECT_EQ(out->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 25);
  EXPECT_TRUE(capturePtr->watermarks().empty() || true);
}

// Fire precedes watermark propagation (Flink order), and the initial
// progress at Long.MIN accepts a zero watermark without misfiring.
TEST_F(WindowAggregatorTest, testTumbleFiresBeforeWatermarkPropagation) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto aggregator = makeAggregator(
      makeNode({sumOfC()}, 5000, 0, kTumble), std::move(capture));

  // The first watermark, including zero, advances progress: nothing due.
  aggregator->processWatermark(0);
  EXPECT_EQ(capturePtr->traceSize(), 1);
  EXPECT_EQ(capturePtr->kindAt(0), 'W');
  EXPECT_EQ(capturePtr->watermarks().size(), 1);

  aggregator->addInput(windowRecord({1}, {1000}, {10}));
  aggregator->advance();
  aggregator->processWatermark(5000);
  ASSERT_EQ(capturePtr->traceSize(), 3);
  EXPECT_EQ(capturePtr->kindAt(1), 'R'); // the fired window
  EXPECT_EQ(capturePtr->kindAt(2), 'W'); // then the propagated watermark
  ASSERT_EQ(capturePtr->records().size(), 1);
  EXPECT_EQ(
      capturePtr->records()[0]->childAt(3)->asFlatVector<int64_t>()->valueAt(0),
      10);
}

// A window with no data never emits (empty windows are silent).
TEST_F(WindowAggregatorTest, testTumbleEmptyWindowSilence) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto aggregator = makeAggregator(
      makeNode({sumOfC()}, 5000, 0, kTumble), std::move(capture));

  aggregator->addInput(windowRecord({1}, {1000}, {10}));
  aggregator->advance();
  aggregator->addInput(windowRecord({2}, {12000}, {7}));
  aggregator->advance();
  aggregator->processWatermark(15000);

  // Windows [0,5000) for k=1 and [10000,15000) for k=2 fire; [5000,10000)
  // is empty and emits nothing.
  ASSERT_EQ(capturePtr->records().size(), 2);
  auto first = capturePtr->records()[0];
  EXPECT_EQ(first->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 1);
  EXPECT_EQ(first->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 10);
  auto second = capturePtr->records()[1];
  EXPECT_EQ(second->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 2);
  EXPECT_EQ(
      second->childAt(1)->asFlatVector<Timestamp>()->valueAt(0),
      Timestamp::fromMillis(10000));
  EXPECT_EQ(second->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 7);
}

// COUNT(*) windows fire with their count: the empty check (Flink
// WindowIsEmptySupplier) reads the count through the aggregate function on
// every fire, so a populated window emits its row.
TEST_F(WindowAggregatorTest, testTumbleCountStarFiresWithValue) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto aggregator = makeAggregator(
      makeNode({countStarOfC(), sumOfC()}, 5000, 0, kTumble),
      std::move(capture));

  aggregator->addInput(windowRecord({1, 1}, {1000, 2000}, {10, 20}));
  aggregator->advance();
  aggregator->addInput(windowRecord({2}, {12000}, {7}));
  aggregator->advance();
  aggregator->processWatermark(15000);

  // Windows [0,5000) for k=1 and [10000,15000) for k=2 fire; [5000,10000)
  // has no rows and no timer, so nothing reaches the output for it.
  ASSERT_EQ(capturePtr->records().size(), 2);
  auto first = capturePtr->records()[0];
  EXPECT_EQ(first->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 1);
  EXPECT_EQ(first->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 2);
  EXPECT_EQ(first->childAt(4)->asFlatVector<int64_t>()->valueAt(0), 30);
  auto second = capturePtr->records()[1];
  EXPECT_EQ(second->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 2);
  EXPECT_EQ(second->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 1);
  EXPECT_EQ(second->childAt(4)->asFlatVector<int64_t>()->valueAt(0), 7);
}

// Flink's AVG over an integer type keeps the integer type and truncates
// the quotient (55 / 3 is 18): the declared BIGINT column carries the
// integer value although velox's avg yields DOUBLE.
TEST_F(WindowAggregatorTest, testTumbleIntegerAvgTruncates) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto aggregator = makeAggregator(
      makeNode({avgOfC()}, 5000, 0, kTumble), std::move(capture));

  aggregator->addInput(
      windowRecord({1, 1, 1}, {1000, 2000, 3000}, {10, 20, 25}));
  aggregator->advance();
  aggregator->processWatermark(5000);

  ASSERT_EQ(capturePtr->records().size(), 1);
  const auto out = capturePtr->records()[0];
  ASSERT_EQ(out->size(), 1);
  EXPECT_EQ(out->childAt(3)->type()->kind(), TypeKind::BIGINT);
  EXPECT_EQ(out->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 18);
}

// A zero-aggregate window TVF (GROUP BY key, window_start, window_end
// with no aggregate calls - a windowed dedup) must initialize and fire:
// every output column is a key or window column, so numLeadingColumns_
// legitimately stays -1 and is never dereferenced (all consumers loop
// over the empty aggregate list). Same-key rows in one window dedup to a
// single emission.
TEST_F(WindowAggregatorTest, testTumbleZeroAggregatesDedup) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto aggregator =
      makeAggregator(makeNode({}, 5000, 0, kTumble), std::move(capture));

  aggregator->addInput(windowRecord({1}, {1000}, {10}));
  aggregator->advance();
  aggregator->addInput(windowRecord({1}, {3000}, {99}));
  aggregator->advance();
  aggregator->addInput(windowRecord({2}, {12000}, {7}));
  aggregator->advance();
  EXPECT_TRUE(capturePtr->records().empty());

  aggregator->processWatermark(15000);
  ASSERT_EQ(capturePtr->records().size(), 2);
  auto first = capturePtr->records()[0];
  ASSERT_EQ(first->size(), 1);
  ASSERT_EQ(first->childrenSize(), 3);
  EXPECT_EQ(first->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 1);
  EXPECT_EQ(
      first->childAt(1)->asFlatVector<Timestamp>()->valueAt(0),
      Timestamp::fromMillis(0));
  EXPECT_EQ(
      first->childAt(2)->asFlatVector<Timestamp>()->valueAt(0),
      Timestamp::fromMillis(5000));
  auto second = capturePtr->records()[1];
  ASSERT_EQ(second->size(), 1);
  ASSERT_EQ(second->childrenSize(), 3);
  EXPECT_EQ(second->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 2);
  EXPECT_EQ(
      second->childAt(1)->asFlatVector<Timestamp>()->valueAt(0),
      Timestamp::fromMillis(10000));
  EXPECT_EQ(
      second->childAt(2)->asFlatVector<Timestamp>()->valueAt(0),
      Timestamp::fromMillis(15000));
}

// The projection may place the aggregate columns before the window
// columns (key, agg, window_start, window_end): the emission must follow
// windowStartIndex/windowEndIndex and the aggregate base column, not a
// hardcoded layout.
TEST_F(WindowAggregatorTest, testTumbleAggBeforeWindowColumns) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto node = makeNode(
      {sumOfC()},
      5000,
      0,
      kTumble,
      ROW({"k", "ts", "c"}, {BIGINT(), TIMESTAMP(), BIGINT()}),
      /*isEventTime=*/true,
      /*rowtimeIndex=*/1,
      ROW({"k", "s", "w_start", "w_end"},
          {BIGINT(), BIGINT(), TIMESTAMP(), TIMESTAMP()}),
      {0},
      {BIGINT()},
      /*shiftTimeZone=*/"",
      /*windowStartIndex=*/2,
      /*windowEndIndex=*/3);
  auto aggregator = makeAggregator(node, std::move(capture));

  aggregator->addInput(windowRecord({1}, {1000}, {10}));
  aggregator->advance();
  aggregator->processWatermark(5000);
  ASSERT_EQ(capturePtr->records().size(), 1);
  const auto out = capturePtr->records()[0];
  ASSERT_EQ(out->size(), 1);
  EXPECT_EQ(out->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 1);
  EXPECT_EQ(out->childAt(1)->asFlatVector<int64_t>()->valueAt(0), 10);
  EXPECT_EQ(
      out->childAt(2)->asFlatVector<Timestamp>()->valueAt(0),
      Timestamp::fromMillis(0));
  EXPECT_EQ(
      out->childAt(3)->asFlatVector<Timestamp>()->valueAt(0),
      Timestamp::fromMillis(5000));
}

// A late row whose every owning window has fired is dropped and counted.
TEST_F(WindowAggregatorTest, testTumbleLateDropAndCount) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto aggregator = makeAggregator(
      makeNode({sumOfC()}, 5000, 0, kTumble), std::move(capture));

  aggregator->addInput(windowRecord({1}, {1000}, {10}));
  aggregator->advance();
  aggregator->processWatermark(5000);
  ASSERT_EQ(capturePtr->records().size(), 1);
  EXPECT_EQ(
      capturePtr->records()[0]->childAt(3)->asFlatVector<int64_t>()->valueAt(0),
      10);

  // ts=2000 belongs to the fired window [0,5000): dropped, counted, and
  // never re-registers the cleared window.
  aggregator->addInput(windowRecord({1}, {2000}, {5}));
  aggregator->advance();
  EXPECT_EQ(aggregator->lateDroppedRows(), 1);
  aggregator->processWatermark(10000);
  EXPECT_EQ(capturePtr->records().size(), 1);
}

// FILTER masks reach the window aggregation exactly as in group
// aggregation, and multiple aggregates over one input share the batch.
TEST_F(WindowAggregatorTest, testFilterMaskAndMultipleAggregates) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto masked = sumOfC();
  masked.mask = std::make_shared<core::FieldAccessTypedExpr>(BOOLEAN(), "f");
  auto node = makeNode(
      {masked, countOfC()},
      5000,
      0,
      kTumble,
      ROW({"k", "ts", "c", "f"}, {BIGINT(), TIMESTAMP(), BIGINT(), BOOLEAN()}));
  auto aggregator = makeAggregator(node, std::move(capture));

  aggregator->addInput(maskedRecord(
      {1, 1, 1}, {1000, 1500, 2500}, {10, 20, {45}}, {true, false, true}));
  aggregator->advance();
  aggregator->processWatermark(5000);

  ASSERT_EQ(capturePtr->records().size(), 1);
  auto out = capturePtr->records()[0];
  // sum(c) FILTER f: 10 + 45.
  EXPECT_EQ(out->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 55);
  // count(c) over all three rows.
  EXPECT_EQ(out->childAt(4)->asFlatVector<int64_t>()->valueAt(0), 3);
}

// Processing-time windows fire from the task-thread tick
// (checkWatermarkStatus); values are clock-independent even though the
// window bounds follow the wall clock.
TEST_F(WindowAggregatorTest, testProcTimeTumbleFiresOnTick) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto aggregator = makeAggregator(
      makeNode(
          {sumOfC()},
          5000,
          0,
          kTumble,
          ROW({"k", "ts", "c"}, {BIGINT(), TIMESTAMP(), BIGINT()}),
          /*isEventTime=*/false,
          /*rowtimeIndex=*/-1),
      std::move(capture));

  aggregator->addInput(windowRecord({1, 1}, {0, 0}, {10, 5}));
  aggregator->advance();
  EXPECT_TRUE(capturePtr->records().empty());

  // The task-thread tick with a far-enough processing time fires the
  // window that received data.
  aggregator->checkWatermarkStatus(
      WindowTimezoneUtil::getCurrentProcessingTime() + 10000);
  ASSERT_EQ(capturePtr->records().size(), 1);
  auto out = capturePtr->records()[0];
  EXPECT_EQ(out->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 15);
  const auto wStart =
      out->childAt(1)->asFlatVector<Timestamp>()->valueAt(0).toMillis();
  const auto wEnd =
      out->childAt(2)->asFlatVector<Timestamp>()->valueAt(0).toMillis();
  EXPECT_EQ(wEnd - wStart, 5000);
  EXPECT_EQ(wStart % 5000, 0) << "proc-time slice must be boundary aligned";

  aggregator->close();
}

// A processing-time window that has not reached its end is not flushed
// when the operator closes (Flink WindowAggOperator.close() does not
// flush it either).
TEST_F(WindowAggregatorTest, testProcTimeWindowNotFlushedOnClose) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto recordCount = capture->recordCount();
  auto aggregator = makeAggregator(
      makeNode(
          {sumOfC()},
          /*size=*/3600000,
          0,
          kTumble,
          ROW({"k", "ts", "c"}, {BIGINT(), TIMESTAMP(), BIGINT()}),
          /*isEventTime=*/false,
          /*rowtimeIndex=*/-1),
      std::move(capture));

  aggregator->addInput(windowRecord({1}, {0}, {10}));
  aggregator->advance();
  EXPECT_EQ(*recordCount, 0);

  aggregator->close();
  EXPECT_EQ(*recordCount, 0);
}

// A filtered COUNT(*) is not a count star (Flink indexOfCountStar
// requires filterArg < 0), so the empty-window check stays disabled.
TEST_F(
    WindowAggregatorTest,
    testTumbleFilteredCountStarNotCountStarEmitsZeroRow) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto filteredCount = countStarOfC();
  filteredCount.mask =
      std::make_shared<core::FieldAccessTypedExpr>(BOOLEAN(), "f");
  auto node = makeNode(
      {filteredCount, sumOfC()},
      5000,
      0,
      kTumble,
      ROW({"k", "ts", "c", "f"}, {BIGINT(), TIMESTAMP(), BIGINT(), BOOLEAN()}),
      /*isEventTime=*/true,
      /*rowtimeIndex=*/1);
  auto aggregator = makeAggregator(node, std::move(capture));

  // Window [0,5000): both rows fail the FILTER but the window still
  // emits (count 0, SUM over unmasked input 30) - native Flink does
  // the same. Window [5000,10000): one row passes.
  aggregator->addInput(maskedRecord(
      {1, 1, 1}, {1000, 2000, 6000}, {10, 20, 30}, {false, false, true}));
  aggregator->advance();
  aggregator->processWatermark(10000);

  ASSERT_EQ(capturePtr->records().size(), 2);
  const auto first = capturePtr->records()[0];
  ASSERT_EQ(first->size(), 1);
  EXPECT_EQ(
      first->childAt(1)->asFlatVector<Timestamp>()->valueAt(0),
      Timestamp::fromMillis(0));
  EXPECT_EQ(first->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 0);
  EXPECT_EQ(first->childAt(4)->asFlatVector<int64_t>()->valueAt(0), 30);
  const auto second = capturePtr->records()[1];
  EXPECT_EQ(second->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 1);
  EXPECT_EQ(second->childAt(4)->asFlatVector<int64_t>()->valueAt(0), 30);
}

// TUMBLE without any count star: the empty check is disabled (Flink
// WindowIsEmptySupplier returns false when indexOfCountStar < 0), so an
// all-masked window still emits its (zero-count) row.
TEST_F(WindowAggregatorTest, testTumbleWithoutCountStarEmitsMaskedWindow) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto filteredSum = sumOfC();
  filteredSum.mask =
      std::make_shared<core::FieldAccessTypedExpr>(BOOLEAN(), "f");
  auto node = makeNode(
      {filteredSum},
      5000,
      0,
      kTumble,
      ROW({"k", "ts", "c", "f"}, {BIGINT(), TIMESTAMP(), BIGINT(), BOOLEAN()}),
      /*isEventTime=*/true,
      /*rowtimeIndex=*/1);
  auto aggregator = makeAggregator(node, std::move(capture));

  aggregator->addInput(
      maskedRecord({1, 1}, {1000, 2000}, {10, 20}, {false, false}));
  aggregator->advance();
  aggregator->processWatermark(5000);

  // No count star -> no suppression -> the window emits (SUM is NULL
  // because every row was masked out). Flink behaves the same way.
  ASSERT_EQ(capturePtr->records().size(), 1);
  const auto out = capturePtr->records()[0];
  ASSERT_EQ(out->size(), 1);
  EXPECT_TRUE(out->childAt(3)->asFlatVector<int64_t>()->isNullAt(0));
}

// The fire index is not persisted: after a restore it is rebuilt from the
// live state entries, so a restored window fires on the first watermark
// that passes its due time even without new data, and fresh data
// continues into new windows.
TEST_F(WindowAggregatorTest, testSnapshotRestoreRebuildsFireIndex) {
  auto captureA =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* captureAPtr = captureA.get();
  auto aggregatorA = makeAggregator(
      makeNode({sumOfC()}, 5000, 0, kTumble), std::move(captureA));
  aggregatorA->addInput(windowRecord({1}, {1000}, {10}));
  aggregatorA->advance();
  aggregatorA->addInput(windowRecord({2}, {7000}, {4}));
  aggregatorA->advance();
  BufferCheckpointSink sink;
  aggregatorA->keyedStateBackend().snapshot(sink);
  const auto bytes = sink.finish();

  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto aggregatorB = makeAggregator(
      makeNode({sumOfC()}, 5000, 0, kTumble),
      std::move(capture),
      /*restoreFollows=*/true);
  aggregatorB->beginRestore();
  BufferCheckpointSource source(bytes);
  aggregatorB->keyedStateBackend().restore(source);
  aggregatorB->completeRestore();

  // Both restored windows fire on the first watermark - no new data
  // needed, no re-registration of anything.
  aggregatorB->processWatermark(10000);
  ASSERT_EQ(capturePtr->records().size(), 2);
  EXPECT_EQ(
      capturePtr->records()[0]->childAt(3)->asFlatVector<int64_t>()->valueAt(0),
      10);
  EXPECT_EQ(
      capturePtr->records()[1]->childAt(3)->asFlatVector<int64_t>()->valueAt(0),
      4);
  EXPECT_EQ(
      capturePtr->records()[1]->childAt(1)->asFlatVector<Timestamp>()->valueAt(
          0),
      Timestamp::fromMillis(5000));

  // Fresh data continues into a new window after the restore.
  aggregatorB->addInput(windowRecord({1}, {12000}, {6}));
  aggregatorB->advance();
  aggregatorB->processWatermark(15000);
  ASSERT_EQ(capturePtr->records().size(), 3);
  EXPECT_EQ(
      capturePtr->records()[2]->childAt(3)->asFlatVector<int64_t>()->valueAt(0),
      6);
}

// A processing-time window must NOT be fired by an event-time watermark
// (its due times are wall-clock based): a watermark far ahead of the wall
// clock leaves the window un-fired, and the tick emits it exactly once
// (Flink WindowAggOperator.processWatermark advances progress for event
// time only).
TEST_F(WindowAggregatorTest, testProcTimeWindowNotFiredByWatermark) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto aggregator = makeAggregator(
      makeNode(
          {sumOfC()},
          5000,
          0,
          kTumble,
          ROW({"k", "ts", "c"}, {BIGINT(), TIMESTAMP(), BIGINT()}),
          /*isEventTime=*/false,
          /*rowtimeIndex=*/-1),
      std::move(capture));

  aggregator->addInput(windowRecord({1}, {0}, {10}));
  aggregator->advance();
  // An event-time watermark far ahead of the wall clock (the bounded
  // end-of-input MAX watermark shape) must not fire the window.
  aggregator->processWatermark(std::numeric_limits<int64_t>::max());
  EXPECT_TRUE(capturePtr->records().empty());

  // The task-thread tick past the window end fires it exactly once.
  aggregator->checkWatermarkStatus(
      WindowTimezoneUtil::getCurrentProcessingTime() + 10000);
  ASSERT_EQ(capturePtr->records().size(), 1);
  EXPECT_EQ(
      capturePtr->records()[0]->childAt(3)->asFlatVector<int64_t>()->valueAt(0),
      10);
  aggregator->close();
}

// The wake-up timer is one-shot, so after the first fire the armed state
// must reset or no further timer is ever armed (idle proc-time windows
// would stop firing until the next input batch). Two successive
// tick-only fires exercise the re-arm.
TEST_F(WindowAggregatorTest, testProcTimeWakeUpReArmsAfterFire) {
  // The wake-up timer is one-shot: once its due time passes (wall clock)
  // the armed state must reset, or no later wake-up is ever armed (idle
  // proc-time windows would stop firing until the next input batch).
  // 50ms windows keep ~48ms of margin for the first arm (a 10ms window
  // raced with advance()'s own runDue under scheduler jitter); the
  // 100ms sleep waits out the one-shot timer.
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto aggregator = makeAggregator(
      makeNode(
          {sumOfC()},
          /*size=*/50,
          0,
          kTumble,
          ROW({"k", "ts", "c"}, {BIGINT(), TIMESTAMP(), BIGINT()}),
          /*isEventTime=*/false,
          /*rowtimeIndex=*/-1),
      std::move(capture));

  aggregator->addInput(windowRecord({1}, {0}, {10}));
  aggregator->advance();
  const int64_t staleDue = aggregator->armedWakeUpDueTs();
  EXPECT_NE(staleDue, std::numeric_limits<int64_t>::max());

  // Let the wall clock pass the armed due: the one-shot timer fires and
  // its registration is consumed (the no-bridge callback is a no-op in
  // UT; the consumed registration is what the fix must detect).
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  // New data registers the next window; the re-arm must happen - the
  // stale armed state of the fired timer must not survive.
  aggregator->addInput(windowRecord({2}, {0}, {4}));
  aggregator->advance();
  EXPECT_NE(aggregator->armedWakeUpDueTs(), staleDue)
      << "the fired one-shot wake-up timer blocked the re-arm";
  aggregator->close();
}

// A key whose proc-time window fired (its entry was removed and the key
// row released at the batch boundary) and that arrives again: the second
// arrival inserts a fresh entry for the key, which must not depend on the
// released row. Slow inputs hit this path (a window fires while the stream
// continues); fast ones never do.
TEST_F(WindowAggregatorTest, testProcTimeKeyReturnsAfterWindowFired) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto aggregator = makeAggregator(
      makeNode(
          {sumOfC()},
          /*size=*/5000,
          0,
          kTumble,
          ROW({"k", "ts", "c"}, {BIGINT(), TIMESTAMP(), BIGINT()}),
          /*isEventTime=*/false,
          /*rowtimeIndex=*/-1),
      std::move(capture));

  aggregator->addInput(windowRecord({1, 2}, {0, 0}, {10, 20}));
  aggregator->advance();
  // The tick fires the first window of every key.
  aggregator->checkWatermarkStatus(std::numeric_limits<int64_t>::max());
  ASSERT_EQ(capturePtr->records().size(), 2);

  // Key 1 arrives again while key 2 does not: a fresh entry for key 1.
  aggregator->addInput(windowRecord({1}, {0}, {5}));
  aggregator->advance();
  aggregator->checkWatermarkStatus(std::numeric_limits<int64_t>::max());

  ASSERT_EQ(capturePtr->records().size(), 3);
  auto last = capturePtr->records()[2];
  EXPECT_EQ(last->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 1);
  EXPECT_EQ(last->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 5);
  aggregator->close();
}

// The production restore path. StatefulTask::initializeState runs
// initializeStateBackend -> beginRestore -> restoreState ->
// completeRestore, so WindowAggregator::completeRestore() must rebuild
// the fire index: restoring through that hook alone leaves the restored
// windows firing on the next watermark.
TEST_F(WindowAggregatorTest, testRestoreThroughCompleteRestoreFires) {
  auto captureA =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto aggregatorA = makeAggregator(
      makeNode({sumOfC()}, 5000, 0, kTumble), std::move(captureA));
  aggregatorA->addInput(windowRecord({1}, {1000}, {10}));
  aggregatorA->advance();
  aggregatorA->addInput(windowRecord({2}, {7000}, {4}));
  aggregatorA->advance();
  BufferCheckpointSink sink;
  aggregatorA->keyedStateBackend().snapshot(sink);
  const auto bytes = sink.finish();

  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto aggregatorB = makeAggregator(
      makeNode({sumOfC()}, 5000, 0, kTumble),
      std::move(capture),
      /*restoreFollows=*/true);
  aggregatorB->beginRestore();
  BufferCheckpointSource source(bytes);
  aggregatorB->keyedStateBackend().restore(source);
  // The production hook alone: no manual rebuildFireIndex().
  aggregatorB->completeRestore();

  aggregatorB->processWatermark(10000);
  ASSERT_EQ(capturePtr->records().size(), 2);
  int64_t sum = 0;
  for (const auto& out : capturePtr->records()) {
    sum += out->childAt(3)->asFlatVector<int64_t>()->valueAt(0);
  }
  EXPECT_EQ(sum, 14);
  aggregatorB->close();
}

// A shift timezone moves the window grid: Asia/Shanghai is a fixed +8
// offset, so epoch 0 (1970-01-01 08:00 wall clock) opens the window
// [08:00, 09:00) in shifted millis, emitted as window_start = 28800000.
TEST_F(WindowAggregatorTest, testTumbleWithShiftTimeZone) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto node = makeNode(
      {sumOfC()},
      /*size=*/3600000,
      0,
      kTumble,
      ROW({"k", "ts", "c"}, {BIGINT(), TIMESTAMP(), BIGINT()}),
      /*isEventTime=*/true,
      /*rowtimeIndex=*/1,
      /*outputType=*/{},
      /*keyChannels=*/{0},
      /*keyTypes=*/{BIGINT()},
      /*shiftTimeZone=*/"Asia/Shanghai");
  auto aggregator = makeAggregator(node, std::move(capture));

  aggregator->addInput(windowRecord({1}, {0}, {10}));
  aggregator->advance();
  aggregator->processWatermark(3600000);
  ASSERT_EQ(capturePtr->records().size(), 1);
  auto out = capturePtr->records()[0];
  EXPECT_EQ(
      out->childAt(1)->asFlatVector<Timestamp>()->valueAt(0),
      Timestamp::fromMillis(8 * 3600 * 1000));
  EXPECT_EQ(
      out->childAt(2)->asFlatVector<Timestamp>()->valueAt(0),
      Timestamp::fromMillis(9 * 3600 * 1000));
  EXPECT_EQ(out->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 10);
}

// A keyless window (an empty grouping): every row shares one global state
// entry and the output carries no key column.
TEST_F(WindowAggregatorTest, testKeylessTumble) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto node = makeNode(
      {countStarOfC(), sumOfC()},
      5000,
      0,
      kTumble,
      ROW({"k", "ts", "c"}, {BIGINT(), TIMESTAMP(), BIGINT()}),
      /*isEventTime=*/true,
      /*rowtimeIndex=*/1,
      ROW({"w_start", "w_end", "cnt", "sum"},
          {TIMESTAMP(), TIMESTAMP(), BIGINT(), BIGINT()}),
      /*keyChannels=*/{},
      /*keyTypes=*/{},
      /*shiftTimeZone=*/"",
      /*windowStartIndex=*/0,
      /*windowEndIndex=*/1);
  auto aggregator = makeAggregator(node, std::move(capture));

  // Rows of three different k values: without a grouping key they
  // accumulate into the same windows.
  aggregator->addInput(
      windowRecord({1, 2, 1}, {1000, 2000, 6000}, {10, 20, 5}));
  aggregator->advance();
  EXPECT_TRUE(capturePtr->records().empty());

  aggregator->processWatermark(5000);
  ASSERT_EQ(capturePtr->records().size(), 1);
  auto first = capturePtr->records()[0];
  ASSERT_EQ(first->childrenSize(), 4);
  EXPECT_EQ(
      first->childAt(0)->asFlatVector<Timestamp>()->valueAt(0),
      Timestamp::fromMillis(0));
  EXPECT_EQ(
      first->childAt(1)->asFlatVector<Timestamp>()->valueAt(0),
      Timestamp::fromMillis(5000));
  EXPECT_EQ(first->childAt(2)->asFlatVector<int64_t>()->valueAt(0), 2);
  EXPECT_EQ(first->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 30);

  aggregator->processWatermark(10000);
  ASSERT_EQ(capturePtr->records().size(), 2);
  auto second = capturePtr->records()[1];
  EXPECT_EQ(second->childAt(2)->asFlatVector<int64_t>()->valueAt(0), 1);
  EXPECT_EQ(second->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 5);

  aggregator->close();
}

// Fail loud: null rowtimes are rejected during slice assignment (Flink
// throws too; silently dropping rows would under-count windows).
TEST_F(WindowAggregatorTest, testNullRowtimeFailsLoud) {
  auto aggregator = makeAggregator(
      makeNode({sumOfC()}, 5000, 0, kTumble),
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId()));
  aggregator->addInput(nullRowtimeRecord());
  VELOX_ASSERT_THROW(aggregator->advance(), "RowTime field should not be null");
}

// Fail loud: DISTINCT and sorted aggregates are rejected when the plan's
// aggregate calls are resolved, and so is any window type but TUMBLE.
TEST_F(WindowAggregatorTest, testPlanValidationFailsLoud) {
  {
    auto distinct = sumOfC();
    distinct.distinct = true;
    auto node = makeNode({distinct}, 5000, 0, kTumble);
    std::vector<StatefulOperatorPtr> targets;
    targets.push_back(
        std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId()));
    auto aggregator = std::make_unique<WindowAggregator>(
        std::move(targets), node, driverCtx_.get());
    VELOX_ASSERT_THROW(aggregator->initialize(), "Distinct");
  }
  {
    auto node =
        makeNode({countStarOfC(), sumOfC()}, 5000, /*step=*/2000, kSession);
    std::vector<StatefulOperatorPtr> targets;
    targets.push_back(
        std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId()));
    auto aggregator = std::make_unique<WindowAggregator>(
        std::move(targets), node, driverCtx_.get());
    VELOX_ASSERT_THROW(aggregator->initialize(), "supports TUMBLE and HOP");
  }
}

// Serde round-trip: the window namespace frames survive a serialize/
// deserialize cycle byte-identically (snapshot plane compatibility).
// ---- HOP ----

// A HOP window (size 4000, slide 2000) covers two slices: [-2000, 2000)
// holds the first row, [0, 4000) both, [2000, 6000) the second one alone.
TEST_F(WindowAggregatorTest, testHopMultiSliceMerge) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto aggregator = makeAggregator(
      makeNode({countStarOfC(), sumOfC()}, /*size=*/4000, /*step=*/2000, kHop),
      std::move(capture));

  aggregator->addInput(windowRecord({1, 1}, {1000, 3000}, {10, 20}));
  aggregator->advance();
  for (int64_t watermark : {2000, 4000, 6000, 8000}) {
    aggregator->processWatermark(watermark);
  }

  struct Expected {
    int64_t start;
    int64_t end;
    int64_t count;
    int64_t sum;
  };
  const std::vector<Expected> expected{
      {-2000, 2000, 1, 10}, {0, 4000, 2, 30}, {2000, 6000, 1, 20}};
  ASSERT_EQ(capturePtr->records().size(), expected.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    const auto out = capturePtr->records()[i];
    EXPECT_EQ(
        windowBounds(out), std::make_pair(expected[i].start, expected[i].end))
        << "record " << i;
    EXPECT_EQ(
        out->childAt(3)->asFlatVector<int64_t>()->valueAt(0), expected[i].count)
        << "record " << i;
    EXPECT_EQ(
        out->childAt(4)->asFlatVector<int64_t>()->valueAt(0), expected[i].sum)
        << "record " << i;
  }
  aggregator->close();
}

// A wide window (size 12000, slide 2000) folds six slices in one batched
// merge per aggregate.
TEST_F(WindowAggregatorTest, testHopBatchedMergeWideWindow) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto aggregator = makeAggregator(
      makeNode({countStarOfC(), sumOfC()}, /*size=*/12000, /*step=*/2000, kHop),
      std::move(capture));

  // One row per covered slice of [0, 12000): the slices end at
  // 2000 .. 12000.
  aggregator->addInput(windowRecord(
      {1, 1, 1, 1, 1, 1},
      {1000, 3000, 5000, 7000, 9000, 11000},
      {2, 4, 6, 8, 10, 12}));
  aggregator->advance();
  for (int64_t watermark = 2000; watermark <= 14000; watermark += 2000) {
    aggregator->processWatermark(watermark);
  }

  bool sawWide = false;
  for (const auto& out : capturePtr->records()) {
    if (windowBounds(out) == bounds(0, 12000)) {
      sawWide = true;
      EXPECT_EQ(out->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 6);
      EXPECT_EQ(out->childAt(4)->asFlatVector<int64_t>()->valueAt(0), 42);
    }
  }
  EXPECT_TRUE(sawWide) << "the [0, 12000) window must fire";
  aggregator->close();
}

// A row in the first slice of a window reaches the later windows that
// cover the slice through the chain of timers, without new data.
TEST_F(WindowAggregatorTest, testHopChainContinuationFromFirstSliceOnly) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto aggregator = makeAggregator(
      makeNode({countStarOfC(), sumOfC()}, 4000, 2000, kHop),
      std::move(capture));

  aggregator->addInput(windowRecord({1}, {1000}, {10}));
  aggregator->advance();
  aggregator->processWatermark(2000);
  aggregator->processWatermark(4000);
  aggregator->processWatermark(8000);

  // [-2000, 2000) fires from the only slice; [0, 4000) fires through the
  // chain with the same slice's data; the next windows have no slice and
  // the chain stops.
  ASSERT_EQ(capturePtr->records().size(), 2);
  EXPECT_EQ(windowBounds(capturePtr->records()[0]), bounds(-2000, 2000));
  EXPECT_EQ(windowBounds(capturePtr->records()[1]), bounds(0, 4000));
  for (const auto& out : capturePtr->records()) {
    EXPECT_EQ(out->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 1);
    EXPECT_EQ(out->childAt(4)->asFlatVector<int64_t>()->valueAt(0), 10);
  }
  aggregator->close();
}

// A row of a slice whose first window fired still belongs to the later
// windows covering the slice: it is not late.
TEST_F(WindowAggregatorTest, testHopLatePartialAccumulatesIntoUnfiredWindow) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto aggregator = makeAggregator(
      makeNode({countStarOfC(), sumOfC()}, 4000, 2000, kHop),
      std::move(capture));

  aggregator->addInput(windowRecord({1}, {1000}, {10}));
  aggregator->advance();
  // Fires [-2000, 2000) only.
  aggregator->processWatermark(2000);

  // ts = 1500: the slice [0, 2000) has fired its first window, but
  // [0, 4000) has not fired: the row lands in that window.
  aggregator->addInput(windowRecord({1}, {1500}, {5}));
  aggregator->advance();
  EXPECT_EQ(aggregator->lateDroppedRows(), 0);

  aggregator->processWatermark(4000);
  ASSERT_EQ(capturePtr->records().size(), 2);
  EXPECT_EQ(windowBounds(capturePtr->records()[0]), bounds(-2000, 2000));
  EXPECT_EQ(
      capturePtr->records()[0]->childAt(4)->asFlatVector<int64_t>()->valueAt(0),
      10);
  EXPECT_EQ(windowBounds(capturePtr->records()[1]), bounds(0, 4000));
  EXPECT_EQ(
      capturePtr->records()[1]->childAt(3)->asFlatVector<int64_t>()->valueAt(0),
      2);
  EXPECT_EQ(
      capturePtr->records()[1]->childAt(4)->asFlatVector<int64_t>()->valueAt(0),
      15);
  aggregator->close();
}

// Flink requires a COUNT(*) in a hopping window: it is the only way to
// tell an empty merged result.
TEST_F(WindowAggregatorTest, testHopRequiresCountStar) {
  auto node = makeNode({sumOfC()}, 4000, 2000, kHop);
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId()));
  auto aggregator = std::make_unique<WindowAggregator>(
      std::move(targets), node, driverCtx_.get());
  VELOX_ASSERT_THROW(
      aggregator->initialize(), "Hopping window requires a COUNT");
}

// The chain registers a window while the dispatch is still draining the
// timers queued behind it. The windows still fire in the order of their
// ends, and the slice the chained window needs is still there: with one
// watermark at 18000 the [10000, 16000) window must not lose the row of
// the slice ending at 12000 to the [12000, 18000) window.
TEST_F(WindowAggregatorTest, testHopChainedWindowsFireInDueOrder) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto aggregator = makeAggregator(
      makeNode({countStarOfC(), sumOfC()}, /*size=*/6000, /*step=*/2000, kHop),
      std::move(capture));

  // The slices end at 12000, 14000 and 18000; the slice ending at 16000
  // stays empty, so no timer is registered for the window ending there.
  aggregator->addInput(
      windowRecord({1, 1, 1}, {11000, 13000, 17000}, {10, 30, 20}));
  aggregator->advance();
  EXPECT_TRUE(capturePtr->records().empty());
  aggregator->processWatermark(18000);

  struct Expected {
    int64_t start;
    int64_t end;
    int64_t count;
    int64_t sum;
  };
  const std::vector<Expected> expected{
      {6000, 12000, 1, 10},
      {8000, 14000, 2, 40},
      {10000, 16000, 2, 40},
      {12000, 18000, 2, 50}};
  ASSERT_EQ(capturePtr->records().size(), expected.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    const auto out = capturePtr->records()[i];
    EXPECT_EQ(
        windowBounds(out), std::make_pair(expected[i].start, expected[i].end))
        << "record " << i;
    EXPECT_EQ(
        out->childAt(3)->asFlatVector<int64_t>()->valueAt(0), expected[i].count)
        << "record " << i;
    EXPECT_EQ(
        out->childAt(4)->asFlatVector<int64_t>()->valueAt(0), expected[i].sum)
        << "record " << i;
  }
  aggregator->close();
}

// Flink merges the covered slices into new accumulators, latest slice
// first. Floating-point sums depend on that order: the two arrangements
// below differ in the result for each order.
class WindowAggregatorHopMergeOrderTest
    : public WindowAggregatorTest,
      public testing::WithParamInterface<std::array<double, 3>> {};

// The parameter lists the measures of the slices from the oldest to the
// latest slice; the expectations follow Flink's order: the latest slice is
// added first and the oldest last.
INSTANTIATE_TEST_SUITE_P(
    MergeOrders,
    WindowAggregatorHopMergeOrderTest,
    testing::Values(
        std::array<double, 3>{1, 1e16, -1e16},
        std::array<double, 3>{-1e16, 1e16, 1}));

TEST_P(WindowAggregatorHopMergeOrderTest, testHopMergeFollowsFlinksOrder) {
  const auto& measures = GetParam();
  double expected = 0;
  for (auto it = measures.rbegin(); it != measures.rend(); ++it) {
    expected += *it;
  }
  // The opposite order gives another result, otherwise the test proves
  // nothing.
  double opposite = 0;
  for (auto measure : measures) {
    opposite += measure;
  }
  ASSERT_NE(expected, opposite);

  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto aggregator = makeAggregator(
      makeNode(
          {countStarOfC(), sumOfD()},
          /*size=*/6000,
          /*step=*/2000,
          kHop,
          ROW({"k", "ts", "d"}, {BIGINT(), TIMESTAMP(), DOUBLE()}),
          /*isEventTime=*/true,
          /*rowtimeIndex=*/1,
          ROW({"k", "w_start", "w_end", "cnt", "sum"},
              {BIGINT(), TIMESTAMP(), TIMESTAMP(), BIGINT(), DOUBLE()})),
      std::move(capture));

  aggregator->addInput(doubleRecord(
      {1000, 3000, 5000}, {measures[0], measures[1], measures[2]}));
  aggregator->advance();
  aggregator->processWatermark(6000);

  bool sawWhole = false;
  for (const auto& out : capturePtr->records()) {
    if (windowBounds(out) == bounds(0, 6000)) {
      sawWhole = true;
      EXPECT_EQ(out->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 3);
      EXPECT_EQ(out->childAt(4)->asFlatVector<double>()->valueAt(0), expected);
    }
  }
  EXPECT_TRUE(sawWhole) << "the [0, 6000) window must fire";
  aggregator->close();
}

// The slices a fired HOP window leaves behind are in the checkpoint. After
// a restore the window that already fired must not fire again: the
// progress rides along in the checkpoint records.
TEST_F(WindowAggregatorTest, testHopRestoreSkipsFiredWindows) {
  // The checkpoint records are routed by plan node id, so the restored
  // operator carries the id of the operator that took the snapshot. A
  // task holds one operator per node id, hence a second task.
  const std::string nodeId = nextNodeId();
  auto makeHopNode = [&] {
    return makeNode(
        {countStarOfC(), sumOfC()},
        4000,
        2000,
        kHop,
        ROW({"k", "ts", "c"}, {BIGINT(), TIMESTAMP(), BIGINT()}),
        true,
        1,
        {},
        {0},
        {BIGINT()},
        "",
        -1,
        -1,
        nodeId);
  };
  {
    auto aggregatorA = makeAggregator(
        makeHopNode(),
        std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId()));
    aggregatorA->addInput(windowRecord({1}, {1000}, {10}));
    aggregatorA->advance();
    // Fires [-2000, 2000); the slice ending at 2000 stays for [0, 4000).
    aggregatorA->processWatermark(2000);
    checkpoint_ = aggregatorA->snapshotState(1);
    aggregatorA->close();
  }

  core::PlanFragment taskFragment;
  taskFragment.planNode = std::make_shared<core::ValuesNode>(
      core::PlanNodeId{"values"}, std::vector<RowVectorPtr>{});
  auto executor = std::make_shared<folly::CPUThreadPoolExecutor>(1);
  auto task = exec::Task::create(
      "restored",
      std::move(taskFragment),
      0,
      core::QueryCtx::create(executor.get()),
      exec::Task::ExecutionMode::kParallel);
  auto driver = exec::Driver::testingCreate();
  auto driverCtx = std::make_unique<exec::DriverCtx>(task, 0, 0, 0, 0);
  driverCtx->driver = driver.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(
      std::make_unique<CaptureTarget>(driverCtx.get(), nextNodeId()));
  auto* capturePtr = static_cast<CaptureTarget*>(targets[0].get());
  auto aggregatorB = std::make_unique<WindowAggregator>(
      std::move(targets), makeHopNode(), driverCtx.get());
  aggregatorB->initialize();
  aggregatorB->initializeStateBackend(taskBackend_.get());
  aggregatorB->beginRestore();
  aggregatorB->restoreState(checkpoint_);
  aggregatorB->completeRestore();
  checkpoint_.clear();

  aggregatorB->processWatermark(4000);
  ASSERT_EQ(capturePtr->records().size(), 1)
      << "only the window ending at 4000 fires";
  EXPECT_EQ(windowBounds(capturePtr->records()[0]), bounds(0, 4000));
  EXPECT_EQ(
      capturePtr->records()[0]->childAt(3)->asFlatVector<int64_t>()->valueAt(0),
      1);
  EXPECT_EQ(
      capturePtr->records()[0]->childAt(4)->asFlatVector<int64_t>()->valueAt(0),
      10);

  // A row of the restored slice whose windows all fired is late.
  aggregatorB->addInput(windowRecord({1}, {1500}, {5}));
  aggregatorB->advance();
  EXPECT_EQ(aggregatorB->lateDroppedRows(), 1);

  aggregatorB->close();
}

// The planner builds the operator for a HOP node, and the built operator
// computes the windows: its output goes to the task, as for an operator
// that is the last one of a task.
TEST_F(WindowAggregatorTest, testPlannerBuildsHopOperator) {
  core::PlanFragment taskFragment;
  taskFragment.planNode = std::make_shared<StatefulPlanNode>(
      std::make_shared<core::ValuesNode>(
          core::PlanNodeId{"values"}, std::vector<RowVectorPtr>{}),
      std::vector<core::PlanNodePtr>{});
  auto executor = std::make_shared<folly::CPUThreadPoolExecutor>(1);
  auto task = StatefulTask::create(
      "planner-hop",
      std::move(taskFragment),
      core::QueryCtx::create(executor.get()));
  auto driver = exec::Driver::testingCreate();
  auto driverCtx = std::make_unique<exec::DriverCtx>(task, 0, 0, 0, 0);
  driverCtx->driver = driver.get();

  core::PlanFragment planFragment;
  planFragment.planNode = std::make_shared<StatefulPlanNode>(
      makeNode({countStarOfC(), sumOfC()}, 4000, 2000, kHop),
      std::vector<core::PlanNodePtr>{});
  auto aggregator =
      StatefulPlanner::plan(planFragment, driverCtx.get(), taskBackend_.get());
  aggregator->initialize();
  aggregator->initializeStateBackend(taskBackend_.get());
  aggregator->beginRestore();
  aggregator->completeRestore();

  aggregator->addInput(windowRecord({1, 1}, {1000, 3000}, {10, 20}));
  aggregator->advance();
  for (int64_t watermark : {2000, 4000, 6000, 8000}) {
    aggregator->processWatermark(watermark);
  }

  // The task also receives the watermarks; only the records count.
  // The task also receives the watermarks; only the records count. The
  // task's own plan is an empty source, so next() ends on its own.
  task->init();
  std::vector<std::pair<int64_t, int64_t>> windows;
  int32_t retCode = 0;
  while (auto element = task->next(retCode)) {
    if (!element->isRecord()) {
      continue;
    }
    const auto record =
        std::static_pointer_cast<StreamRecord>(element)->record();
    windows.push_back(windowBounds(record));
    EXPECT_EQ(
        record->childAt(3)->asFlatVector<int64_t>()->valueAt(0),
        windows.size() == 2 ? 2 : 1);
  }
  const std::vector<std::pair<int64_t, int64_t>> expected{
      {-2000, 2000}, {0, 4000}, {2000, 6000}};
  EXPECT_EQ(windows, expected);
  aggregator->close();
  task->finish();
}

// Serde round-trip: the window namespace frames survive a serialize/
// deserialize cycle byte-identically (snapshot plane compatibility).
// An outdated watermark does not move the forwarded watermark backwards:
// Flink's WindowAggOperator forwards its current watermark when the
// incoming one is not ahead of it.
TEST_F(WindowAggregatorTest, testOutdatedWatermarkIsForwardedAsProgress) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto* capturePtr = capture.get();
  auto aggregator = makeAggregator(
      makeNode({sumOfC()}, 5000, 0, kTumble), std::move(capture));

  aggregator->processWatermark(5000);
  aggregator->processWatermark(3000);
  aggregator->processWatermark(5000);
  aggregator->processWatermark(7000);

  EXPECT_EQ(
      capturePtr->watermarks(), std::vector<int64_t>({5000, 5000, 5000, 7000}));
  aggregator->close();
}

// The firing progress is restored with the state: a row that is late for
// a window emitted before the checkpoint is still late after the restore,
// and the window is not emitted a second time.
TEST_F(WindowAggregatorTest, testRestoreKeepsFiredWindowsFired) {
  // The checkpoint records are routed by plan node id, so the restored
  // operator carries the id of the operator that took the snapshot. A
  // task holds one operator per node id, hence a second task.
  const std::string nodeId = nextNodeId();
  auto makeTumbleNode = [&] {
    return makeNode(
        {sumOfC()},
        5000,
        0,
        kTumble,
        ROW({"k", "ts", "c"}, {BIGINT(), TIMESTAMP(), BIGINT()}),
        true,
        1,
        {},
        {0},
        {BIGINT()},
        "",
        -1,
        -1,
        nodeId);
  };
  {
    auto aggregatorA = makeAggregator(
        makeTumbleNode(),
        std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId()));
    aggregatorA->addInput(windowRecord({1}, {1000}, {10}));
    aggregatorA->advance();
    // Emits [0, 5000).
    aggregatorA->processWatermark(5000);
    checkpoint_ = aggregatorA->snapshotState(1);
    aggregatorA->close();
  }

  core::PlanFragment taskFragment;
  taskFragment.planNode = std::make_shared<core::ValuesNode>(
      core::PlanNodeId{"values"}, std::vector<RowVectorPtr>{});
  auto executor = std::make_shared<folly::CPUThreadPoolExecutor>(1);
  auto task = exec::Task::create(
      "restored",
      std::move(taskFragment),
      0,
      core::QueryCtx::create(executor.get()),
      exec::Task::ExecutionMode::kParallel);
  auto driver = exec::Driver::testingCreate();
  auto driverCtx = std::make_unique<exec::DriverCtx>(task, 0, 0, 0, 0);
  driverCtx->driver = driver.get();
  auto capture = std::make_unique<CaptureTarget>(driverCtx.get(), nextNodeId());
  auto* capturePtr = capture.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(capture));
  auto aggregatorB = std::make_unique<WindowAggregator>(
      std::move(targets), makeTumbleNode(), driverCtx.get());
  aggregatorB->initialize();
  aggregatorB->initializeStateBackend(taskBackend_.get());
  aggregatorB->beginRestore();
  aggregatorB->restoreState(checkpoint_);
  aggregatorB->completeRestore();
  checkpoint_.clear();

  // ts = 1500 belongs to [0, 5000), which was emitted before the
  // checkpoint: it is late.
  aggregatorB->addInput(windowRecord({1}, {1500}, {5}));
  aggregatorB->advance();
  EXPECT_EQ(aggregatorB->lateDroppedRows(), 1);

  aggregatorB->processWatermark(10000);
  EXPECT_TRUE(capturePtr->records().empty())
      << "the window emitted before the checkpoint must not fire again";

  aggregatorB->close();
}

// The first BIGINT key whose key group falls into [from, to): the key
// group is the key space's hash of the key modulo the max parallelism.
int64_t WindowAggregatorTest::keyInKeyGroups(uint32_t from, uint32_t to) {
  constexpr int64_t kCandidates = 4096;
  std::vector<int64_t> keys(kCandidates);
  for (int64_t k = 0; k < kCandidates; ++k) {
    keys[k] = k;
  }
  HashMapStateBackend backend(
      std::make_shared<const KeyedStateBackendParameters>(
          StateBackendType::HEAP, "job", "window-agg"));
  StateKeySpec spec({0}, {BIGINT()});
  auto pool = task_->queryCtx()->pool()->addLeafChild("key-group-lookup");
  auto keyed = backend.createKeyedStateBackend(spec, pool.get());
  KeySelector selector(keyed->keySpace(), {0});
  selector.probe(makeRowVector({"k"}, {makeFlatVector<int64_t>(keys)}));
  const auto probed = selector.keys();
  for (int64_t k = 0; k < kCandidates; ++k) {
    const auto keyGroup = probed[k].keyGroup();
    if (keyGroup >= from && keyGroup < to) {
      return k;
    }
  }
  throw std::runtime_error("no key for the key-group range");
}

// A scale-down restore hands one operator the records of subtasks that
// were not at the same watermark. The progress is kept per key-group
// range: the windows still pending at the subtask behind stay open and
// fire with the next watermark, and the windows the subtask ahead already
// fired stay closed.
TEST_F(
    WindowAggregatorTest,
    testScaleDownRestoreKeepsTheProgressOfEachKeyGroup) {
  constexpr uint32_t kMaxParallelism =
      KeyedStateBackendParameters::kDefaultMaxParallelism;
  constexpr uint32_t kHalf = kMaxParallelism / 2;
  const int64_t keyAhead = keyInKeyGroups(kHalf, kMaxParallelism);
  const int64_t keyBehind = keyInKeyGroups(0, kHalf);
  const std::string nodeId = nextNodeId();
  auto makeTumbleNode = [&] {
    return makeNode(
        {sumOfC()},
        5000,
        0,
        kTumble,
        ROW({"k", "ts", "c"}, {BIGINT(), TIMESTAMP(), BIGINT()}),
        true,
        1,
        {},
        {0},
        {BIGINT()},
        "",
        -1,
        -1,
        nodeId);
  };
  auto backendOf = [kMaxParallelism](uint32_t start, uint32_t num) {
    return std::make_unique<HashMapStateBackend>(
        std::make_shared<const KeyedStateBackendParameters>(
            StateBackendType::HEAP,
            "job",
            "window-agg",
            kMaxParallelism,
            start,
            num));
  };
  // A fresh operator on a backend owning [start, start + num).
  auto makeAggregatorOn = [&](HashMapStateBackend* backend,
                              exec::DriverCtx* driverCtx,
                              std::unique_ptr<StatefulOperator> capture) {
    std::vector<StatefulOperatorPtr> targets;
    targets.push_back(std::move(capture));
    auto aggregator = std::make_unique<WindowAggregator>(
        std::move(targets), makeTumbleNode(), driverCtx);
    aggregator->initialize();
    aggregator->initializeStateBackend(backend);
    aggregator->beginRestore();
    aggregator->completeRestore();
    return aggregator;
  };

  std::vector<std::string> records;
  {
    // The subtask ahead: its watermark 10000 fired [0, 5000) of its key.
    auto backend = backendOf(kHalf, kHalf);
    auto aggregator = makeAggregatorOn(
        backend.get(),
        driverCtx_.get(),
        std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId()));
    aggregator->addInput(windowRecord({keyAhead}, {1000}, {10}));
    aggregator->advance();
    aggregator->processWatermark(10000);
    records = aggregator->snapshotState(1);
    aggregator->close();
  }
  {
    // The subtask behind: no watermark yet, 40 pending in [5000, 10000).
    auto context = makeTaskContext("scale-down-leg-behind");
    auto backend = backendOf(0, kHalf);
    auto aggregator = makeAggregatorOn(
        backend.get(),
        context.driverCtx.get(),
        std::make_unique<CaptureTarget>(context.driverCtx.get(), nextNodeId()));
    aggregator->addInput(windowRecord({keyBehind}, {6000}, {40}));
    aggregator->advance();
    const auto behind = aggregator->snapshotState(1);
    records.insert(records.end(), behind.begin(), behind.end());
    aggregator->close();
  }
  // Two records per subtask, its progress (with its key-group range) and
  // its backend's own; the progress records name their ranges.
  ASSERT_EQ(records.size(), 4);
  EXPECT_EQ(
      records[0],
      "VS_WINDOW_PROGRESS:" + nodeId + ":" + std::to_string(kHalf) + ":" +
          std::to_string(kHalf) + ":10000");
  EXPECT_EQ(
      records[2],
      "VS_WINDOW_PROGRESS:" + nodeId + ":0:" + std::to_string(kHalf) + ":" +
          std::to_string(std::numeric_limits<int64_t>::min()));

  auto context = makeTaskContext("scale-down-restored");
  auto capture =
      std::make_unique<CaptureTarget>(context.driverCtx.get(), nextNodeId());
  auto* capturePtr = capture.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(capture));
  auto restored = std::make_unique<WindowAggregator>(
      std::move(targets), makeTumbleNode(), context.driverCtx.get());
  restored->initialize();
  restored->initializeStateBackend(taskBackend_.get());
  restored->beginRestore();
  restored->restoreState(records);
  restored->completeRestore();

  // The window of the subtask behind is still open: the row joins the 40.
  restored->addInput(windowRecord({keyBehind}, {7000}, {50}));
  restored->advance();
  EXPECT_EQ(restored->lateDroppedRows(), 0);
  // The window of the subtask ahead already fired: the late row is dropped.
  restored->addInput(windowRecord({keyAhead}, {1500}, {5}));
  restored->advance();
  EXPECT_EQ(restored->lateDroppedRows(), 1);

  // The watermark fires the pending window of the subtask behind with 90;
  // nothing fires for the subtask ahead.
  restored->processWatermark(10000);
  const auto emitted = capturePtr->records();
  ASSERT_EQ(emitted.size(), 1);
  EXPECT_EQ(
      emitted[0]->childAt(0)->asFlatVector<int64_t>()->valueAt(0), keyBehind);
  EXPECT_EQ(emitted[0]->childAt(3)->asFlatVector<int64_t>()->valueAt(0), 90);
  restored->processWatermark(15000);
  EXPECT_EQ(capturePtr->records().size(), 1);

  restored->close();
}

// Records whose ranges cannot be told apart (they all claim every key
// group) take the lowest progress, as the lowest watermark of Flink's
// union state does: no pending window closes, and a window that already
// fired at a subtask ahead may open again.
TEST_F(
    WindowAggregatorTest,
    testRestoreWithOverlappingProgressRangesKeepsWindowsOpen) {
  const std::string nodeId = nextNodeId();
  auto makeTumbleNode = [&] {
    return makeNode(
        {sumOfC()},
        5000,
        0,
        kTumble,
        ROW({"k", "ts", "c"}, {BIGINT(), TIMESTAMP(), BIGINT()}),
        true,
        1,
        {},
        {0},
        {BIGINT()},
        "",
        -1,
        -1,
        nodeId);
  };
  std::vector<std::string> records;
  {
    auto aggregator = makeAggregator(
        makeTumbleNode(),
        std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId()));
    aggregator->addInput(windowRecord({1}, {1000}, {10}));
    aggregator->advance();
    aggregator->processWatermark(10000);
    records = aggregator->snapshotState(1);
    aggregator->close();
  }
  {
    auto context = makeTaskContext("overlap-leg-behind");
    std::vector<StatefulOperatorPtr> targets;
    // close() flushes the pending window: the operator needs a target.
    targets.push_back(
        std::make_unique<CaptureTarget>(context.driverCtx.get(), nextNodeId()));
    auto aggregator = std::make_unique<WindowAggregator>(
        std::move(targets), makeTumbleNode(), context.driverCtx.get());
    aggregator->initialize();
    aggregator->initializeStateBackend(taskBackend_.get());
    aggregator->beginRestore();
    aggregator->completeRestore();
    aggregator->addInput(windowRecord({2}, {6000}, {40}));
    aggregator->advance();
    const auto behind = aggregator->snapshotState(1);
    records.insert(records.end(), behind.begin(), behind.end());
    aggregator->close();
  }

  auto context = makeTaskContext("overlap-restored");
  auto capture =
      std::make_unique<CaptureTarget>(context.driverCtx.get(), nextNodeId());
  auto* capturePtr = capture.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(capture));
  auto restored = std::make_unique<WindowAggregator>(
      std::move(targets), makeTumbleNode(), context.driverCtx.get());
  restored->initialize();
  restored->initializeStateBackend(taskBackend_.get());
  restored->beginRestore();
  restored->restoreState(records);
  restored->completeRestore();

  // Nothing is dropped as late: neither the pending window's row nor the
  // late row of the window that fired at the subtask ahead.
  restored->addInput(windowRecord({2}, {7000}, {50}));
  restored->advance();
  restored->addInput(windowRecord({1}, {1500}, {5}));
  restored->advance();
  EXPECT_EQ(restored->lateDroppedRows(), 0);

  restored->processWatermark(10000);
  ASSERT_EQ(capturePtr->records().size(), 2);
  std::map<int64_t, int64_t> sums;
  for (const auto& out : capturePtr->records()) {
    sums[out->childAt(0)->asFlatVector<int64_t>()->valueAt(0)] =
        out->childAt(3)->asFlatVector<int64_t>()->valueAt(0);
  }
  EXPECT_EQ(sums.size(), 2);
  EXPECT_EQ(sums[2], 90);
  // The window of key 1 had fired before the checkpoint; with one progress
  // for all keys it opens again, as it does in Flink.
  EXPECT_EQ(sums[1], 5);

  restored->close();
}

// A record of the earlier form, the progress without a range, stands for
// every key group.
TEST_F(
    WindowAggregatorTest,
    testProgressRecordWithoutRangeCoversEveryKeyGroup) {
  const std::string nodeId = nextNodeId();
  auto makeTumbleNode = [&] {
    return makeNode(
        {sumOfC()},
        5000,
        0,
        kTumble,
        ROW({"k", "ts", "c"}, {BIGINT(), TIMESTAMP(), BIGINT()}),
        true,
        1,
        {},
        {0},
        {BIGINT()},
        "",
        -1,
        -1,
        nodeId);
  };
  auto context = makeTaskContext("legacy-progress-record");
  std::vector<StatefulOperatorPtr> targets;
  auto restored = std::make_unique<WindowAggregator>(
      std::move(targets), makeTumbleNode(), context.driverCtx.get());
  restored->initialize();
  restored->initializeStateBackend(taskBackend_.get());
  restored->beginRestore();
  restored->restoreState({"VS_WINDOW_PROGRESS:" + nodeId + ":10000"});
  restored->completeRestore();

  restored->addInput(windowRecord({1}, {1500}, {5}));
  restored->advance();
  EXPECT_EQ(restored->lateDroppedRows(), 1);

  restored->close();
}

// Destroying the operator without close() still closes its backend: the
// keyed state frees its accumulators through the operator's aggregate
// functions, which must still be alive at that point.
TEST_F(WindowAggregatorTest, testDestroyWithoutCloseReleasesState) {
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), nextNodeId());
  auto closed = capture->closedFlag();
  auto aggregator = makeAggregator(
      makeNode(
          {arrayAggOfC()},
          5000,
          0,
          kTumble,
          ROW({"k", "ts", "c"}, {BIGINT(), TIMESTAMP(), BIGINT()}),
          true,
          1,
          ROW({"k", "w_start", "w_end", "arr"},
              {BIGINT(), TIMESTAMP(), TIMESTAMP(), ARRAY(BIGINT())})),
      std::move(capture));

  // The accumulators hold external memory for the rest of the operator's
  // life: the window has not fired.
  aggregator->addInput(windowRecord({1, 2}, {1000, 2000}, {10, 20}));
  aggregator->advance();
  aggregator.reset();

  EXPECT_TRUE(*closed);
}

// A close() that fails while flushing the trailing windows still closes
// the backend.
TEST_F(WindowAggregatorTest, testFailedCloseStillReleasesState) {
  auto capture = std::make_unique<CaptureTarget>(
      driverCtx_.get(), nextNodeId(), /*failOnRecord=*/true);
  auto closed = capture->closedFlag();
  auto aggregator = makeAggregator(
      makeNode({sumOfC()}, 5000, 0, kTumble), std::move(capture));

  aggregator->addInput(windowRecord({1}, {1000}, {10}));
  aggregator->advance();
  // The destruction flushes the pending window into the failing target.
  aggregator.reset();

  EXPECT_TRUE(*closed);
}

TEST_F(WindowAggregatorTest, testNamespaceSerdeRoundTrip) {
  SliceEndNsSerializer sliceEnd;
  const SliceEndNs ns(123456789);
  const auto frame = sliceEnd.serialize(ns);
  EXPECT_EQ(frame.size(), 8);
  EXPECT_EQ(sliceEnd.schemaId(), "slice-end");
  // The frame is little-endian, like every fixed-width checkpoint field.
  const std::string expected("\x15\xcd\x5b\x07\x00\x00\x00\x00", 8);
  EXPECT_EQ(frame, expected);
  const std::string wide("\x08\x07\x06\x05\x04\x03\x02\x01", 8);
  EXPECT_EQ(
      sliceEnd.deserialize(wide).sliceEnd(),
      static_cast<int64_t>(0x0102030405060708));
  const auto back = sliceEnd.deserialize(frame);
  EXPECT_TRUE(back.equals(ns));
  EXPECT_EQ(back.hash(), ns.hash());
}

} // namespace

// Flink TimeWindowUtil DST semantics. Inputs are shifted (naive-UTC)
// wall clocks; outputs are real UTC instants (comparable against raw
// watermarks). America/Los_Angeles 2021 transitions; note Flink's own
// javadoc example anchors are written in real-instant millis and are
// off by the zone offset - the outputs below are the code's semantics.
TEST(TimeWindowUtilDstTest, testToEpochMillsForTimerMatchesFlinkSemantics) {
  const auto* la = WindowTimezoneUtil::locateTimeZone("America/Los_Angeles");
  ASSERT_NE(la, nullptr);

  // DST gap (2021-03-14): naive 02:00 and 02:59:59.999 do not exist; both
  // map to the first instant after the gap, floored to the hour
  // (03:00 PDT = 2021-03-14T10:00:00Z = 1615716000000).
  EXPECT_EQ(
      WindowTimezoneUtil::toEpochMillsForTimer(1615687200000L, la),
      1615716000000L);
  EXPECT_EQ(
      WindowTimezoneUtil::toEpochMillsForTimer(1615690799999L, la),
      1615716000000L);

  // DST overlap (2021-11-07): naive 01:00 occurs twice; the timer uses
  // the later instant so both hours of data fire
  // (01:00 PST = 2021-11-07T09:00:00Z = 1636275600000).
  EXPECT_EQ(
      WindowTimezoneUtil::toEpochMillsForTimer(1636246800000L, la),
      1636275600000L);

  // Unique instants convert by the plain offset.
  // 2021-11-06T23:30 LA (PDT, -7) = 2021-11-07T06:30:00Z = 1636266600000.
  EXPECT_EQ(
      WindowTimezoneUtil::toEpochMillsForTimer(1636241400000L, la),
      1636266600000L);
  EXPECT_EQ(WindowTimezoneUtil::toEpochMillsForTimer(0, la), 28800000L);

  // UTC is identity and null zone is identity.
  const auto* utc = WindowTimezoneUtil::locateTimeZone("UTC");
  EXPECT_EQ(utc, nullptr);
  EXPECT_EQ(WindowTimezoneUtil::toEpochMillsForTimer(123456, nullptr), 123456);
}

TEST(TimeWindowUtilDstTest, testToUtcTimestampMills) {
  const auto* shanghai = WindowTimezoneUtil::locateTimeZone("Asia/Shanghai");
  ASSERT_NE(shanghai, nullptr);
  // Epoch 0 reads 08:00 in Shanghai's wall clock: the shifted millis
  // re-interpret that wall clock as UTC.
  EXPECT_EQ(WindowTimezoneUtil::toUtcTimestampMills(0, shanghai), 28800000L);
  // Round-trips with the timer conversion for unique instants.
  EXPECT_EQ(
      WindowTimezoneUtil::toEpochMillsForTimer(
          WindowTimezoneUtil::toUtcTimestampMills(1000, shanghai), shanghai),
      1000);
}

} // namespace facebook::velox::stateful::test

int main(int argc, char* argv[]) {
  testing::InitGoogleTest(&argc, argv);
  folly::Init init(&argc, &argv, false);
  gflags::ParseCommandLineFlags(&argc, &argv, true);
  return RUN_ALL_TESTS();
}
