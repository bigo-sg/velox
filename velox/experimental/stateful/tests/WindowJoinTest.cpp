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
#pragma once

#include <deque>
#include <limits>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/core/PlanFragment.h"
#include "velox/core/PlanNode.h"
#include "velox/exec/Driver.h"
#include "velox/exec/NestedLoopJoinProbe.h"
#include "velox/exec/Task.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/experimental/stateful/RowKind.h"
#include "velox/experimental/stateful/StatefulOperator.h"
#include "velox/experimental/stateful/StatefulPlanNode.h"
#include "velox/experimental/stateful/StatefulTask.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/experimental/stateful/WindowJoin.h"
#include "velox/experimental/stateful/state/StateBackend.h"
#include "velox/experimental/stateful/state/heap/HashMapStateBackend.h"
#include "velox/experimental/stateful/state/heap/HeapStateKeySpace.h"
#include "velox/type/StringView.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::stateful::test {

using namespace facebook::velox::test;

namespace {

constexpr int64_t kWindowSize = 10000;

// A queueable scan stub with its own plan node id: tests push RowVectors
// into it and the join's advance() pulls them, so the tests exercise the
// production input path (advance + getOutput) instead of the push path.
class ScanStub : public exec::Operator {
 public:
  ScanStub(
      exec::DriverCtx* driverCtx,
      const RowTypePtr& inputType,
      std::string planNodeId)
      : Operator(driverCtx, inputType, 0, std::move(planNodeId), "ScanStub") {}

  bool needsInput() const override {
    return true;
  }

  void addInput(RowVectorPtr input) override {
    queue_.push_back(std::move(input));
  }

  RowVectorPtr getOutput() override {
    if (queue_.empty()) {
      return nullptr;
    }
    auto out = std::move(queue_.front());
    queue_.pop_front();
    return out;
  }

  exec::BlockingReason isBlocked(ContinueFuture*) override {
    return exec::BlockingReason::kNotBlocked;
  }

  bool isFinished() override {
    return queue_.empty();
  }

 private:
  std::deque<RowVectorPtr> queue_;
};

// Downstream collector: records every pushed record and watermark, so
// tests can assert that fired records reach downstream ahead of the
// watermark.
class CaptureTarget : public StatefulOperator {
 public:
  CaptureTarget(
      exec::DriverCtx* driverCtx,
      const RowTypePtr& rowType,
      std::string spyNodeId)
      : StatefulOperator(
            std::make_unique<ScanStub>(
                driverCtx,
                rowType,
                std::move(spyNodeId)),
            {}) {}

  void addInput(StreamElementPtr input) override {
    records_.push_back(std::move(input));
    events_.push_back("record");
  }

  void advance() override {}

  void processWatermark(int64_t timestamp) override {
    events_.push_back("watermark:" + std::to_string(timestamp));
  }

  void processWatermarkStatus(bool idle) override {
    events_.push_back(idle ? "status:idle" : "status:active");
  }

  const std::vector<StreamElementPtr>& records() const {
    return records_;
  }

  const std::vector<std::string>& events() const {
    return events_;
  }

 private:
  std::vector<StreamElementPtr> records_;
  std::vector<std::string> events_;
};

class WindowJoinTest : public exec::test::OperatorTestBase {
 protected:
  void SetUp() override {
    OperatorTestBase::SetUp();
    core::PlanFragment planFragment;
    planFragment.planNode = std::make_shared<core::ValuesNode>(
        core::PlanNodeId{"values"},
        std::vector<RowVectorPtr>{
            makeRowVector({"x"}, {makeFlatVector<int64_t>({1})})});
    executor_ = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    task_ = exec::Task::create(
        "WindowJoinTest_task",
        std::move(planFragment),
        0,
        core::QueryCtx::create(executor_.get()),
        exec::Task::ExecutionMode::kParallel);
    driver_ = exec::Driver::testingCreate();
    driverCtx_ = std::make_unique<exec::DriverCtx>(task_, 0, 0, 0, 0);
    driverCtx_->driver = driver_.get();
    // A second driver context, so two operators of one plan node id can
    // coexist in the task: the operator pools are named per driver.
    driver1_ = exec::Driver::testingCreate();
    driverCtx1_ = std::make_unique<exec::DriverCtx>(task_, 1, 0, 0, 0);
    driverCtx1_->driver = driver1_.get();

    taskBackend_ = std::make_unique<HashMapStateBackend>(
        std::make_shared<const KeyedStateBackendParameters>(
            StateBackendType::HEAP, "job", "window-join"));
  }

  void TearDown() override {
    driverCtx1_.reset();
    driver1_.reset();
    driverCtx_.reset();
    driver_.reset();
    task_.reset();
    executor_.reset();
    OperatorTestBase::TearDown();
  }

  RowTypePtr leftType() const {
    return ROW(
        {"l_k", "l_ws", "l_we", "l_v"},
        {BIGINT(), BIGINT(), BIGINT(), VARCHAR()});
  }

  RowTypePtr rightType() const {
    return ROW(
        {"r_k", "r_ws", "r_we", "r_v"},
        {BIGINT(), BIGINT(), BIGINT(), VARCHAR()});
  }

  // The join emits the concatenated inputs (both sides in full); the
  // projection above the join selects columns, as in Flink.
  RowTypePtr joinedType() const {
    return ROW(
        {"l_k", "l_ws", "l_we", "l_v", "r_k", "r_ws", "r_we", "r_v"},
        {BIGINT(),
         BIGINT(),
         BIGINT(),
         VARCHAR(),
         BIGINT(),
         BIGINT(),
         BIGINT(),
         VARCHAR()});
  }

  // The composite key: (join key, window end) on both sides, channels 0 and 2.
  // 'leftKeyChannels' and 'rightKeyChannels' are the composite key of each
  // side: by default (join key, window end) on both.
  std::shared_ptr<const StreamWindowJoinNode> makeNode(
      core::JoinType joinType,
      core::TypedExprPtr joinCondition,
      const RowTypePtr& outputType,
      std::vector<column_index_t> leftKeyChannels = {0, 2},
      std::vector<column_index_t> rightKeyChannels = {0, 2}) {
    auto leftInput = leftType();
    auto rightInput = rightType();
    // The probe always carries kInner (NestedLoopJoinNode rejects
    // semi/anti in isSupported); the actual join type rides the node.
    auto probeNode = std::make_shared<core::NestedLoopJoinNode>(
        core::PlanNodeId{nextNodeId()},
        core::JoinType::kInner,
        joinCondition,
        std::make_shared<EmptyNode>(leftInput),
        std::make_shared<EmptyNode>(rightInput),
        outputType);
    return std::make_shared<const StreamWindowJoinNode>(
        core::PlanNodeId{nextNodeId()},
        std::vector<core::PlanNodePtr>{
            std::make_shared<EmptyNode>(leftInput),
            std::make_shared<EmptyNode>(rightInput)},
        probeNode,
        outputType,
        /*leftWindowEndIndex=*/2,
        /*rightWindowEndIndex=*/2,
        /*leftKeyChannels=*/std::move(leftKeyChannels),
        /*rightKeyChannels=*/std::move(rightKeyChannels),
        /*shiftTimeZone=*/0,
        /*joinType=*/joinType);
  }

  // The join over its own two scan stubs. 'driverCtx' is the context its
  // operators live in: an operator restored from another one's checkpoint
  // carries the same plan node id and needs the other driver.
  std::unique_ptr<WindowJoin> makeJoin(
      const std::shared_ptr<const StreamWindowJoinNode>& node,
      std::unique_ptr<StatefulOperator> capture,
      exec::DriverCtx* driverCtx = nullptr) {
    if (driverCtx == nullptr) {
      driverCtx = driverCtx_.get();
    }
    std::vector<StatefulOperatorPtr> targets;
    targets.push_back(std::move(capture));
    leftScanId_ = "left-scan-" + nextNodeId();
    rightScanId_ = "right-scan-" + nextNodeId();
    auto leftOp =
        std::make_unique<ScanStub>(driverCtx, leftType(), leftScanId_);
    auto rightOp =
        std::make_unique<ScanStub>(driverCtx, rightType(), rightScanId_);
    leftStub_ = leftOp.get();
    rightStub_ = rightOp.get();
    auto probeOp = std::make_unique<exec::NestedLoopJoinProbe>(
        2, driverCtx, node->probe());
    auto join = std::make_unique<WindowJoin>(
        std::move(leftOp),
        std::move(rightOp),
        std::move(probeOp),
        std::move(targets),
        node);
    join->initialize();
    join->initializeStateBackend(taskBackend_.get());
    return join;
  }

  // The number of keys the join's backend still holds: what a state write
  // or a state release shows as.
  static int64_t liveKeys(const std::unique_ptr<WindowJoin>& join) {
    return static_cast<HeapStateKeySpace&>(
               join->ownedKeyedStateBackend()->keySpace())
        .numLiveKeyRows();
  }

  // A StreamWindowJoinNode over two bounded Values sources, one batch per
  // advance(): the plan of the task-level test.
  std::shared_ptr<const StreamWindowJoinNode> makeTaskNode(
      const std::vector<RowVectorPtr>& leftBatches,
      const std::vector<RowVectorPtr>& rightBatches) {
    auto leftInput = leftType();
    auto rightInput = rightType();
    auto outputType = joinedType();
    auto probeNode = std::make_shared<core::NestedLoopJoinNode>(
        core::PlanNodeId{nextNodeId()},
        core::JoinType::kInner,
        nullptr,
        std::make_shared<EmptyNode>(leftInput),
        std::make_shared<EmptyNode>(rightInput),
        outputType);
    return std::make_shared<const StreamWindowJoinNode>(
        core::PlanNodeId{nextNodeId()},
        std::vector<core::PlanNodePtr>{
            std::make_shared<core::ValuesNode>(
                core::PlanNodeId{nextNodeId()}, leftBatches),
            std::make_shared<core::ValuesNode>(
                core::PlanNodeId{nextNodeId()}, rightBatches)},
        probeNode,
        outputType,
        /*leftWindowEndIndex=*/2,
        /*rightWindowEndIndex=*/2,
        /*leftKeyChannels=*/std::vector<column_index_t>{0, 2},
        /*rightKeyChannels=*/std::vector<column_index_t>{0, 2},
        /*shiftTimeZone=*/0,
        /*joinType=*/core::JoinType::kInner);
  }

  // 'value' plus the trailing $row_kind column: the shape an upstream
  // operator hands a changelog batch in.
  RowVectorPtr withRowKind(const RowVectorPtr& value, RowKind kind) {
    const auto rowType = asRowType(value->type());
    auto names = rowType->names();
    auto types = rowType->children();
    auto children = value->children();
    names.push_back(std::string(kRowKindColumnName));
    types.push_back(TINYINT());
    children.push_back(makeFlatVector<int8_t>(
        std::vector<int8_t>(value->size(), static_cast<int8_t>(kind))));
    return std::make_shared<RowVector>(
        pool(),
        ROW(std::move(names), std::move(types)),
        nullptr,
        value->size(),
        std::move(children));
  }

  // A side's rows with the window-end column in another encoding: a
  // constant column when 'constantEnd', else a dictionary over a base that
  // holds each distinct window end once.
  RowVectorPtr encodedVector(
      const RowTypePtr& type,
      const std::vector<std::optional<int64_t>>& k,
      const std::vector<int64_t>& windowEnds,
      const std::vector<std::string>& v,
      bool constantEnd) {
    const auto n = static_cast<vector_size_t>(windowEnds.size());
    std::vector<int64_t> ws(n);
    for (vector_size_t i = 0; i < n; ++i) {
      ws[i] = windowEnds[i] - kWindowSize;
    }
    VectorPtr end;
    if (constantEnd) {
      end = makeConstant(variant(windowEnds[0]), n);
    } else {
      std::vector<int64_t> base = windowEnds;
      std::sort(base.begin(), base.end());
      base.erase(std::unique(base.begin(), base.end()), base.end());
      std::vector<vector_size_t> indices(n);
      for (vector_size_t i = 0; i < n; ++i) {
        indices[i] = static_cast<vector_size_t>(
            std::find(base.begin(), base.end(), windowEnds[i]) - base.begin());
      }
      end = BaseVector::wrapInDictionary(
          nullptr, makeIndices(indices), n, makeFlatVector<int64_t>(base));
    }
    return std::make_shared<RowVector>(
        pool(),
        type,
        nullptr,
        n,
        std::vector<VectorPtr>{
            makeNullableFlatVector<int64_t>(k),
            makeFlatVector<int64_t>(ws),
            end,
            makeFlatVector<std::string>(v)});
  }

  RowVectorPtr rowVector(
      const RowTypePtr& type,
      const std::vector<std::optional<int64_t>>& k,
      const std::vector<int64_t>& windowEnd,
      const std::vector<std::string>& v) {
    std::vector<int64_t> ws;
    ws.reserve(windowEnd.size());
    for (auto we : windowEnd) {
      ws.push_back(we - kWindowSize);
    }
    return makeRowVector(
        {type->names()[0],
         type->names()[1],
         type->names()[2],
         type->names()[3]},
        {makeNullableFlatVector<int64_t>(k),
         makeFlatVector<int64_t>(ws),
         makeFlatVector<int64_t>(windowEnd),
         makeFlatVector<std::string>(v)});
  }

  RowVectorPtr leftVector(
      const std::vector<std::optional<int64_t>>& k,
      const std::vector<int64_t>& windowEnd,
      const std::vector<std::string>& v) {
    return rowVector(leftType(), k, windowEnd, v);
  }

  RowVectorPtr rightVector(
      const std::vector<std::optional<int64_t>>& k,
      const std::vector<int64_t>& windowEnd,
      const std::vector<std::string>& v) {
    return rowVector(rightType(), k, windowEnd, v);
  }

  static std::string nextNodeId() {
    static int64_t id = 0;
    return "node-" + std::to_string(id++);
  }

  std::shared_ptr<folly::CPUThreadPoolExecutor> executor_;
  std::shared_ptr<exec::Task> task_;
  std::shared_ptr<exec::Driver> driver_;
  std::shared_ptr<exec::Driver> driver1_;
  std::unique_ptr<exec::DriverCtx> driverCtx_;
  std::unique_ptr<exec::DriverCtx> driverCtx1_;
  std::unique_ptr<HashMapStateBackend> taskBackend_;
  std::string leftScanId_;
  std::string rightScanId_;
  ScanStub* leftStub_ = nullptr;
  ScanStub* rightStub_ = nullptr;
};

// The pairs of one fired record, as "left,right" in row order.
using PairsOf = std::vector<std::string>;

PairsOf pairsOf(const StreamElementPtr& element) {
  auto* out = static_cast<StreamRecord*>(element.get())->record().get();
  auto* left = out->childAt(3)->as<SimpleVector<StringView>>();
  auto* right = out->childAt(7)->as<SimpleVector<StringView>>();
  PairsOf pairs;
  for (vector_size_t i = 0; i < out->size(); ++i) {
    pairs.push_back(
        std::string(left->valueAt(i)) + "," + std::string(right->valueAt(i)));
  }
  return pairs;
}

// Two left rows and two right rows in the same (key, window) pair to an
// INNER join: the window fires with the full 2x2 cross product.
TEST_F(WindowJoinTest, SameWindowPairsAcrossSides) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));

  leftStub_->addInput(leftVector({1, 1}, {20000, 20000}, {"a", "b"}));
  join->advance();
  rightStub_->addInput(rightVector({1, 1}, {20000, 20000}, {"x", "y"}));
  join->advance();
  join->processWatermark(19999, 0);
  join->processWatermark(19999, 1);

  // One fired record carries the whole window's cross product (2x2 rows).
  ASSERT_EQ(1, spy->records().size());
  auto* out = static_cast<StreamRecord*>(spy->records()[0].get());
  ASSERT_EQ(4, out->record()->size());
  ASSERT_EQ(8, out->record()->childrenSize());
}

// Same key, different windows: the two windows fire independently and the
// rows never pair.
TEST_F(WindowJoinTest, DifferentWindowsDoNotPair) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));

  leftStub_->addInput(leftVector({5}, {20000}, {"a"}));
  join->advance();
  rightStub_->addInput(rightVector({5}, {30000}, {"x"}));
  join->advance();
  join->processWatermark(29999, 0);
  join->processWatermark(29999, 1);

  ASSERT_EQ(0, spy->records().size());
}

// A window that fires with one side empty releases its state on both sides,
// as Flink's WindowJoinOperator does: an unpaired window retains nothing.
TEST_F(WindowJoinTest, FiredWindowReleasesUnpairedState) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));
  auto liveKeys = [&] {
    return static_cast<HeapStateKeySpace&>(
               join->ownedKeyedStateBackend()->keySpace())
        .numLiveKeyRows();
  };

  leftStub_->addInput(leftVector({5}, {20000}, {"a"}));
  join->advance();
  rightStub_->addInput(rightVector({5}, {30000}, {"x"}));
  join->advance();
  ASSERT_EQ(2, liveKeys());

  // Fires the left window, (5, 20000), which has no right rows.
  join->processWatermark(19999, 0);
  join->processWatermark(19999, 1);
  join->advance();
  ASSERT_EQ(1, liveKeys());
  ASSERT_EQ(0, spy->records().size());

  // Fires the right window, (5, 30000), which has no left rows.
  join->processWatermark(29999, 0);
  join->processWatermark(29999, 1);
  join->advance();
  ASSERT_EQ(0, liveKeys());
}

// Rows whose window already fired under the combined watermark are late:
// dropped and counted per side, never stored.
TEST_F(WindowJoinTest, LateRowsAreDroppedAndCounted) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));

  join->processWatermark(25000, 0);
  join->processWatermark(25000, 1);
  leftStub_->addInput(leftVector({7, 7}, {20000, 20000}, {"a", "b"}));
  join->advance();
  rightStub_->addInput(rightVector({7}, {20000}, {"x"}));
  join->advance();

  ASSERT_EQ(0, spy->records().size());
  ASSERT_EQ(2, join->leftLateRecordsDropped());
  ASSERT_EQ(1, join->rightLateRecordsDropped());
}

// Fired records reach the capture target ahead of the watermark event.
TEST_F(WindowJoinTest, RecordsPrecedeWatermarkDownstream) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));

  leftStub_->addInput(leftVector({1}, {20000}, {"a"}));
  join->advance();
  rightStub_->addInput(rightVector({1}, {20000}, {"x"}));
  join->advance();
  join->processWatermark(19999, 0);
  join->processWatermark(19999, 1);

  ASSERT_FALSE(spy->events().empty());
  ASSERT_EQ("record", spy->events().front());
  ASSERT_EQ(2, spy->events().size());
  ASSERT_EQ("watermark:19999", spy->events()[1]);
}

// NULL keys never satisfy an INNER equality: they drop out of the cross
// product instead of emitting a null-null pair.
TEST_F(WindowJoinTest, NullKeysNeverPair) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));

  leftStub_->addInput(leftVector({std::optional<int64_t>{}}, {20000}, {"a"}));
  join->advance();
  rightStub_->addInput(rightVector({std::optional<int64_t>{}}, {20000}, {"x"}));
  join->advance();
  join->processWatermark(19999, 0);
  join->processWatermark(19999, 1);

  ASSERT_EQ(0, spy->records().size());
}

// Rows of one (key, window) accumulate across batches before the window
// fires.
TEST_F(WindowJoinTest, BatchesAccumulateIntoOneWindow) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));

  leftStub_->addInput(leftVector({1}, {20000}, {"a"}));
  join->advance();
  leftStub_->addInput(leftVector({1}, {20000}, {"b"}));
  join->advance();
  rightStub_->addInput(rightVector({1}, {20000}, {"x"}));
  join->advance();
  join->processWatermark(19999, 0);
  join->processWatermark(19999, 1);

  // Both left batches landed in the same (key, window) entry: one fired
  // record with the 2x1 cross product.
  ASSERT_EQ(1, spy->records().size());
  ASSERT_EQ((PairsOf{"a,x", "b,x"}), pairsOf(spy->records()[0]));
}

// A window with rows on one side only fires nothing and clears both
// sides' state.
TEST_F(WindowJoinTest, EmptySideFiresNothing) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));

  leftStub_->addInput(leftVector({1, 2}, {20000, 20000}, {"a", "b"}));
  join->advance();
  join->processWatermark(19999, 0);
  join->processWatermark(19999, 1);
  ASSERT_EQ(0, spy->records().size());

  // The fired window is gone: a late right row is dropped, not paired.
  rightStub_->addInput(rightVector({1}, {20000}, {"x"}));
  join->advance();
  ASSERT_EQ(1, join->rightLateRecordsDropped());
  ASSERT_EQ(0, spy->records().size());
}

// -----------------------------------------------------------------------
// Node serde.
// -----------------------------------------------------------------------

// The Java side serializes joinType; the C++ create() must round-trip it or
// every non-INNER join silently degrades to INNER in end-to-end plans.
TEST_F(WindowJoinTest, NodeSerdeRoundTripsJoinType) {
  facebook::velox::Type::registerSerDe();
  facebook::velox::core::PlanNode::registerSerDe();
  StatefulPlanNode::registerSerDe();
  // Use the serde-registered hash spec, mirroring the Java-side node.
  auto leftInput = leftType();
  auto rightInput = rightType();
  auto outputType = joinedType();
  auto probeNode = std::make_shared<core::NestedLoopJoinNode>(
      core::PlanNodeId{nextNodeId()},
      core::JoinType::kInner,
      nullptr,
      std::make_shared<EmptyNode>(leftInput),
      std::make_shared<EmptyNode>(rightInput),
      outputType);
  auto node = std::make_shared<const StreamWindowJoinNode>(
      core::PlanNodeId{nextNodeId()},
      std::vector<core::PlanNodePtr>{
          std::make_shared<EmptyNode>(leftInput),
          std::make_shared<EmptyNode>(rightInput)},
      probeNode,
      outputType,
      /*leftWindowEndIndex=*/2,
      /*rightWindowEndIndex=*/2,
      std::vector<column_index_t>{0, 2},
      std::vector<column_index_t>{0, 2},
      /*shiftTimeZone=*/0,
      /*joinType=*/core::JoinType::kLeft);
  auto obj = node->serialize();
  auto back = std::dynamic_pointer_cast<const StreamWindowJoinNode>(
      StreamWindowJoinNode::create(obj, nullptr));
  ASSERT_NE(nullptr, back);
  ASSERT_EQ(core::JoinType::kLeft, back->joinType());
  ASSERT_EQ(std::vector<column_index_t>({0, 2}), back->leftKeyChannels());
}

// A bounded source can end before the watermark reaches the last windows'
// ends; finish() must fire every pending window so no filed rows are lost.
TEST_F(WindowJoinTest, FinishFiresPendingWindows) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));

  leftStub_->addInput(leftVector({1}, {20000}, {"a"}));
  join->advance();
  rightStub_->addInput(rightVector({1}, {20000}, {"x"}));
  join->advance();
  // The watermark never advances past the window end.

  join->finish();

  ASSERT_EQ(1, spy->records().size());
  auto* out = static_cast<StreamRecord*>(spy->records()[0].get());
  ASSERT_EQ(1, out->record()->size());
}

// -----------------------------------------------------------------------
// INNER-only contract, mixed NULL keys, idle input, timer restore, retract
// input and the task-level finish drain.
// -----------------------------------------------------------------------

// Only an INNER window join is the supported shape: the operator refuses
// the other join types when its state is initialized, rather than running
// them as an unconditional INNER cross product.
TEST_F(WindowJoinTest, NonInnerJoinTypeIsRejected) {
  auto node = makeNode(core::JoinType::kLeft, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  VELOX_ASSERT_THROW(makeJoin(node, std::move(capture)), "INNER");
}

// A NULL key in the same input batch must not suppress the valid rows
// around it: a window's rows are a dictionary view into the batch, whose
// null flags belong to the whole batch. Only the NULL-key rows drop out of
// the cross product.
TEST_F(WindowJoinTest, MixedBatchNullKeyKeepsNonNullPairs) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));

  leftStub_->addInput(leftVector(
      {1, std::optional<int64_t>{}, 1},
      {20000, 20000, 20000},
      {"a", "n", "b"}));
  join->advance();
  rightStub_->addInput(
      rightVector({1, std::optional<int64_t>{}}, {20000, 20000}, {"x", "m"}));
  join->advance();
  join->processWatermark(19999, 0);
  join->processWatermark(19999, 1);

  // (a, x) and (b, x): the NULL-key rows pair with nothing.
  ASSERT_EQ(1, spy->records().size());
  auto* out = static_cast<StreamRecord*>(spy->records()[0].get());
  ASSERT_EQ(2, out->record()->size());
  auto* leftValues = out->record()->childAt(3)->as<SimpleVector<StringView>>();
  auto* rightValues = out->record()->childAt(7)->as<SimpleVector<StringView>>();
  ASSERT_EQ("a", leftValues->valueAt(0));
  ASSERT_EQ("b", leftValues->valueAt(1));
  ASSERT_EQ("x", rightValues->valueAt(0));
  ASSERT_EQ("x", rightValues->valueAt(1));
}

// An input that goes idle stops holding the combined watermark back, as in
// Flink's CombinedWatermarkStatus: the window fires on the active side's
// watermark, its records ahead of the watermark the status change emits.
TEST_F(WindowJoinTest, IdleInputStopsHoldingBackWatermark) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));

  leftStub_->addInput(leftVector({1}, {20000}, {"a"}));
  join->advance();
  rightStub_->addInput(rightVector({1}, {20000}, {"x"}));
  join->advance();

  // The right side has no watermark yet: it holds the combined one back,
  // and the left watermark alone fires nothing.
  join->processWatermark(19999, 0);
  ASSERT_EQ(0, spy->records().size());

  // Right goes idle: the left watermark is the combined one.
  join->processWatermarkStatus(/*idle=*/true, 1);
  ASSERT_EQ(2, spy->events().size());
  ASSERT_EQ("record", spy->events()[0]);
  ASSERT_EQ("watermark:19999", spy->events()[1]);

  // Back to active, then a newer right watermark: the combined watermark
  // does not regress, the window does not fire twice.
  join->processWatermarkStatus(/*idle=*/false, 1);
  join->processWatermark(25000, 1);
  ASSERT_EQ(2, spy->events().size());
  join->processWatermark(25000, 0);
  ASSERT_EQ(3, spy->events().size());
  ASSERT_EQ("watermark:25000", spy->events()[2]);
  ASSERT_EQ(1, spy->records().size());

  // Both sides idle: the status propagates, nothing fires.
  join->processWatermarkStatus(/*idle=*/true, 0);
  join->processWatermarkStatus(/*idle=*/true, 1);
  ASSERT_EQ(4, spy->events().size());
  ASSERT_EQ("status:idle", spy->events()[3]);
  ASSERT_EQ(1, spy->records().size());
}

// A checkpoint taken before the window ends restores the rows and their
// timers: the watermark that reaches a window end after the restore emits
// the pair, as it would have without the restart.
TEST_F(WindowJoinTest, CheckpointRestoresPendingTimers) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));

  leftStub_->addInput(leftVector({1, 2}, {20000, 30000}, {"a", "b"}));
  join->advance();
  rightStub_->addInput(rightVector({1, 2}, {20000, 30000}, {"x", "y"}));
  join->advance();
  join->processWatermark(15000, 0);
  join->processWatermark(15000, 1);
  ASSERT_EQ(0, spy->records().size());
  ASSERT_EQ(2, liveKeys(join));

  // The walk's two records: the backend's stream and the timers.
  const auto records = join->snapshotState(1);
  ASSERT_EQ(2, records.size());

  // The restored operator goes through the walk's order, then sees the
  // watermarks the job replays after the restart.
  auto restoredCapture =
      std::make_unique<CaptureTarget>(driverCtx1_.get(), joinedType(), "spy");
  auto* restoredSpy = restoredCapture.get();
  auto restored = makeJoin(node, std::move(restoredCapture), driverCtx1_.get());
  restored->beginRestore();
  restored->restoreState(records);
  restored->completeRestore();
  restored->initializeState();
  ASSERT_EQ(2, liveKeys(restored));

  restored->processWatermark(19999, 0);
  restored->processWatermark(19999, 1);
  ASSERT_EQ(1, restoredSpy->records().size());

  restored->processWatermark(29999, 0);
  restored->processWatermark(29999, 1);
  ASSERT_EQ(2, restoredSpy->records().size());

  // The batch boundary reclaims the keys both fired windows released.
  restored->advance();
  ASSERT_EQ(0, liveKeys(restored));

  auto* out = static_cast<StreamRecord*>(restoredSpy->records()[1].get());
  auto* leftValues = out->record()->childAt(3)->as<SimpleVector<StringView>>();
  auto* rightValues = out->record()->childAt(7)->as<SimpleVector<StringView>>();
  ASSERT_EQ("b", leftValues->valueAt(0));
  ASSERT_EQ("y", rightValues->valueAt(0));
}

// A retract row (UPDATE_BEFORE, DELETE) is refused before any state write,
// as Flink's WindowJoinOperator refuses non-accumulate input; UPDATE_AFTER
// is an insert here.
TEST_F(WindowJoinTest, RetractRowsAreRejected) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));

  // The key probe precedes the refusal, so the key rows it creates go at
  // the next batch boundary: nothing was stored.
  leftStub_->addInput(
      withRowKind(leftVector({1}, {20000}, {"a"}), RowKind::DELETE));
  VELOX_ASSERT_THROW(join->advance(), "append-only");
  join->advance();
  ASSERT_EQ(0, liveKeys(join));

  leftStub_->addInput(
      withRowKind(leftVector({1}, {20000}, {"a"}), RowKind::UPDATE_BEFORE));
  VELOX_ASSERT_THROW(join->advance(), "append-only");
  join->advance();
  ASSERT_EQ(0, liveKeys(join));

  leftStub_->addInput(
      withRowKind(leftVector({1}, {20000}, {"a"}), RowKind::UPDATE_AFTER));
  join->advance();
  ASSERT_EQ(1, liveKeys(join));

  rightStub_->addInput(
      withRowKind(rightVector({1}, {20000}, {"x"}), RowKind::DELETE));
  VELOX_ASSERT_THROW(join->advance(), "append-only");
  ASSERT_EQ(1, liveKeys(join));

  rightStub_->addInput(rightVector({1}, {20000}, {"x"}));
  join->advance();
  join->processWatermark(19999, 0);
  join->processWatermark(19999, 1);
  ASSERT_EQ(1, spy->records().size());
}

// The StatefulTask::next() path: a window that fires on a watermark and a
// window that fires only at the end of input both come back from next(),
// the latter through the pending-output drain the task runs after the
// chain's finish().
TEST_F(WindowJoinTest, TaskNextDeliversWatermarkAndFinishFiredWindows) {
  core::PlanFragment planFragment;
  planFragment.planNode = std::make_shared<StatefulPlanNode>(
      makeTaskNode(
          {leftVector({1}, {5000}, {"a"}), leftVector({1}, {15000}, {"z"})},
          {rightVector({1}, {5000}, {"x"}), rightVector({1}, {15000}, {"y"})}),
      std::vector<core::PlanNodePtr>{});
  auto task = StatefulTask::create(
      "WindowJoinTest_chain_task",
      std::move(planFragment),
      core::QueryCtx::create(executor_.get()));
  task->init();
  task->initializeState(nullptr);

  std::vector<std::string> events;
  const auto collect = [&](const StreamElementPtr& element) {
    if (element->isRecord()) {
      const auto& record =
          std::static_pointer_cast<StreamRecord>(element)->record();
      const auto* left = record->childAt(3)->as<SimpleVector<StringView>>();
      const auto* right = record->childAt(7)->as<SimpleVector<StringView>>();
      events.push_back(
          "record:" + std::string(left->valueAt(0)) + "," +
          std::string(right->valueAt(0)));
    } else if (element->isWatermark()) {
      events.push_back(
          "watermark:" +
          std::to_string(
              std::static_pointer_cast<Watermark>(element)->timestamp()));
    } else {
      events.push_back("other");
    }
  };

  // The first next() files the first batch of each side; the sources still
  // hold the second one, so nothing has fired.
  int32_t retCode = 0;
  ASSERT_EQ(nullptr, task->next(retCode));
  ASSERT_EQ(0, retCode);

  // The watermark reaches the first window's end: (a, x) fires and the
  // watermark follows it downstream.
  task->notifyWatermark(11000, 0);
  task->notifyWatermark(11000, 1);

  // The second batch ends the input. (z, y) sits in a window the watermark
  // never reached: the chain's finish() fires it, and next() hands it out
  // before the task finishes.
  for (int i = 0; i < 20 && retCode != 1; ++i) {
    auto element = task->next(retCode);
    if (element != nullptr) {
      collect(element);
    }
  }
  EXPECT_EQ(
      (std::vector<std::string>{"record:a,x", "watermark:11000", "record:z,y"}),
      events);
  EXPECT_EQ(1, retCode);
}

// -----------------------------------------------------------------------
// Review round 4: lateness before the retract check, and the window-end
// column in other encodings.
// -----------------------------------------------------------------------

// A late retract row is dropped and counted like any late row: Flink's
// WindowJoinOperator returns on lateness before it looks at the row kind,
// so a DELETE for an already-fired window is no error. A retract row of a
// window still open stays one.
TEST_F(WindowJoinTest, LateRetractRowsAreDroppedAndCounted) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));
  // The window ending at 20000 has fired.
  join->processWatermark(19999, 0);
  join->processWatermark(19999, 1);

  leftStub_->addInput(
      withRowKind(leftVector({1}, {20000}, {"a"}), RowKind::DELETE));
  join->advance();
  ASSERT_EQ(1, join->leftLateRecordsDropped());

  leftStub_->addInput(
      withRowKind(leftVector({1}, {20000}, {"a"}), RowKind::UPDATE_BEFORE));
  join->advance();
  ASSERT_EQ(2, join->leftLateRecordsDropped());

  // One batch, both cases: the late row goes, the open window's row is
  // refused.
  leftStub_->addInput(withRowKind(
      leftVector({1, 1}, {20000, 30000}, {"a", "b"}), RowKind::DELETE));
  VELOX_ASSERT_THROW(join->advance(), "append-only");
  ASSERT_EQ(3, join->leftLateRecordsDropped());

  leftStub_->addInput(
      withRowKind(leftVector({1}, {30000}, {"a"}), RowKind::DELETE));
  VELOX_ASSERT_THROW(join->advance(), "append-only");
  ASSERT_EQ(3, join->leftLateRecordsDropped());

  // Nothing was stored: the next batch boundary reclaims the key rows the
  // probes created.
  join->advance();
  ASSERT_EQ(0, liveKeys(join));
  ASSERT_EQ(0, spy->records().size());
}

// The window-end column reaches the join in whatever encoding the
// upstream chose: a constant BIGINT column carries the window as well as
// a flat one.
TEST_F(WindowJoinTest, WindowEndConstantEncodingIsRead) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));

  auto left = encodedVector(
      leftType(), {1, 1}, {20000, 20000}, {"a", "b"}, /*constantEnd=*/true);
  ASSERT_TRUE(left->childAt(2)->isConstantEncoding());
  leftStub_->addInput(left);
  join->advance();
  auto right =
      encodedVector(rightType(), {1}, {20000}, {"x"}, /*constantEnd=*/true);
  rightStub_->addInput(right);
  join->advance();
  join->processWatermark(19999, 0);
  join->processWatermark(19999, 1);

  ASSERT_EQ(1, spy->records().size());
  auto* out = static_cast<StreamRecord*>(spy->records()[0].get());
  ASSERT_EQ(2, out->record()->size());
  auto* leftValues = out->record()->childAt(3)->as<SimpleVector<StringView>>();
  auto* rightValues = out->record()->childAt(7)->as<SimpleVector<StringView>>();
  ASSERT_EQ("a", leftValues->valueAt(0));
  ASSERT_EQ("b", leftValues->valueAt(1));
  ASSERT_EQ("x", rightValues->valueAt(0));
  ASSERT_EQ("x", rightValues->valueAt(1));
}

// ... and so does a dictionary-encoded one, each row keeping its own
// window: the rows pair inside the window their decoded end names.
TEST_F(WindowJoinTest, WindowEndDictionaryEncodingIsRead) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));

  auto left = encodedVector(
      leftType(), {1, 1}, {30000, 20000}, {"z", "a"}, /*constantEnd=*/false);
  ASSERT_EQ(VectorEncoding::Simple::DICTIONARY, left->childAt(2)->encoding());
  auto right = encodedVector(
      rightType(), {1, 1}, {20000, 30000}, {"x", "y"}, /*constantEnd=*/false);
  leftStub_->addInput(left);
  join->advance();
  rightStub_->addInput(right);
  join->advance();
  join->processWatermark(29999, 0);
  join->processWatermark(29999, 1);

  // The windows fire in order of their end: (a, x) at 20000, (z, y) at
  // 30000.
  ASSERT_EQ(2, spy->records().size());
  std::vector<std::string> pairs;
  for (const auto& record : spy->records()) {
    auto* out = static_cast<StreamRecord*>(record.get());
    ASSERT_EQ(1, out->record()->size());
    auto* leftValues =
        out->record()->childAt(3)->as<SimpleVector<StringView>>();
    auto* rightValues =
        out->record()->childAt(7)->as<SimpleVector<StringView>>();
    pairs.push_back(
        std::string(leftValues->valueAt(0)) + "," +
        std::string(rightValues->valueAt(0)));
  }
  ASSERT_EQ((std::vector<std::string>{"a,x", "z,y"}), pairs);
}

// -----------------------------------------------------------------------
// Review round 5: the window-end columns as a pair in the key, the key
// groups in input order, and the product in bounded batches.
// -----------------------------------------------------------------------

// The key has to name the window: without the window-end column in the key
// of each side, rows of different windows that share a business key would
// land in one state entry and pair.
TEST_F(WindowJoinTest, WindowEndMissingFromKeyIsRejected) {
  for (const auto& keys :
       {std::vector<column_index_t>{0}, std::vector<column_index_t>{}}) {
    auto node =
        makeNode(core::JoinType::kInner, nullptr, joinedType(), keys, keys);
    auto capture = std::make_unique<CaptureTarget>(
        driverCtx_.get(), joinedType(), "spy-" + nextNodeId());
    VELOX_ASSERT_THROW(makeJoin(node, std::move(capture)), "window-end");
  }
  // One side carrying it is not enough either.
  auto node =
      makeNode(core::JoinType::kInner, nullptr, joinedType(), {0, 2}, {0});
  auto capture = std::make_unique<CaptureTarget>(
      driverCtx_.get(), joinedType(), "spy-" + nextNodeId());
  VELOX_ASSERT_THROW(makeJoin(node, std::move(capture)), "window-end");
}

TEST_F(WindowJoinTest, WindowEndMisalignedInKeyIsRejected) {
  // The same column on both sides, at different key positions.
  auto node =
      makeNode(core::JoinType::kInner, nullptr, joinedType(), {0, 2}, {2, 0});
  auto capture = std::make_unique<CaptureTarget>(
      driverCtx_.get(), joinedType(), "spy-" + nextNodeId());
  VELOX_ASSERT_THROW(makeJoin(node, std::move(capture)), "window-end");
  // The same position, holding a column that is not the window end on the
  // right.
  node =
      makeNode(core::JoinType::kInner, nullptr, joinedType(), {0, 2}, {0, 1});
  capture = std::make_unique<CaptureTarget>(
      driverCtx_.get(), joinedType(), "spy-" + nextNodeId());
  VELOX_ASSERT_THROW(makeJoin(node, std::move(capture)), "window-end");
}

// A join keyed by the window end alone is a valid pair: every row of the
// window pairs, whatever its business key.
TEST_F(WindowJoinTest, KeyedByWindowEndAlonePairsTheWindow) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType(), {2}, {2});
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));

  leftStub_->addInput(leftVector({1, 2}, {20000, 20000}, {"a", "b"}));
  join->advance();
  rightStub_->addInput(rightVector({3, 4}, {20000, 20000}, {"x", "y"}));
  join->advance();
  join->processWatermark(19999, 0);
  join->processWatermark(19999, 1);

  ASSERT_EQ(1, spy->records().size());
  ASSERT_EQ((PairsOf{"a,x", "a,y", "b,x", "b,y"}), pairsOf(spy->records()[0]));
}

// The rows of each key group keep their input order through interleaved
// keys, two windows and a NULL key, and each window pairs only inside
// itself.
TEST_F(WindowJoinTest, RowsGroupByKeyInInputOrder) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));

  leftStub_->addInput(leftVector(
      {1, 2, 1, std::optional<int64_t>{}},
      {20000, 20000, 30000, 20000},
      {"a", "b", "c", "n"}));
  join->advance();
  rightStub_->addInput(rightVector(
      {2, 1, 1, std::optional<int64_t>{}},
      {20000, 30000, 30000, 30000},
      {"x", "y", "z", "m"}));
  join->advance();
  join->processWatermark(29999, 0);
  join->processWatermark(29999, 1);

  // The window ending at 20000 fires first: (b, x). Then the one ending at
  // 30000: (c, y), (c, z), in the right rows' input order. The NULL keys
  // pair with nothing.
  ASSERT_EQ(2, spy->records().size());
  ASSERT_EQ((PairsOf{"b,x"}), pairsOf(spy->records()[0]));
  ASSERT_EQ((PairsOf{"c,y", "c,z"}), pairsOf(spy->records()[1]));
  ASSERT_EQ("watermark:29999", spy->events().back());
}

// A large window: every pair exactly once, in storage order, in batches of
// at most 2,048 rows, and all of it ahead of the watermark. The sides come
// in several stored batches, which are merged before the product.
TEST_F(WindowJoinTest, CrossProductGoesOutInBoundedBatches) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));

  constexpr int64_t kLeft = 300;
  constexpr int64_t kRight = 300;
  std::vector<std::optional<int64_t>> keys;
  std::vector<int64_t> ends;
  std::vector<std::string> leftValues, rightValues;
  for (int64_t b = 0; b < 3; ++b) {
    keys.assign(100, 1);
    ends.assign(100, 20000);
    leftValues.clear();
    for (int64_t i = 0; i < 100; ++i) {
      leftValues.push_back("L" + std::to_string(b * 100 + i));
    }
    leftStub_->addInput(leftVector(keys, ends, leftValues));
    join->advance();
  }
  for (int64_t b = 0; b < 2; ++b) {
    keys.assign(150, 1);
    ends.assign(150, 20000);
    rightValues.clear();
    for (int64_t j = 0; j < 150; ++j) {
      rightValues.push_back("R" + std::to_string(b * 150 + j));
    }
    rightStub_->addInput(rightVector(keys, ends, rightValues));
    join->advance();
  }
  join->processWatermark(19999, 0);
  join->processWatermark(19999, 1);

  // 90,000 pairs: 43 batches of 2,048 rows and one of 1,936.
  ASSERT_EQ(44, spy->records().size());
  int64_t expected = 0;
  int64_t total = 0;
  for (const auto& record : spy->records()) {
    auto* out = static_cast<StreamRecord*>(record.get())->record().get();
    ASSERT_LE(out->size(), 2048);
    auto* left = out->childAt(3)->as<SimpleVector<StringView>>();
    auto* right = out->childAt(7)->as<SimpleVector<StringView>>();
    for (vector_size_t i = 0; i < out->size(); ++i) {
      // Row-major over the whole side: the left row changes slowest.
      ASSERT_EQ(
          "L" + std::to_string(expected / kLeft),
          std::string(left->valueAt(i)));
      ASSERT_EQ(
          "R" + std::to_string(expected % kRight),
          std::string(right->valueAt(i)));
      ++expected;
    }
    total += out->size();
  }
  ASSERT_EQ(kLeft * kRight, total);
  ASSERT_EQ(kLeft * kRight, expected);
  ASSERT_EQ("watermark:19999", spy->events().back());
}

// A window whose rows arrived in many small batches, the usual shape for a
// key with many distinct values, still fires in full batches: the sides
// are merged before the product, not emitted as one tiny record per pair
// of stored batches.
TEST_F(WindowJoinTest, WindowStoredInManyBatchesFiresInFullBatches) {
  auto node = makeNode(core::JoinType::kInner, nullptr, joinedType());
  auto capture =
      std::make_unique<CaptureTarget>(driverCtx_.get(), joinedType(), "spy");
  auto* spy = capture.get();
  auto join = makeJoin(node, std::move(capture));

  // One hundred single-row batches on each side of the same window.
  for (int i = 0; i < 100; ++i) {
    leftStub_->addInput(leftVector({1}, {20000}, {"L" + std::to_string(i)}));
    join->advance();
  }
  for (int j = 0; j < 100; ++j) {
    rightStub_->addInput(rightVector({1}, {20000}, {"R" + std::to_string(j)}));
    join->advance();
  }
  join->processWatermark(19999, 0);
  join->processWatermark(19999, 1);

  // 10,000 pairs: four batches of 2,048 rows and one of 1,696, in row-major
  // order, all of them ahead of the watermark.
  ASSERT_EQ(5, spy->records().size());
  int64_t expected = 0;
  for (const auto& record : spy->records()) {
    auto* out = static_cast<StreamRecord*>(record.get())->record().get();
    ASSERT_LE(out->size(), 2048);
    auto* left = out->childAt(3)->as<SimpleVector<StringView>>();
    auto* right = out->childAt(7)->as<SimpleVector<StringView>>();
    for (vector_size_t i = 0; i < out->size(); ++i) {
      ASSERT_EQ(
          "L" + std::to_string(expected / 100), std::string(left->valueAt(i)));
      ASSERT_EQ(
          "R" + std::to_string(expected % 100), std::string(right->valueAt(i)));
      ++expected;
    }
  }
  ASSERT_EQ(10000, expected);
  ASSERT_EQ("watermark:19999", spy->events().back());
}

} // namespace
} // namespace facebook::velox::stateful::test
