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
#include "velox/experimental/stateful/StreamJoin.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <cstring>
#include <limits>
#include <optional>
#include <set>
#include <stdexcept>
#include <unordered_map>
#include <utility>
#include <vector>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/core/Expressions.h"
#include "velox/core/PlanFragment.h"
#include "velox/core/PlanNode.h"
#include "velox/exec/Driver.h"
#include "velox/exec/Task.h"
#include "velox/experimental/stateful/EmptyOperator.h"
#include "velox/experimental/stateful/StatefulPlanner.h"
#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/heap/HashMapStateBackend.h"
#include "velox/experimental/stateful/state/heap/HeapKeyedStateBackend.h"
#include "velox/experimental/stateful/state/heap/HeapStateKeySpace.h"
#include "velox/experimental/stateful/state/rocksdb/RocksDBStateBackend.h"
#include "velox/functions/prestosql/registration/RegistrationFunctions.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::stateful::test {
namespace {

class MockScan : public exec::Operator {
 public:
  MockScan(
      exec::DriverCtx* driverCtx,
      const RowTypePtr& outputType,
      std::string planNodeId)
      : Operator(driverCtx, outputType, 0, std::move(planNodeId), "MockScan") {}

  bool needsInput() const override {
    return false;
  }

  void addInput(RowVectorPtr /*input*/) override {}

  RowVectorPtr getOutput() override {
    if (next_ < batches_.size()) {
      return batches_[next_++];
    }
    return nullptr;
  }

  void block(ContinueFuture future) {
    blocked_ = std::move(future);
  }

  exec::BlockingReason isBlocked(ContinueFuture* future) override {
    if (blocked_.valid()) {
      *future = std::move(blocked_);
      return exec::BlockingReason::kWaitForConnector;
    }
    return exec::BlockingReason::kNotBlocked;
  }

  bool isFinished() override {
    return next_ >= batches_.size();
  }

  void addBatch(RowVectorPtr batch) {
    batches_.push_back(std::move(batch));
  }

 private:
  std::vector<RowVectorPtr> batches_;
  ContinueFuture blocked_{ContinueFuture::makeEmpty()};
  size_t next_{0};
};

class CaptureTarget : public StatefulOperator {
 public:
  CaptureTarget(
      exec::DriverCtx* driverCtx,
      const RowTypePtr& outputType,
      std::string spyNodeId)
      : StatefulOperator(
            std::make_unique<MockScan>(
                driverCtx,
                outputType,
                std::move(spyNodeId)),
            {}) {}

  void addInput(StreamElementPtr input) override {
    records_.push_back(std::move(input));
  }

  void advance() override {}

  const std::vector<StreamElementPtr>& records() const {
    return records_;
  }

  void clear() {
    records_.clear();
  }

  // Makes the next close() fail: 1 throws a std::exception, 2 throws a
  // non-standard exception, 0 closes normally again.
  void failOnClose(int kind) {
    failOnClose_ = kind;
  }

  void close() override {
    if (failOnClose_ == 1) {
      throw std::runtime_error("target close failed");
    }
    if (failOnClose_ == 2) {
      throw 1;
    }
    StatefulOperator::close();
  }

 private:
  std::vector<StreamElementPtr> records_;
  int failOnClose_{0};
};

struct JoinHarness {
  std::shared_ptr<folly::CPUThreadPoolExecutor> executor;
  std::shared_ptr<exec::Task> task;
  std::shared_ptr<exec::Driver> driver;
  std::unique_ptr<exec::DriverCtx> driverCtx;
  std::unique_ptr<StreamJoin> join;
  MockScan* leftScan{nullptr};
  MockScan* rightScan{nullptr};
  CaptureTarget* capture{nullptr};
};

class StreamJoinTest : public testing::Test,
                       public facebook::velox::test::VectorTestBase {
 protected:
  using OptionalId = std::optional<int64_t>;
  using OptionalTs = std::optional<Timestamp>;
  using ExpectedRow = std::pair<RowVectorPtr, RowVectorPtr>;

  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance({});
    functions::prestosql::registerAllScalarFunctions();
  }

  void SetUp() override {
    makeDriver(task_, driver_, driverCtx_, executor_);
    taskBackend_ = std::make_unique<HashMapStateBackend>(
        std::make_shared<const KeyedStateBackendParameters>(
            StateBackendType::HEAP, "job", "stream-join"));
  }

  void TearDown() override {
    driverCtx_.reset();
    driver_.reset();
    task_.reset();
    executor_.reset();
  }

  RowTypePtr leftType() {
    return ROW(
        {"id", "dateTime", "expires", "category"},
        {BIGINT(), TIMESTAMP(), TIMESTAMP(), BIGINT()});
  }

  RowTypePtr rightType() {
    return ROW(
        {"auction", "price", "dateTime0"}, {BIGINT(), BIGINT(), TIMESTAMP()});
  }

  RowTypePtr outputType() {
    return ROW(
        {"id",
         "dateTime",
         "expires",
         "category",
         "auction",
         "price",
         "dateTime0"},
        {BIGINT(),
         TIMESTAMP(),
         TIMESTAMP(),
         BIGINT(),
         BIGINT(),
         BIGINT(),
         TIMESTAMP()});
  }

  Timestamp ts(int64_t millis) {
    return Timestamp::fromMillis(millis);
  }

  core::TypedExprPtr field(const std::string& name, const TypePtr& type) {
    return std::make_shared<core::FieldAccessTypedExpr>(type, name);
  }

  core::TypedExprPtr call(
      const std::string& name,
      std::vector<core::TypedExprPtr> args) {
    return std::make_shared<core::CallTypedExpr>(
        BOOLEAN(), std::move(args), name);
  }

  core::TypedExprPtr equiCondition() {
    return call("eq", {field("id", BIGINT()), field("auction", BIGINT())});
  }

  core::TypedExprPtr fullCondition() {
    auto lower = call(
        "gte",
        {field("dateTime0", TIMESTAMP()), field("dateTime", TIMESTAMP())});
    auto upper = call(
        "lte",
        {field("dateTime0", TIMESTAMP()), field("expires", TIMESTAMP())});
    return call("and", {call("and", {equiCondition(), lower}), upper});
  }

  std::shared_ptr<const StreamJoinNode> makeJoinNode(
      core::JoinType joinType,
      const core::TypedExprPtr& condition,
      std::vector<core::PlanNodePtr> sources = {},
      const std::string& joinNodeId = "",
      bool filterNullKey = true) {
    if (sources.empty()) {
      sources = {
          std::make_shared<EmptyNode>(leftType()),
          std::make_shared<EmptyNode>(rightType())};
    }
    auto probe = std::make_shared<const core::NestedLoopJoinNode>(
        core::PlanNodeId{nextNodeId()},
        joinType,
        condition,
        sources[0],
        sources[1],
        outputType());
    auto leftSpec = std::make_shared<const StateKeySpec>(
        std::vector<column_index_t>{0}, std::vector<TypePtr>{BIGINT()});
    auto rightSpec = std::make_shared<const StateKeySpec>(
        std::vector<column_index_t>{0}, std::vector<TypePtr>{BIGINT()});
    return std::make_shared<const StreamJoinNode>(
        core::PlanNodeId{joinNodeId.empty() ? nextNodeId() : joinNodeId},
        sources,
        probe,
        outputType(),
        leftSpec,
        rightSpec,
        std::vector<bool>{filterNullKey});
  }

  void makeDriver(
      std::shared_ptr<exec::Task>& task,
      std::shared_ptr<exec::Driver>& driver,
      std::unique_ptr<exec::DriverCtx>& driverCtx,
      std::shared_ptr<folly::CPUThreadPoolExecutor>& executor) {
    core::PlanFragment planFragment;
    planFragment.planNode = std::make_shared<core::ValuesNode>(
        core::PlanNodeId{"values"},
        std::vector<RowVectorPtr>{
            makeRowVector({"id"}, {makeFlatVector<int64_t>({1})})});
    executor = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    task = exec::Task::create(
        "StreamJoinTest_task",
        std::move(planFragment),
        0,
        core::QueryCtx::create(executor.get()),
        exec::Task::ExecutionMode::kParallel);
    driver = exec::Driver::testingCreate();
    driverCtx = std::make_unique<exec::DriverCtx>(task, 0, 0, 0, 0);
    driverCtx->driver = driver.get();
  }

  JoinHarness makeJoinOperator(
      const core::TypedExprPtr& condition,
      core::JoinType joinType = core::JoinType::kInner,
      const std::string& joinNodeId = "",
      bool ownDriver = false,
      bool filterNullKey = true) {
    auto node =
        makeJoinNode(joinType, condition, {}, joinNodeId, filterNullKey);
    JoinHarness harness;
    if (ownDriver) {
      makeDriver(
          harness.task, harness.driver, harness.driverCtx, harness.executor);
    }
    auto* driverCtx = ownDriver ? harness.driverCtx.get() : driverCtx_.get();
    auto op = std::make_unique<EmptyOperator>(0, driverCtx, node);
    auto capture =
        std::make_unique<CaptureTarget>(driverCtx, outputType(), nextNodeId());
    harness.capture = capture.get();
    std::vector<StatefulOperatorPtr> targets;
    targets.push_back(std::move(capture));
    auto leftScan =
        std::make_unique<MockScan>(driverCtx, leftType(), nextNodeId());
    auto rightScan =
        std::make_unique<MockScan>(driverCtx, rightType(), nextNodeId());
    harness.leftScan = leftScan.get();
    harness.rightScan = rightScan.get();
    harness.join = std::make_unique<StreamJoin>(
        std::move(leftScan),
        std::move(rightScan),
        std::move(op),
        std::move(targets),
        node);
    harness.join->initialize();
    return harness;
  }

  void finishInitialization(JoinHarness& harness) {
    harness.join->beginRestore();
    harness.join->completeRestore();
    harness.join->initializeState();
  }

  JoinHarness makeJoin(
      core::JoinType joinType = core::JoinType::kInner,
      const std::string& joinNodeId = "",
      bool ownDriver = false) {
    auto harness =
        makeJoinOperator(fullCondition(), joinType, joinNodeId, ownDriver);
    harness.join->initializeStateBackend(taskBackend_.get());
    finishInitialization(harness);
    return harness;
  }

  JoinHarness restoreJoin(
      std::string_view bytes,
      const std::string& joinNodeId = "") {
    auto harness = makeJoinOperator(
        fullCondition(), core::JoinType::kInner, joinNodeId, true);
    harness.join->initializeStateBackend(taskBackend_.get());
    harness.join->ownedKeyedStateBackend()->restoreBytes(bytes);
    harness.join->initializeState();
    return harness;
  }

  void feedLeft(JoinHarness& harness, RowVectorPtr batch) {
    harness.leftScan->addBatch(std::move(batch));
    harness.join->advance();
  }

  void feedRight(JoinHarness& harness, RowVectorPtr batch) {
    harness.rightScan->addBatch(std::move(batch));
    harness.join->advance();
  }

  RowVectorPtr leftRows(
      const std::vector<OptionalId>& ids,
      const std::vector<OptionalTs>& starts,
      const std::vector<OptionalTs>& expires,
      const std::vector<OptionalId>& categories,
      const std::optional<std::vector<RowKind>>& kinds = std::nullopt) {
    std::vector<VectorPtr> children{
        makeNullableFlatVector<int64_t>(ids),
        makeNullableFlatVector<Timestamp>(starts, TIMESTAMP()),
        makeNullableFlatVector<Timestamp>(expires, TIMESTAMP()),
        makeNullableFlatVector<int64_t>(categories)};
    std::vector<std::string> names{"id", "dateTime", "expires", "category"};
    appendKinds(names, children, kinds);
    return makeRowVector(names, std::move(children));
  }

  RowVectorPtr rightRows(
      const std::vector<OptionalId>& auctions,
      const std::vector<OptionalId>& prices,
      const std::vector<OptionalTs>& times,
      const std::optional<std::vector<RowKind>>& kinds = std::nullopt) {
    std::vector<VectorPtr> children{
        makeNullableFlatVector<int64_t>(auctions),
        makeNullableFlatVector<int64_t>(prices),
        makeNullableFlatVector<Timestamp>(times, TIMESTAMP())};
    std::vector<std::string> names{"auction", "price", "dateTime0"};
    appendKinds(names, children, kinds);
    return makeRowVector(names, std::move(children));
  }

  RowVectorPtr leftRow(
      OptionalId id = 1,
      int64_t start = 10,
      int64_t expiry = 20,
      OptionalId category = 7) {
    return leftRows({id}, {ts(start)}, {ts(expiry)}, {category});
  }

  RowVectorPtr rightRow(OptionalId auction = 1, int64_t time = 15) {
    return rightRows({auction}, {100}, {ts(time)});
  }

  RowVectorPtr keyBatch(OptionalId key) {
    return makeRowVector({"id"}, {makeNullableFlatVector<int64_t>({key})});
  }

  RowVectorPtr joinedRows(const std::vector<ExpectedRow>& rows) {
    std::vector<VectorPtr> children;
    children.reserve(outputType()->size());
    for (auto channel = 0; channel < outputType()->size(); ++channel) {
      children.push_back(BaseVector::create(
          outputType()->childAt(channel),
          static_cast<vector_size_t>(rows.size()),
          pool()));
    }
    for (vector_size_t row = 0; row < rows.size(); ++row) {
      for (auto channel = 0; channel < leftType()->size(); ++channel) {
        children[channel]->copy(
            rows[row].first->childAt(channel).get(), row, 0, 1);
      }
      for (auto channel = 0; channel < rightType()->size(); ++channel) {
        children[leftType()->size() + channel]->copy(
            rows[row].second->childAt(channel).get(), row, 0, 1);
      }
    }
    return std::make_shared<RowVector>(
        pool(), outputType(), nullptr, rows.size(), std::move(children));
  }

  RowVectorPtr capturedRows(const CaptureTarget& capture) {
    std::vector<ExpectedRow> unused;
    auto result = joinedRows(unused);
    vector_size_t offset = 0;
    for (const auto& element : capture.records()) {
      auto record = std::static_pointer_cast<StreamRecord>(element);
      VELOX_CHECK_NOT_NULL(record->rowKind());
      for (vector_size_t row = 0; row < record->record()->size(); ++row) {
        EXPECT_EQ(
            record->rowKind()->valueAt(row),
            static_cast<int8_t>(RowKind::INSERT));
      }
      result->resize(offset + record->record()->size());
      for (auto channel = 0; channel < outputType()->size(); ++channel) {
        result->childAt(channel)->copy(
            record->record()->childAt(channel).get(),
            offset,
            0,
            record->record()->size());
      }
      offset += record->record()->size();
    }
    return result;
  }

  vector_size_t capturedRowCount(const CaptureTarget& capture) {
    vector_size_t count = 0;
    for (const auto& element : capture.records()) {
      count += std::static_pointer_cast<StreamRecord>(element)->size();
    }
    return count;
  }

  void expectOutput(
      const JoinHarness& harness,
      const std::vector<ExpectedRow>& expected) {
    facebook::velox::test::assertEqualVectors(
        joinedRows(expected), capturedRows(*harness.capture));
  }

  std::string recordBytes(bool isLeft, const RowVectorPtr& row) {
    VELOX_CHECK_EQ(row->size(), 1);
    const auto type = isLeft ? leftType() : rightType();
    std::vector<VectorPtr> children;
    children.reserve(type->size());
    for (auto channel = 0; channel < type->size(); ++channel) {
      auto child = BaseVector::create(type->childAt(channel), 1, row->pool());
      child->copy(row->childAt(channel).get(), 0, 0, 1);
      children.push_back(std::move(child));
    }
    auto owned = std::make_shared<RowVector>(
        row->pool(), type, nullptr, 1, std::move(children));
    return ComplexVectorSerializer<RowVectorPtr>(type, pool()).serialize(owned);
  }

  bool sameRecord(const RowVectorPtr& expected, const RowVectorPtr& actual) {
    VELOX_CHECK_NOT_NULL(actual);
    VELOX_CHECK_EQ(actual->size(), expected->size());
    VELOX_CHECK_EQ(actual->childrenSize(), expected->childrenSize());
    for (auto channel = 0; channel < expected->childrenSize(); ++channel) {
      DecodedVector lhs(*expected->childAt(channel));
      DecodedVector rhs(*actual->childAt(channel));
      const bool lhsNull = lhs.isNullAt(0);
      const bool rhsNull = rhs.isNullAt(0);
      if (lhsNull || rhsNull) {
        if (lhsNull != rhsNull) {
          return false;
        }
        continue;
      }
      switch (expected->childAt(channel)->typeKind()) {
        case TypeKind::BIGINT:
          if (lhs.valueAt<int64_t>(0) != rhs.valueAt<int64_t>(0)) {
            return false;
          }
          break;
        case TypeKind::TIMESTAMP: {
          const auto left = lhs.valueAt<Timestamp>(0);
          const auto right = rhs.valueAt<Timestamp>(0);
          if (left.getSeconds() != right.getSeconds() ||
              left.getNanos() != right.getNanos()) {
            return false;
          }
          break;
        }
        default:
          VELOX_UNSUPPORTED(
              "Unexpected StreamJoinTest column type {}",
              expected->childAt(channel)->type()->toString());
      }
    }
    return true;
  }

  std::optional<int32_t>
  readCount(JoinHarness& harness, bool isLeft, const RowVectorPtr& row) {
    auto* backend = harness.join->ownedKeyedStateBackend();
    KeySelector selector(backend->keySpace(), {0});
    selector.probe(row);
    auto state = backend->getOrCreateMapState<VoidNamespace>(
        MapStateDescriptor<std::string, int32_t>(
            isLeft ? "left-records" : "right-records",
            std::make_shared<RecordIdSerializer>(),
            std::make_shared<JoinRecordCountSerializer>(),
            pool()));
    ComplexVectorSerializer<RowVectorPtr> serde(
        isLeft ? leftType() : rightType(), pool());
    for (const auto& [recordId, count] :
         state->entries(selector.keys()[0], VoidNamespace::instance())) {
      if (sameRecord(row, serde.deserialize(recordId))) {
        return count;
      }
    }
    return std::nullopt;
  }

  int32_t requireCount(std::optional<int32_t> count) {
    if (!count.has_value()) {
      ADD_FAILURE() << "Join record state is missing";
      return -1;
    }
    return *count;
  }

  void writeCount(
      JoinHarness& harness,
      bool isLeft,
      const RowVectorPtr& row,
      int32_t count) {
    auto* backend = harness.join->ownedKeyedStateBackend();
    KeySelector selector(backend->keySpace(), {0});
    selector.probe(row);
    auto state = backend->getOrCreateMapState<VoidNamespace>(
        MapStateDescriptor<std::string, int32_t>(
            isLeft ? "left-records" : "right-records",
            std::make_shared<RecordIdSerializer>(),
            std::make_shared<JoinRecordCountSerializer>(),
            pool()));
    state->put(
        selector.keys()[0],
        VoidNamespace::instance(),
        recordBytes(isLeft, row),
        count);
  }

  std::string joinCheckpointWithCountPayload(std::string_view countPayload) {
    auto row = leftRow(42);
    HeapStateKeySpace keySpace({BIGINT()}, 128, pool());
    KeySelector selector(keySpace, {0});
    selector.probe(keyBatch(42));
    const auto group = selector.keys()[0].keyGroup();
    const auto keyBytes =
        selector.keySerializer()->serialize(selector.keys()[0]);

    std::string payload;
    CheckpointWriter mapWriter(payload);
    mapWriter.writeInt32(1);
    mapWriter.writeBytes(recordBytes(true, row));
    mapWriter.writeBytes(countPayload);

    std::string bytes;
    CheckpointWriter writer(bytes);
    CheckpointHeader header;
    header.flags = kCheckpointFlagLittleEndian;
    header.maxParallelism = 128;
    header.startKeyGroup = group;
    header.numKeyGroups = 1;
    writeCheckpointHeader(writer, header);
    writer.writeBytes("row(BIGINT)");
    writer.writeUInt32(2);
    for (const auto* name : {"left-records", "right-records"}) {
      writer.writeBytes(name);
      writer.writeBytes("void");
      writer.writeBytes("map<varchar,i32>");
    }
    writer.writeUInt32(group);
    writer.writeBytes("left-records");
    writer.writeInt32(1);
    writer.writeBytes("");
    writer.writeBytes(keyBytes);
    writer.writeBytes(payload);
    writer.writeBytes("right-records");
    writer.writeInt32(0);
    return bytes;
  }

  void expectRestoreFailure(
      std::string bytes,
      const std::string& message = "") {
    auto harness =
        makeJoinOperator(fullCondition(), core::JoinType::kInner, "", true);
    harness.join->initializeStateBackend(taskBackend_.get());
    if (message.empty()) {
      EXPECT_THROW(
          harness.join->ownedKeyedStateBackend()->restoreBytes(bytes),
          VeloxException);
    } else {
      VELOX_ASSERT_THROW(
          harness.join->ownedKeyedStateBackend()->restoreBytes(bytes), message);
    }
    EXPECT_EQ(0, capturedRowCount(*harness.capture));
    // A failed restore instance is deliberately discarded without
    // completeRestore.
  }

  void rewriteCrc(std::string& bytes) {
    const auto bodySize = bytes.size() - sizeof(uint32_t);
    const auto encoded = littleEndianBytes(
        checkpointCrc32(std::string_view(bytes.data(), bodySize)));
    std::memcpy(bytes.data() + bodySize, encoded.data(), encoded.size());
  }

  std::string nextNodeId() {
    return "node_" + std::to_string(nextNodeId_++);
  }

 protected:
  void appendKinds(
      std::vector<std::string>& names,
      std::vector<VectorPtr>& children,
      const std::optional<std::vector<RowKind>>& kinds) {
    if (!kinds.has_value()) {
      return;
    }
    VELOX_CHECK_EQ(kinds->size(), children[0]->size());
    std::vector<int8_t> raw;
    raw.reserve(kinds->size());
    for (auto kind : *kinds) {
      raw.push_back(static_cast<int8_t>(kind));
    }
    names.emplace_back(kRowKindColumnName);
    children.push_back(makeFlatVector<int8_t>(raw));
  }

  int32_t nextNodeId_{0};
  std::shared_ptr<folly::CPUThreadPoolExecutor> executor_;
  std::shared_ptr<exec::Task> task_;
  std::shared_ptr<exec::Driver> driver_;
  std::unique_ptr<exec::DriverCtx> driverCtx_;
  std::unique_ptr<HashMapStateBackend> taskBackend_;
};

TEST_F(StreamJoinTest, appendOnly) {
  auto harness = makeJoin();
  feedLeft(harness, leftRow());
  EXPECT_EQ(0, capturedRowCount(*harness.capture));

  feedRight(harness, rightRow());
  expectOutput(harness, {{leftRow(), rightRow()}});

  harness.capture->clear();
  feedLeft(harness, leftRow(2));
  EXPECT_EQ(0, capturedRowCount(*harness.capture));
  feedRight(harness, rightRow(2));
  expectOutput(harness, {{leftRow(2), rightRow(2)}});
}

TEST_F(StreamJoinTest, blockedInputDoesNotStallPeerOrLoseRows) {
  auto harness = makeJoin();
  auto [promise, future] = makeVeloxContinuePromiseContract("StreamJoinTest");
  harness.leftScan->addBatch(leftRow());
  harness.leftScan->block(std::move(future));
  feedRight(harness, rightRow());
  EXPECT_TRUE(harness.rightScan->isFinished());
  harness.join->advance();
  EXPECT_FALSE(harness.leftScan->isFinished());
  EXPECT_EQ(0, capturedRowCount(*harness.capture));
  promise.setValue();
  harness.join->advance();
  expectOutput(harness, {{leftRow(), rightRow()}});
}

TEST_F(StreamJoinTest, explicitInsert) {
  auto harness = makeJoin();
  feedLeft(
      harness, leftRows({1}, {ts(10)}, {ts(20)}, {7}, {{RowKind::INSERT}}));
  feedRight(harness, rightRows({1}, {100}, {ts(15)}, {{RowKind::INSERT}}));
  expectOutput(harness, {{leftRow(), rightRow()}});
}

TEST_F(StreamJoinTest, nonInsertAndUnknownKindsFailBeforeState) {
  for (auto kind :
       {RowKind::UPDATE_BEFORE,
        RowKind::UPDATE_AFTER,
        RowKind::DELETE,
        static_cast<RowKind>(7)}) {
    SCOPED_TRACE(static_cast<int>(kind));
    auto harness = makeJoin();
    auto batch = leftRows({1}, {ts(10)}, {ts(20)}, {7}, {{kind}});
    VELOX_ASSERT_THROW(feedLeft(harness, batch), "accepts only INSERT");
    EXPECT_EQ(0, capturedRowCount(*harness.capture));
    EXPECT_FALSE(readCount(harness, true, leftRow()).has_value());
  }
}

TEST_F(StreamJoinTest, duplicatesTwoByThree) {
  auto harness = makeJoin();
  feedLeft(harness, leftRow());
  EXPECT_EQ(0, capturedRowCount(*harness.capture));
  feedLeft(harness, leftRow());
  EXPECT_EQ(0, capturedRowCount(*harness.capture));
  EXPECT_EQ(2, requireCount(readCount(harness, true, leftRow())));

  for (int step = 0; step < 3; ++step) {
    feedRight(harness, rightRow());
    expectOutput(harness, {{leftRow(), rightRow()}, {leftRow(), rightRow()}});
    harness.capture->clear();
  }
  EXPECT_EQ(2, requireCount(readCount(harness, true, leftRow())));
  EXPECT_EQ(3, requireCount(readCount(harness, false, rightRow())));
}

TEST_F(StreamJoinTest, noMatchAndConditionFalseStillAdd) {
  auto harness = makeJoin();
  feedLeft(harness, leftRow(1));
  EXPECT_EQ(0, capturedRowCount(*harness.capture));
  EXPECT_EQ(1, requireCount(readCount(harness, true, leftRow(1))));

  feedRight(harness, rightRow(1, 21));
  EXPECT_EQ(0, capturedRowCount(*harness.capture));
  EXPECT_EQ(1, requireCount(readCount(harness, false, rightRow(1, 21))));

  feedRight(harness, rightRow(2, 15));
  EXPECT_EQ(0, capturedRowCount(*harness.capture));
  EXPECT_EQ(1, requireCount(readCount(harness, false, rightRow(2, 15))));
}

TEST_F(StreamJoinTest, closedTimeBoundariesAndNullVerdict) {
  auto harness = makeJoin();
  feedLeft(harness, leftRow(1));
  feedRight(harness, rightRow(1, 10));
  expectOutput(harness, {{leftRow(1), rightRow(1, 10)}});

  harness.capture->clear();
  feedRight(harness, rightRow(1, 20));
  expectOutput(harness, {{leftRow(1), rightRow(1, 20)}});

  for (auto time : {9, 21}) {
    harness.capture->clear();
    feedRight(harness, rightRow(1, time));
    EXPECT_EQ(0, capturedRowCount(*harness.capture));
    EXPECT_EQ(1, requireCount(readCount(harness, false, rightRow(1, time))));
  }

  feedLeft(harness, leftRow(2));
  auto nullTime = rightRows({2}, {100}, {std::nullopt});
  feedRight(harness, nullTime);
  EXPECT_EQ(0, capturedRowCount(*harness.capture));
  EXPECT_EQ(1, requireCount(readCount(harness, false, nullTime)));
}

TEST_F(StreamJoinTest, nullKeysAndEmptyBatch) {
  auto harness = makeJoin();
  feedLeft(harness, leftRow(std::nullopt));
  feedLeft(harness, leftRow(1));
  feedRight(harness, rightRow(std::nullopt));
  EXPECT_EQ(0, capturedRowCount(*harness.capture));
  EXPECT_EQ(1, requireCount(readCount(harness, true, leftRow(std::nullopt))));
  EXPECT_EQ(1, requireCount(readCount(harness, false, rightRow(std::nullopt))));

  feedRight(harness, rightRow(1));
  expectOutput(harness, {{leftRow(1), rightRow(1)}});
  harness.capture->clear();
  feedLeft(harness, leftRows({}, {}, {}, {}));
  feedRight(harness, rightRows({}, {}, {}));
  EXPECT_EQ(0, capturedRowCount(*harness.capture));
}

TEST_F(StreamJoinTest, nullSafeKeyProbesNullBucket) {
  // Without a residual predicate, only the key filter controls null matching.
  auto harness =
      makeJoinOperator(nullptr, core::JoinType::kInner, "", false, false);
  harness.join->initializeStateBackend(taskBackend_.get());
  finishInitialization(harness);
  feedLeft(harness, leftRow(std::nullopt));
  feedLeft(harness, leftRow(1));
  feedRight(harness, rightRow(std::nullopt));
  expectOutput(harness, {{leftRow(std::nullopt), rightRow(std::nullopt)}});
}

TEST_F(StreamJoinTest, joinRecordSerdeAndStrictCounts) {
  RecordIdSerializer recordSerializer;
  std::string bytes("record-bytes");
  auto owned = recordSerializer.deserialize(bytes);
  bytes[0] = 'X';
  EXPECT_EQ("record-bytes", owned);
  EXPECT_EQ(
      bytes, recordSerializer.serialize(recordSerializer.deserialize(bytes)));

  JoinRecordCountSerializer serializer;
  EXPECT_EQ("i32", serializer.schemaId());
  for (int32_t value : {1, 2, std::numeric_limits<int32_t>::max()}) {
    const auto encoded = serializer.serialize(value);
    EXPECT_EQ(littleEndianBytes(value), encoded);
    EXPECT_EQ(value, serializer.deserialize(encoded));
  }
  for (const auto& invalid :
       {std::string(),
        std::string(3, '\x01'),
        std::string(5, '\x01'),
        std::string(6, '\x01')}) {
    VELOX_ASSERT_THROW(serializer.deserialize(invalid), "exactly 4 bytes");
  }
  for (int32_t value : {0, -1, std::numeric_limits<int32_t>::min()}) {
    VELOX_ASSERT_THROW(
        serializer.deserialize(littleEndianBytes(value)), "strictly positive");
    VELOX_ASSERT_THROW(serializer.serialize(value), "strictly positive");
  }
}

TEST_F(StreamJoinTest, countOverflowPreservesValueAndEmitsNothing) {
  auto harness = makeJoin();
  feedRight(harness, rightRow());
  EXPECT_EQ(0, capturedRowCount(*harness.capture));
  writeCount(harness, true, leftRow(), std::numeric_limits<int32_t>::max());

  VELOX_ASSERT_THROW(feedLeft(harness, leftRow()), "INT32_MAX");
  EXPECT_EQ(0, capturedRowCount(*harness.capture));
  EXPECT_EQ(
      std::numeric_limits<int32_t>::max(),
      requireCount(readCount(harness, true, leftRow())));
}

TEST_F(StreamJoinTest, rejectsNonInnerAndRocksDb) {
  for (auto type :
       {core::JoinType::kLeft, core::JoinType::kRight, core::JoinType::kFull}) {
    EXPECT_THROW(makeJoinOperator(fullCondition(), type), VeloxException);
  }

  auto harness = makeJoinOperator(fullCondition());
  auto rocks = std::make_unique<RocksDBStateBackend>(
      std::make_shared<const RocksDBKeyedStateBackendParameters>(
          StateBackendType::ROCKSDB,
          "job",
          "stream-join-rocks",
          0,
          0,
          0,
          std::set<std::string>{},
          std::unordered_map<std::string, int64_t>{},
          std::unordered_map<std::string, std::string>{},
          std::unordered_map<std::string, TypePtr>{},
          std::unordered_map<std::string, TypePtr>{},
          std::unordered_map<std::string, TypePtr>{}));
  VELOX_ASSERT_THROW(
      harness.join->initializeStateBackend(rocks.get()),
      "RocksDB keyed state backend is not implemented");
}

TEST_F(StreamJoinTest, stateRegistryIdentityAndEmptyKeySerde) {
  auto harness = makeJoin();
  auto* backend = harness.join->ownedKeyedStateBackend();
  EXPECT_THROW(
      backend->getOrCreateMapState<VoidNamespace>(
          MapStateDescriptor<std::string, int64_t>(
              "left-records",
              std::make_shared<RecordIdSerializer>(),
              std::make_shared<ValueSerializer<int64_t>>(),
              pool())),
      VeloxException);
  EXPECT_THROW(
      backend->getOrCreateValueState<VoidNamespace>(
          ValueStateDescriptor<std::string>(
              "left-records", std::make_shared<RecordIdSerializer>(), pool())),
      VeloxException);

  HeapStateKeySpace keySpace({BIGINT()}, 128, pool());
  KeySelector selector(keySpace, {0});
  selector.probe(keyBatch(1));
  const StateKeyHandle empty;
  VELOX_ASSERT_THROW(selector.keySerializer()->serialize(empty), "another ops");
}

TEST_F(StreamJoinTest, snapshotRestoreContinuation) {
  auto source = makeJoin(core::JoinType::kInner, "restore-round-trip");
  feedLeft(source, leftRow());
  feedLeft(source, leftRow());
  const auto bytes = source.join->ownedKeyedStateBackend()->snapshotBytes();

  auto restored = restoreJoin(bytes, "restore-round-trip");
  feedLeft(restored, leftRow());
  EXPECT_EQ(3, requireCount(readCount(restored, true, leftRow())));
  feedRight(restored, rightRow());
  expectOutput(
      restored,
      {{leftRow(), rightRow()},
       {leftRow(), rightRow()},
       {leftRow(), rightRow()}});

  auto uninterrupted = makeJoin();
  feedLeft(uninterrupted, leftRow());
  feedLeft(uninterrupted, leftRow());
  feedLeft(uninterrupted, leftRow());
  feedRight(uninterrupted, rightRow());
  facebook::velox::test::assertEqualVectors(
      capturedRows(*uninterrupted.capture), capturedRows(*restored.capture));
  EXPECT_EQ(3, requireCount(readCount(uninterrupted, true, leftRow())));
}

TEST_F(StreamJoinTest, snapshotRestoreThroughOperatorWalk) {
  auto source = makeJoin(core::JoinType::kInner, "restore-walk");
  feedLeft(source, leftRow());
  const auto records = source.join->snapshotState(1);
  ASSERT_EQ(1, records.size());

  auto restored = makeJoinOperator(
      fullCondition(), core::JoinType::kInner, "restore-walk", true);
  restored.join->initializeStateBackend(taskBackend_.get());
  restored.join->beginRestore();
  auto broadcast = records;
  broadcast.push_back("a record of another operator");
  restored.join->restoreState(broadcast);
  restored.join->completeRestore();
  restored.join->initializeState();
  feedRight(restored, rightRow());
  expectOutput(restored, {{leftRow(), rightRow()}});

  auto other = makeJoinOperator(
      fullCondition(), core::JoinType::kInner, "other-node", true);
  other.join->initializeStateBackend(taskBackend_.get());
  other.join->beginRestore();
  other.join->restoreState(broadcast);
  other.join->completeRestore();
  other.join->initializeState();
  feedRight(other, rightRow());
  EXPECT_EQ(0, capturedRowCount(*other.capture));
}

TEST_F(StreamJoinTest, independentProbesAndOwnedKeyData) {
  auto harness = makeJoin();
  feedLeft(harness, leftRow(1));
  auto* backend = harness.join->ownedKeyedStateBackend();
  KeySelector leftSelector(backend->keySpace(), {0});
  KeySelector rightSelector(backend->keySpace(), {0});
  leftSelector.probe(keyBatch(1));
  auto postA1 = leftSelector.keys()[0];
  auto ownedBytes = leftSelector.keySerializer()->serialize(postA1);
  auto extracted = BaseVector::create(BIGINT(), 1, pool());
  std::vector<vector_size_t> positions{0};
  leftSelector.extractKeyColumn(
      folly::Range<const StateKeyHandle*>(&postA1, 1),
      folly::Range<const vector_size_t*>(positions.data(), 1),
      0,
      0,
      extracted);

  rightSelector.probe(keyBatch(2));
  auto postB = rightSelector.keys()[0];
  EXPECT_FALSE(postA1.equals(postB));
  leftSelector.probe(keyBatch(2));
  EXPECT_TRUE(leftSelector.keys()[0].equals(postB));
  EXPECT_EQ(1, extracted->asFlatVector<int64_t>()->valueAt(0));

  leftSelector.probe(keyBatch(1));
  auto restoredValue = leftSelector.keySerializer()->deserialize(ownedBytes);
  EXPECT_TRUE(leftSelector.keys()[0].equals(restoredValue));
}

TEST_F(StreamJoinTest, restoreEqualsForward) {
  auto source = makeJoin(core::JoinType::kInner, "restore-equals-forward");
  feedLeft(source, leftRow(1));
  const auto bytes = source.join->ownedKeyedStateBackend()->snapshotBytes();
  auto restored = restoreJoin(bytes, "restore-equals-forward");
  feedRight(restored, rightRow(1));

  KeySelector left(restored.join->ownedKeyedStateBackend()->keySpace(), {0});
  KeySelector right(restored.join->ownedKeyedStateBackend()->keySpace(), {0});
  left.probe(keyBatch(1));
  right.probe(keyBatch(1));
  const auto postA1 = left.keys()[0];
  const auto postA2 = right.keys()[0];
  const auto equal = postA1.equals(postA2);
  LOG(INFO) << "case=restoreEqualsForward preBatch=pre-left-1 "
            << "postBatch=post-right-1 postA1.equals(postA2)=" << equal;
  EXPECT_TRUE(equal);
}

TEST_F(StreamJoinTest, restoreEqualsReverse) {
  auto source = makeJoin(core::JoinType::kInner, "restore-equals-reverse");
  feedLeft(source, leftRow(1));
  const auto bytes = source.join->ownedKeyedStateBackend()->snapshotBytes();
  auto restored = restoreJoin(bytes, "restore-equals-reverse");
  feedRight(restored, rightRow(1));

  KeySelector left(restored.join->ownedKeyedStateBackend()->keySpace(), {0});
  KeySelector right(restored.join->ownedKeyedStateBackend()->keySpace(), {0});
  left.probe(keyBatch(1));
  right.probe(keyBatch(1));
  const auto postA1 = left.keys()[0];
  const auto postA2 = right.keys()[0];
  const auto equal = postA2.equals(postA1);
  LOG(INFO) << "case=restoreEqualsReverse preBatch=pre-left-1 "
            << "postBatch=post-right-1 postA2.equals(postA1)=" << equal;
  EXPECT_TRUE(equal);
}

TEST_F(StreamJoinTest, restoreNotEquals) {
  auto source = makeJoin(core::JoinType::kInner, "restore-not-equals");
  feedLeft(source, leftRow(1));
  const auto bytes = source.join->ownedKeyedStateBackend()->snapshotBytes();
  auto restored = restoreJoin(bytes, "restore-not-equals");
  feedRight(restored, rightRow(2));

  KeySelector left(restored.join->ownedKeyedStateBackend()->keySpace(), {0});
  KeySelector right(restored.join->ownedKeyedStateBackend()->keySpace(), {0});
  left.probe(keyBatch(1));
  right.probe(keyBatch(2));
  const auto postA1 = left.keys()[0];
  const auto postB = right.keys()[0];
  const auto equal = postA1.equals(postB);
  LOG(INFO) << "case=restoreNotEquals preBatch=pre-left-1 "
            << "postBatch=post-right-2 postA1.equals(postB)=" << equal;
  EXPECT_FALSE(equal);
}

TEST_F(StreamJoinTest, restoreRejectsIllegalCounts) {
  const std::vector<std::string> invalid{
      std::string(3, '\x01'),
      littleEndianBytes<int32_t>(0),
      std::string(5, '\x01'),
      littleEndianBytes<int32_t>(-1),
      std::string(6, '\x01')};
  for (const auto& payload : invalid) {
    SCOPED_TRACE(payload.size());
    expectRestoreFailure(joinCheckpointWithCountPayload(payload));
  }
}

TEST_F(StreamJoinTest, restoreAcceptsLegalHandwrittenCount) {
  auto harness = restoreJoin(
      joinCheckpointWithCountPayload(littleEndianBytes<int32_t>(2)));
  feedRight(harness, rightRow(42));
  expectOutput(
      harness, {{leftRow(42), rightRow(42)}, {leftRow(42), rightRow(42)}});
}

TEST_F(StreamJoinTest, restoreRejectsMetadataCrcVersionRangeAndTrailing) {
  auto source = makeJoin();
  feedLeft(source, leftRow());
  const auto bytes = source.join->ownedKeyedStateBackend()->snapshotBytes();

  auto badMagic = bytes;
  badMagic[0] = 'X';
  expectRestoreFailure(badMagic);

  auto badVersion = bytes;
  badVersion[4] = static_cast<char>(kCheckpointFormatVersion + 1);
  expectRestoreFailure(badVersion);

  auto badCrc = bytes;
  badCrc.back() ^= '\x01';
  expectRestoreFailure(badCrc, "CRC-32");

  auto badRange = bytes;
  const auto max = littleEndianBytes<uint32_t>(64);
  std::memcpy(badRange.data() + 6, max.data(), max.size());
  rewriteCrc(badRange);
  expectRestoreFailure(badRange, "maxParallelism");

  auto unknownState = bytes;
  const auto position = unknownState.find("left-records");
  ASSERT_NE(std::string::npos, position);
  unknownState.replace(
      position, std::string("left-records").size(), "left-unknown");
  rewriteCrc(unknownState);
  expectRestoreFailure(unknownState, "not registered");

  auto badSchema = bytes;
  const auto schemaPosition = badSchema.find("map<varchar,i32>");
  ASSERT_NE(std::string::npos, schemaPosition);
  badSchema.replace(
      schemaPosition,
      std::string("map<varchar,i32>").size(),
      "map<varchar,i64>");
  rewriteCrc(badSchema);
  expectRestoreFailure(badSchema, "Value schema");

  auto trailing = bytes;
  trailing.insert(trailing.size() - sizeof(uint32_t), 1, '\x7f');
  rewriteCrc(trailing);
  expectRestoreFailure(trailing, "trailing bytes");

  expectRestoreFailure(bytes.substr(0, 10));
}

// A stream whose key groups the restoring backend does not own is skipped
// and counted. The source owns key group 0 only and holds one left record;
// the target owns key groups 100 to 127, so after the restore it has no
// entry at all.
TEST_F(StreamJoinTest, restoreSkipsNonOverlappingStream) {
  auto source = makeJoinOperator(fullCondition());
  HashMapStateBackend sourceBackend(
      std::make_shared<const KeyedStateBackendParameters>(
          StateBackendType::HEAP, "job", "source", 128, 0, 1));
  source.join->initializeStateBackend(&sourceBackend);
  finishInitialization(source);

  // A row whose key falls in key group 0, the one group the source owns.
  HashMapStateBackend scratch(
      std::make_shared<const KeyedStateBackendParameters>(
          StateBackendType::HEAP, "job", "scratch", 128, 0, 128));
  auto scratchBackend =
      scratch.createKeyedStateBackend(StateKeySpec({0}, {BIGINT()}), pool());
  RowVectorPtr ownedRow;
  for (int64_t id = 1; ownedRow == nullptr; ++id) {
    auto candidate = leftRow(id);
    KeySelector selector(scratchBackend->keySpace(), {0});
    selector.probe(candidate);
    if (selector.distinctKeys()[0].keyGroup() == 0) {
      ownedRow = candidate;
    }
  }
  feedLeft(source, ownedRow);
  ASSERT_NE(std::nullopt, readCount(source, true, ownedRow));
  const auto bytes = source.join->ownedKeyedStateBackend()->snapshotBytes();

  auto target =
      makeJoinOperator(fullCondition(), core::JoinType::kInner, "", true);
  HashMapStateBackend targetBackend(
      std::make_shared<const KeyedStateBackendParameters>(
          StateBackendType::HEAP, "job", "target", 128, 100, 28));
  target.join->initializeStateBackend(&targetBackend);
  target.join->ownedKeyedStateBackend()->restoreBytes(bytes);
  target.join->initializeState();
  auto* restoredBackend = static_cast<HeapKeyedStateBackend*>(
      target.join->ownedKeyedStateBackend());
  EXPECT_EQ(1, restoredBackend->skippedNonOverlappingStreams());
  // The target holds no key row, so no entry of the stream landed in it.
  EXPECT_EQ(
      0,
      static_cast<HeapStateKeySpace&>(restoredBackend->keySpace())
          .numLiveKeyRows());
}

TEST_F(StreamJoinTest, operatorRestoreRejectsCorruptEnvelope) {
  auto source = makeJoin(core::JoinType::kInner, "envelope-source");
  feedLeft(source, leftRow());
  const auto records = source.join->snapshotState(1);
  ASSERT_EQ(1, records.size());

  auto trailing = records[0];
  trailing.push_back('\x01');
  auto truncated = records[0].substr(0, 10);
  auto badPayload = records[0];
  badPayload.back() ^= '\x01';
  for (const auto& corrupt : {trailing, truncated, badPayload}) {
    auto harness = makeJoinOperator(
        fullCondition(), core::JoinType::kInner, "envelope-source", true);
    harness.join->initializeStateBackend(taskBackend_.get());
    harness.join->beginRestore();
    EXPECT_THROW(harness.join->restoreState({corrupt}), VeloxException);
    EXPECT_EQ(0, capturedRowCount(*harness.capture));
  }

  auto badVersion = records[0];
  badVersion[sizeof(uint32_t) + 4] = 2;
  auto harness = makeJoinOperator(
      fullCondition(), core::JoinType::kInner, "envelope-source", true);
  harness.join->initializeStateBackend(taskBackend_.get());
  harness.join->beginRestore();
  VELOX_ASSERT_THROW(harness.join->restoreState({badVersion}), "version");
}

TEST_F(StreamJoinTest, closeAndDestructorRelease) {
  auto harness = makeJoin();
  feedLeft(harness, leftRow());
  EXPECT_NE(nullptr, harness.join->ownedKeyedStateBackend());
  harness.join->close();
  EXPECT_EQ(nullptr, harness.join->ownedKeyedStateBackend());
  harness.join->close();

  auto failedTask = makeJoin();
  feedLeft(failedTask, leftRow(2));
  failedTask.join.reset();
  SUCCEED();
}

// A failure inside close() on the destruction path is logged, not thrown
// and not silent. The state, the selectors and the backend are released
// before the targets close, so a target that fails leaves nothing behind.
TEST_F(StreamJoinTest, destructorSurvivesFailingClose) {
  for (int kind : {1, 2}) {
    auto failedTask = makeJoin();
    feedLeft(failedTask, leftRow());
    failedTask.capture->failOnClose(kind);
    if (kind == 1) {
      EXPECT_THROW(failedTask.join->close(), std::runtime_error);
    } else {
      EXPECT_THROW(failedTask.join->close(), int);
    }
    EXPECT_EQ(nullptr, failedTask.join->ownedKeyedStateBackend());
    EXPECT_NO_THROW(failedTask.join.reset());
  }
}

TEST_F(StreamJoinTest, streamJoinNodeSerdeRoundTripAndOldNameRejected) {
  Type::registerSerDe();
  core::ITypedExpr::registerSerDe();
  core::PlanNode::registerSerDe();
  StatefulPlanNode::registerSerDe();

  auto node = makeJoinNode(core::JoinType::kInner, fullCondition());
  auto obj = node->serialize();
  ASSERT_EQ(obj["leftKeyedStateSpec"]["name"].asString(), "StateKeySpec");
  ASSERT_EQ(obj["rightKeyedStateSpec"]["name"].asString(), "StateKeySpec");
  auto roundTripped = std::dynamic_pointer_cast<const StreamJoinNode>(
      StreamJoinNode::create(obj, nullptr));
  ASSERT_NE(nullptr, roundTripped);
  EXPECT_EQ(
      node->probe()->joinCondition()->toString(),
      roundTripped->probe()->joinCondition()->toString());
  EXPECT_EQ(outputType()->toString(), roundTripped->outputType()->toString());
  EXPECT_EQ(7, roundTripped->outputType()->size());
  EXPECT_EQ(
      node->leftKeyedStateSpec()->keyChannels(),
      roundTripped->leftKeyedStateSpec()->keyChannels());
  EXPECT_EQ(
      node->rightKeyedStateSpec()->keyChannels(),
      roundTripped->rightKeyedStateSpec()->keyChannels());
  EXPECT_EQ(
      "BIGINT", roundTripped->leftKeyedStateSpec()->keyTypes()[0]->toString());
  EXPECT_EQ(node->filterNullKeys(), roundTripped->filterNullKeys());

  obj["leftKeyedStateSpec"]["name"] = "KeyedStateSpec";
  EXPECT_THROW(StreamJoinNode::create(obj, nullptr), VeloxException);
}

TEST_F(StreamJoinTest, plannerDispatch) {
  auto leftValues = std::make_shared<core::ValuesNode>(
      core::PlanNodeId{nextNodeId()}, std::vector<RowVectorPtr>{leftRow()});
  auto rightValues = std::make_shared<core::ValuesNode>(
      core::PlanNodeId{nextNodeId()}, std::vector<RowVectorPtr>{rightRow()});
  auto node = makeJoinNode(
      core::JoinType::kInner, fullCondition(), {leftValues, rightValues});
  auto root = std::make_shared<StatefulPlanNode>(
      node, std::vector<core::PlanNodePtr>{});
  core::PlanFragment fragment;
  fragment.planNode = root;

  auto op =
      StatefulPlanner::plan(fragment, driverCtx_.get(), taskBackend_.get());
  ASSERT_NE(nullptr, op);
  EXPECT_EQ("StreamJoin", op->name());
  op->initialize();
  op->initializeStateBackend(taskBackend_.get());
  op->beginRestore();
  op->completeRestore();
  op->initializeState();
  op->close();
}

} // namespace
} // namespace facebook::velox::stateful::test
