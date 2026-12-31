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

#include "velox/experimental/stateful/StatefulOperator.h"

#include <folly/init/Init.h>
#include <gtest/gtest.h>

#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "velox/common/base/BitUtil.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/memory/MemoryPool.h"
#include "velox/core/PlanFragment.h"
#include "velox/core/PlanNode.h"
#include "velox/exec/Driver.h"
#include "velox/exec/Values.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/exec/tests/utils/TempDirectoryPath.h"
#include "velox/experimental/stateful/KeySelector.h"
#include "velox/experimental/stateful/StateKeySpec.h"
#include "velox/experimental/stateful/StatefulTask.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/KeyedStateBackend.h"
#include "velox/experimental/stateful/state/Namespace.h"
#include "velox/experimental/stateful/state/StateBackend.h"
#include "velox/experimental/stateful/state/StateDescriptor.h"
#include "velox/experimental/stateful/state/TypedState.h"
#include "velox/experimental/stateful/state/heap/HashMapStateBackend.h"
#include "velox/experimental/stateful/state/rocksdb/RocksDBStateBackend.h"

namespace facebook::velox::stateful::test {
namespace {

// The envelope the walk frames an operator's keyed-state record with, laid
// out here independently of the implementation so the test pins the format:
// the length-prefixed magic "VSKR", the one-byte version, the
// length-prefixed plan node id, the length-prefixed keyed-state stream.
constexpr std::string_view kRecordMagic = "VSKR";

std::string framedRecord(
    std::string_view magic,
    uint8_t version,
    const std::string& planNodeId,
    std::string_view payload) {
  std::string record;
  CheckpointWriter writer(record);
  writer.writeBytes(magic);
  writer.writeUInt8(version);
  writer.writeBytes(planNodeId);
  writer.writeBytes(payload);
  return record;
}

std::string framedRecord(
    const std::string& planNodeId,
    std::string_view payload) {
  return framedRecord(kRecordMagic, 1, planNodeId, payload);
}

/// An exec::Operator double with no data-plane behavior that records every
/// checkpoint-plane call (snapshot, restore, commit, abort) and answers with
/// canned records, so the StatefulOperator walk can be observed without any
/// connector or split machinery.
class CheckpointSpyOperator : public exec::Operator {
 public:
  CheckpointSpyOperator(
      exec::DriverCtx* driverCtx,
      std::string planNodeId,
      std::vector<std::string> snapshotRecords)
      : Operator(
            driverCtx,
            ROW({"c"}, {BIGINT()}),
            0,
            std::move(planNodeId),
            "CheckpointSpy"),
        snapshotRecords_(std::move(snapshotRecords)) {}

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

  std::vector<std::string> snapshotState(int64_t checkpointId) override {
    snapshotCalls_.push_back(checkpointId);
    return snapshotRecords_;
  }

  void restoreState(
      const std::vector<std::string>& checkpointRecords) override {
    restoredRecords_.insert(
        restoredRecords_.end(),
        checkpointRecords.begin(),
        checkpointRecords.end());
  }

  std::vector<std::string> commit(int64_t id) override {
    commitCalls_.push_back(id);
    return {planNodeId() + "-committed"};
  }

  void abortCheckpoint(int64_t checkpointId) override {
    abortCalls_.push_back(checkpointId);
  }

  const std::vector<int64_t>& snapshotCalls() const {
    return snapshotCalls_;
  }

  const std::vector<int64_t>& commitCalls() const {
    return commitCalls_;
  }

  const std::vector<int64_t>& abortCalls() const {
    return abortCalls_;
  }

  const std::vector<std::string>& restoredRecords() const {
    return restoredRecords_;
  }

 private:
  std::vector<std::string> snapshotRecords_;
  std::vector<int64_t> snapshotCalls_;
  std::vector<int64_t> commitCalls_;
  std::vector<int64_t> abortCalls_;
  std::vector<std::string> restoredRecords_;
};

/// A StatefulOperator owning a keyed state backend the way the keyed
/// operators do: the backend is created from the task's state backend in
/// initializeStateBackend(), its one value state is registered there, and
/// the walk's checkpoint plane frames and routes its stream. Key 0 of the
/// probe input is the state key.
class KeyedSpyOperator : public StatefulOperator {
 public:
  using Value = std::shared_ptr<int64_t>;
  using ValueState = TypedValueState<VoidNamespace, Value>;

  KeyedSpyOperator(
      exec::DriverCtx* driverCtx,
      const std::string& planNodeId,
      memory::MemoryPool* pool)
      : StatefulOperator(
            std::make_unique<CheckpointSpyOperator>(
                driverCtx,
                planNodeId,
                std::vector<std::string>{planNodeId + "-record"}),
            std::vector<std::unique_ptr<StatefulOperator>>()),
        pool_(pool),
        serializer_(std::make_shared<SharedPtrSerializer<int64_t>>(
            std::make_shared<ValueSerializer<int64_t>>())) {}

  void initializeStateBackend(StateBackend* stateBackend) override {
    keyedBackend_ = stateBackend->createKeyedStateBackend(
        StateKeySpec({0}, {BIGINT()}), pool_, getPlanNodeId());
    value_ = keyedBackend_->getOrCreateValueState<VoidNamespace, Value>(
        ValueStateDescriptor<Value>("value", serializer_, pool_));
    StatefulOperator::initializeStateBackend(stateBackend);
  }

  /// Stores 'value' under the key of row 'row' of 'input'.
  void store(const RowVectorPtr& input, vector_size_t row, int64_t value) {
    KeySelector selector(keyedBackend_->keySpace(), {0});
    selector.probe(input);
    value_->update(
        selector.keys()[row],
        VoidNamespace::instance(),
        std::make_shared<int64_t>(value));
  }

  // The value under the key of row 0 of 'input', nullopt on a miss.
  std::optional<int64_t> read(const RowVectorPtr& input) {
    KeySelector selector(keyedBackend_->keySpace(), {0});
    selector.probe(input);
    const auto value =
        value_->value(selector.keys()[0], VoidNamespace::instance());
    if (!value.has_value()) {
      return std::nullopt;
    }
    return **value;
  }

  KeyedStateBackend* backend() const {
    return keyedBackend_.get();
  }

 private:
  memory::MemoryPool* pool_;
  TypeSerializerPtr serializer_;
  std::shared_ptr<ValueState> value_;
};

/// A three-level chain of plain StatefulOperators over spy operators:
/// root -> middle -> leaf, one spy per level, so the checkpoint walk can be
/// asserted at every depth.
struct SpyChain {
  std::unique_ptr<StatefulOperator> root;
  CheckpointSpyOperator* rootSpy;
  CheckpointSpyOperator* middleSpy;
  CheckpointSpyOperator* leafSpy;
};

class StatefulOperatorCheckpointTest : public exec::test::OperatorTestBase {
 protected:
  void SetUp() override {
    OperatorTestBase::SetUp();

    core::PlanFragment planFragment;
    planFragment.planNode = std::make_shared<core::ValuesNode>(
        core::PlanNodeId{"values"},
        std::vector<RowVectorPtr>{
            makeRowVector({makeFlatVector<int64_t>(std::vector<int64_t>{1})})});
    executor_ = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    task_ = StatefulTask::create(
        "StatefulOperatorCheckpointTest_task",
        std::move(planFragment),
        core::QueryCtx::create(executor_.get()));
    driver_ = exec::Driver::testingCreate();
    driverCtx_ = std::make_unique<exec::DriverCtx>(task_, 0, 0, 0, 0);
    driverCtx_->driver = driver_.get();
    // A second driver context, so two operators of one plan node id can
    // coexist in the task: the operator pools are named per driver.
    driver1_ = exec::Driver::testingCreate();
    driverCtx1_ = std::make_unique<exec::DriverCtx>(task_, 1, 0, 0, 0);
    driverCtx1_->driver = driver1_.get();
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

  SpyChain makeChain() {
    auto leafSpy = std::make_unique<CheckpointSpyOperator>(
        driverCtx_.get(), "leaf", std::vector<std::string>{"leaf-record"});
    auto* leafSpyPtr = leafSpy.get();
    auto leaf = std::make_unique<StatefulOperator>(
        std::move(leafSpy), std::vector<std::unique_ptr<StatefulOperator>>());

    auto middleSpy = std::make_unique<CheckpointSpyOperator>(
        driverCtx_.get(), "middle", std::vector<std::string>{"middle-record"});
    auto* middleSpyPtr = middleSpy.get();
    std::vector<std::unique_ptr<StatefulOperator>> middleTargets;
    middleTargets.push_back(std::move(leaf));
    auto middle = std::make_unique<StatefulOperator>(
        std::move(middleSpy), std::move(middleTargets));

    auto rootSpy = std::make_unique<CheckpointSpyOperator>(
        driverCtx_.get(), "root", std::vector<std::string>{"root-record"});
    auto* rootSpyPtr = rootSpy.get();
    std::vector<std::unique_ptr<StatefulOperator>> rootTargets;
    rootTargets.push_back(std::move(middle));
    auto root = std::make_unique<StatefulOperator>(
        std::move(rootSpy), std::move(rootTargets));

    return SpyChain{std::move(root), rootSpyPtr, middleSpyPtr, leafSpyPtr};
  }

  // A keyed spy over the task-level heap state backend, its backend
  // created and its state registered as the walk's initializeStateBackend()
  // would.
  std::unique_ptr<KeyedSpyOperator> makeKeyed(
      const std::string& planNodeId,
      exec::DriverCtx* driverCtx = nullptr) {
    auto keyed = std::make_unique<KeyedSpyOperator>(
        driverCtx ? driverCtx : driverCtx_.get(), planNodeId, pool());
    keyed->initializeStateBackend(stateBackend_.get());
    return keyed;
  }

  // The one-row input every keyed spy keys on. The explicit std::vector keeps
  // the braced literal off the makeFlatVector<T>(size_t size) overload: {391}
  // prefers that overload (a standard conversion beats the std::vector
  // user-defined one) and builds 391 uninitialized rows, so the key the spies
  // read and write is whatever the allocator handed out - stable enough to
  // agree with itself in a debug build, different on every allocation in a
  // release build, which makes the restored state unreadable.
  RowVectorPtr keyedInput() {
    return makeRowVector({makeFlatVector<int64_t>(std::vector<int64_t>{391})});
  }

  std::shared_ptr<folly::CPUThreadPoolExecutor> executor_;
  std::shared_ptr<StatefulTask> task_;
  std::shared_ptr<exec::Driver> driver_;
  std::shared_ptr<exec::Driver> driver1_;
  std::unique_ptr<exec::DriverCtx> driverCtx_;
  std::unique_ptr<exec::DriverCtx> driverCtx1_;
  std::unique_ptr<StateBackend> stateBackend_ =
      std::make_unique<HashMapStateBackend>(
          std::make_shared<KeyedStateBackendParameters>(
              StateBackendType::HEAP,
              "job",
              "operator"));
};

TEST_F(StatefulOperatorCheckpointTest, snapshotWalkCollectsEveryOperator) {
  auto chain = makeChain();

  // The walk must collect the wrapped operator's records at every depth:
  // before the legacy-handler guard was narrowed, the walk returned early
  // when no handler was set and dropped every non-root record.
  EXPECT_EQ(
      (std::vector<std::string>{"root-record", "middle-record", "leaf-record"}),
      chain.root->snapshotState(7));
  EXPECT_EQ((std::vector<int64_t>{7}), chain.rootSpy->snapshotCalls());
  EXPECT_EQ((std::vector<int64_t>{7}), chain.middleSpy->snapshotCalls());
  EXPECT_EQ((std::vector<int64_t>{7}), chain.leafSpy->snapshotCalls());
}

TEST_F(StatefulOperatorCheckpointTest, completeWalkCommitsEveryOperator) {
  auto chain = makeChain();

  // The commit notification must reach the wrapped operator at every depth
  // (sinks commit through it), with or without a legacy state handler.
  EXPECT_EQ(
      (std::vector<std::string>{
          "root-committed", "middle-committed", "leaf-committed"}),
      chain.root->notifyCheckpointComplete(9));
  EXPECT_EQ((std::vector<int64_t>{9}), chain.rootSpy->commitCalls());
  EXPECT_EQ((std::vector<int64_t>{9}), chain.middleSpy->commitCalls());
  EXPECT_EQ((std::vector<int64_t>{9}), chain.leafSpy->commitCalls());
}

TEST_F(StatefulOperatorCheckpointTest, abortWalkReachesEveryOperator) {
  auto chain = makeChain();

  chain.root->notifyCheckpointAborted(11);

  EXPECT_EQ((std::vector<int64_t>{11}), chain.rootSpy->abortCalls());
  EXPECT_EQ((std::vector<int64_t>{11}), chain.middleSpy->abortCalls());
  EXPECT_EQ((std::vector<int64_t>{11}), chain.leafSpy->abortCalls());
}

TEST_F(StatefulOperatorCheckpointTest, restoreStillDeliversToEveryOperator) {
  auto chain = makeChain();

  // Restore keeps its broadcast semantics: every operator in the chain
  // receives every checkpoint record.
  chain.root->restoreState({"record-1", "record-2"});

  EXPECT_EQ(
      (std::vector<std::string>{"record-1", "record-2"}),
      chain.rootSpy->restoredRecords());
  EXPECT_EQ(
      (std::vector<std::string>{"record-1", "record-2"}),
      chain.middleSpy->restoredRecords());
  EXPECT_EQ(
      (std::vector<std::string>{"record-1", "record-2"}),
      chain.leafSpy->restoredRecords());
}

// The owned backend's stream rides the walk as one framed record per
// snapshot, after the wrapped operator's own records, and a fresh operator
// of the same id restores it inside the walk's lifecycle pair.
TEST_F(StatefulOperatorCheckpointTest, keyedStreamRoundTripsThroughTheWalk) {
  auto keyed = makeKeyed("keyed");
  keyed->store(keyedInput(), 0, 7);

  const auto records = keyed->snapshotState(1);
  ASSERT_EQ(2, records.size());
  EXPECT_EQ("keyed-record", records[0]);
  EXPECT_EQ(
      framedRecord("keyed", keyed->backend()->snapshotBytes()), records[1]);

  auto restored = makeKeyed("keyed", driverCtx1_.get());
  EXPECT_EQ(BackendPhase::kRegistering, restored->backend()->phase());
  restored->beginRestore();
  EXPECT_EQ(BackendPhase::kRestoring, restored->backend()->phase());
  restored->restoreState(records);
  restored->completeRestore();
  EXPECT_EQ(BackendPhase::kRunning, restored->backend()->phase());
  EXPECT_EQ(7, restored->read(keyedInput()));
  // The wrapped operator still receives the whole broadcast, the framed
  // record included: the records are opaque to it.
  EXPECT_EQ(
      records,
      dynamic_cast<CheckpointSpyOperator*>(restored->op().get())
          ->restoredRecords());
}

TEST_F(StatefulOperatorCheckpointTest, sharedRocksDBOmitsKeyedRecord) {
  const auto directory = exec::test::TempDirectoryPath::create();
  rocksdb::Options options;
  options.create_if_missing = true;
  rocksdb::DB* rawDB = nullptr;
  const auto status = rocksdb::DB::Open(options, directory->getPath(), &rawDB);
  ASSERT_TRUE(status.ok()) << status.ToString();
  std::unique_ptr<rocksdb::DB> db(rawDB);
  const rocksdb::ReadOptions readOptions;
  const rocksdb::WriteOptions writeOptions;
  auto parameters = std::make_shared<RocksDBKeyedStateBackendParameters>(
      StateBackendType::ROCKSDB,
      "job",
      "operator",
      reinterpret_cast<int64_t>(db.get()),
      reinterpret_cast<int64_t>(&readOptions),
      reinterpret_cast<int64_t>(&writeOptions),
      std::unordered_map<std::string, int64_t>{
          {"value", reinterpret_cast<int64_t>(db->DefaultColumnFamily())}});
  RocksDBStateBackend stateBackend(parameters);
  auto keyed =
      std::make_unique<KeyedSpyOperator>(driverCtx_.get(), "keyed", pool());
  auto sibling =
      std::make_unique<KeyedSpyOperator>(driverCtx_.get(), "sibling", pool());
  keyed->initializeStateBackend(&stateBackend);
  sibling->initializeStateBackend(&stateBackend);
  keyed->store(keyedInput(), 0, 7);
  EXPECT_EQ(std::nullopt, sibling->read(keyedInput()));
  sibling->store(keyedInput(), 0, 11);
  EXPECT_EQ(11, sibling->read(keyedInput()));
  const auto records = keyed->snapshotState(1);
  EXPECT_EQ((std::vector<std::string>{"keyed-record"}), records);
  EXPECT_EQ(7, keyed->read(keyedInput()));
  VELOX_ASSERT_THROW(
      keyed->initializeStateBackend(&stateBackend),
      "A RocksDB keyed backend already owns operator 'keyed'");

  keyed.reset();
  sibling.reset();
  RocksDBStateBackend restoredBackend(parameters);
  auto restored =
      std::make_unique<KeyedSpyOperator>(driverCtx1_.get(), "keyed", pool());
  restored->initializeStateBackend(&restoredBackend);
  EXPECT_EQ(7, restored->read(keyedInput()));
}

TEST_F(StatefulOperatorCheckpointTest, rocksDBOperatorIdCanBeReusedAfterClose) {
  const auto directory = exec::test::TempDirectoryPath::create();
  rocksdb::Options options;
  options.create_if_missing = true;
  rocksdb::DB* rawDB = nullptr;
  const auto status = rocksdb::DB::Open(options, directory->getPath(), &rawDB);
  ASSERT_TRUE(status.ok()) << status.ToString();
  std::unique_ptr<rocksdb::DB> db(rawDB);
  const rocksdb::ReadOptions readOptions;
  const rocksdb::WriteOptions writeOptions;
  auto parameters = std::make_shared<RocksDBKeyedStateBackendParameters>(
      StateBackendType::ROCKSDB,
      "job",
      "operator",
      reinterpret_cast<int64_t>(db.get()),
      reinterpret_cast<int64_t>(&readOptions),
      reinterpret_cast<int64_t>(&writeOptions),
      std::unordered_map<std::string, int64_t>{
          {"value", reinterpret_cast<int64_t>(db->DefaultColumnFamily())}});
  RocksDBStateBackend stateBackend(parameters);
  const StateKeySpec spec({0}, {BIGINT()});

  auto first = stateBackend.createKeyedStateBackend(spec, pool(), "keyed");
  VELOX_ASSERT_THROW(
      stateBackend.createKeyedStateBackend(spec, pool(), "keyed"),
      "A RocksDB keyed backend already owns operator 'keyed'");
  first->close();
  auto second = stateBackend.createKeyedStateBackend(spec, pool(), "keyed");
  second.reset();
  auto third = stateBackend.createKeyedStateBackend(spec, pool(), "keyed");
  third->close();
}

TEST_F(StatefulOperatorCheckpointTest, rocksDBBackendCanOutliveItsFactory) {
  const auto directory = exec::test::TempDirectoryPath::create();
  rocksdb::Options options;
  options.create_if_missing = true;
  rocksdb::DB* rawDB = nullptr;
  const auto status = rocksdb::DB::Open(options, directory->getPath(), &rawDB);
  ASSERT_TRUE(status.ok()) << status.ToString();
  std::unique_ptr<rocksdb::DB> db(rawDB);
  const rocksdb::ReadOptions readOptions;
  const rocksdb::WriteOptions writeOptions;
  auto parameters = std::make_shared<RocksDBKeyedStateBackendParameters>(
      StateBackendType::ROCKSDB,
      "job",
      "operator",
      reinterpret_cast<int64_t>(db.get()),
      reinterpret_cast<int64_t>(&readOptions),
      reinterpret_cast<int64_t>(&writeOptions),
      std::unordered_map<std::string, int64_t>{
          {"value", reinterpret_cast<int64_t>(db->DefaultColumnFamily())}});
  std::unique_ptr<KeyedStateBackend> keyed;
  {
    RocksDBStateBackend stateBackend(parameters);
    keyed = stateBackend.createKeyedStateBackend(
        StateKeySpec({0}, {BIGINT()}), pool(), "keyed");
  }
  keyed->close();
}

TEST_F(
    StatefulOperatorCheckpointTest,
    rocksDBOperatorIdReservationRollsBackAfterConstructionFailure) {
  const auto directory = exec::test::TempDirectoryPath::create();
  rocksdb::Options options;
  options.create_if_missing = true;
  rocksdb::DB* rawDB = nullptr;
  const auto status = rocksdb::DB::Open(options, directory->getPath(), &rawDB);
  ASSERT_TRUE(status.ok()) << status.ToString();
  std::unique_ptr<rocksdb::DB> db(rawDB);
  const rocksdb::ReadOptions readOptions;
  const rocksdb::WriteOptions writeOptions;
  auto parameters = std::make_shared<RocksDBKeyedStateBackendParameters>(
      StateBackendType::ROCKSDB,
      "job",
      "operator",
      reinterpret_cast<int64_t>(db.get()),
      reinterpret_cast<int64_t>(&readOptions),
      reinterpret_cast<int64_t>(&writeOptions),
      std::unordered_map<std::string, int64_t>{
          {"value", reinterpret_cast<int64_t>(db->DefaultColumnFamily())}});
  RocksDBStateBackend stateBackend(parameters);

  VELOX_ASSERT_THROW(
      stateBackend.createKeyedStateBackend(
          StateKeySpec({0}, {ARRAY(BIGINT())}), pool(), "keyed"),
      "State key column type ARRAY is not supported yet");

  auto keyed = stateBackend.createKeyedStateBackend(
      StateKeySpec({0}, {BIGINT()}), pool(), "keyed");
  keyed->close();
}

// Restore routes by the envelope: records without the magic - other legs'
// strings, another operator's framed stream - are skipped, never parsed; a
// record with the magic is ours, and a corrupt one fails loud.
TEST_F(
    StatefulOperatorCheckpointTest,
    restoreSkipsForeignRecordsAndRefusesCorruptOwns) {
  auto keyed = makeKeyed("keyed");
  keyed->store(keyedInput(), 0, 7);
  const auto own = keyed->snapshotState(1)[1];

  auto restored = makeKeyed("keyed", driverCtx1_.get());
  restored->beginRestore();
  restored->restoreState(
      {"plain",
       "VSK",
       framedRecord("other", keyed->backend()->snapshotBytes()),
       own});
  restored->completeRestore();
  EXPECT_EQ(7, restored->read(keyedInput()));

  // Ours with an unknown envelope version: refused while routing, before
  // the backend sees anything.
  VELOX_ASSERT_THROW(
      restored->restoreState({framedRecord(kRecordMagic, 2, "keyed", "")}),
      "envelope version");
  // Ours and truncated after the version.
  std::string truncated;
  CheckpointWriter writer(truncated);
  writer.writeBytes(kRecordMagic);
  writer.writeUInt8(1);
  VELOX_ASSERT_THROW(
      restored->restoreState({truncated}), "exceeds the remaining");
  // Ours with trailing bytes after the payload.
  VELOX_ASSERT_THROW(
      restored->restoreState({own + "x"}), "trailing bytes after the payload");
}

// The walk's lifecycle pair reaches every owned backend in the chain, and
// the backend's phase check refuses a stream handed to it outside the pair
// - before beginRestore and after completeRestore alike.
TEST_F(StatefulOperatorCheckpointTest, restoreWalkRunsInsideTheLifecyclePair) {
  auto root = makeKeyed("root");
  root->targets().push_back(makeKeyed("leaf", driverCtx1_.get()));
  auto* leaf = root->targets().back().get();
  auto* rootBackend = root->ownedKeyedStateBackend();
  auto* leafBackend = leaf->ownedKeyedStateBackend();
  // Each backend's own empty stream, framed for its node: a well-formed
  // record for every backend of the chain.
  const std::string rootRecord =
      framedRecord("root", rootBackend->snapshotBytes());
  const std::string leafRecord =
      framedRecord("leaf", leafBackend->snapshotBytes());

  // Outside the pair: refused, before the first beginRestore.
  VELOX_ASSERT_THROW(
      root->restoreState({rootRecord}), "can only restore between");
  EXPECT_EQ(BackendPhase::kRegistering, rootBackend->phase());

  root->beginRestore();
  EXPECT_EQ(BackendPhase::kRestoring, rootBackend->phase());
  EXPECT_EQ(BackendPhase::kRestoring, leafBackend->phase());
  // Inside the pair, each backend takes its own record only.
  root->restoreState({leafRecord, rootRecord});
  root->completeRestore();
  EXPECT_EQ(BackendPhase::kRunning, rootBackend->phase());
  EXPECT_EQ(BackendPhase::kRunning, leafBackend->phase());

  // Outside the pair again: refused, after completeRestore.
  VELOX_ASSERT_THROW(
      root->restoreState({rootRecord}), "can only restore between");
}

// close() releases the owned backend first and is idempotent, as the
// destructor path relies on.
TEST_F(StatefulOperatorCheckpointTest, closeReleasesTheOwnedKeyedBackend) {
  auto keyed = makeKeyed("keyed");
  EXPECT_EQ(BackendPhase::kRegistering, keyed->backend()->phase());
  auto* backend = keyed->backend();
  keyed->close();
  EXPECT_EQ(BackendPhase::kClosed, backend->phase());
  keyed->close();
  EXPECT_EQ(BackendPhase::kClosed, backend->phase());
}

} // namespace
} // namespace facebook::velox::stateful::test

int main(int argc, char* argv[]) {
  testing::InitGoogleTest(&argc, argv);
  folly::Init init(&argc, &argv, false);
  gflags::ParseCommandLineFlags(&argc, &argv, true);
  return RUN_ALL_TESTS();
}
