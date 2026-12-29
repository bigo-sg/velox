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
// The contract for keyed state backends that produce checkpoint streams:
// probing and the row handles of AggregatingState (operator columns
// included), commit() and reclaim(), the typed value / list / map faces,
// the registry's same-name rules, the restore lifecycle and the checkpoint
// stream through any CheckpointSink / CheckpointSource, and key values read
// back through extractKeyColumn(). The shared RocksDB integration tests
// below exercise the runtime-managed checkpoint path.
#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <memory>
#include <numeric>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include <folly/Range.h>
#include <rocksdb/utilities/checkpoint.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/memory/MemoryPool.h"
#include "velox/core/PlanNode.h"
#include "velox/core/QueryConfig.h"
#include "velox/exec/Aggregate.h"
#include "velox/exec/RowContainer.h"
#include "velox/exec/tests/utils/TempDirectoryPath.h"
#include "velox/experimental/stateful/KeySelector.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/KeyedStateBackend.h"
#include "velox/experimental/stateful/state/Namespace.h"
#include "velox/experimental/stateful/state/NamespaceSerializer.h"
#include "velox/experimental/stateful/state/State.h"
#include "velox/experimental/stateful/state/StateDescriptor.h"
#include "velox/experimental/stateful/state/StateKeyHandle.h"
#include "velox/experimental/stateful/state/TypedState.h"
#include "velox/experimental/stateful/state/heap/HeapKeyedStateBackend.h"
#include "velox/experimental/stateful/state/rocksdb/RocksDBKeyedStateBackend.h"
#include "velox/experimental/stateful/state/rocksdb/RocksDBStateBackend.h"
#include "velox/experimental/stateful/state/rocksdb/RocksDBStateKeySpace.h"
#include "velox/experimental/stateful/tests/ByteKeyedStateBackend.h"
#include "velox/functions/prestosql/aggregates/RegisterAggregateFunctions.h"
#include "velox/functions/prestosql/types/TimestampWithTimeZoneType.h"
#include "velox/type/Type.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/SelectivityVector.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

using namespace facebook::velox;

namespace facebook::velox::stateful {

std::shared_ptr<rocksdb::MergeOperator> makeTestListMergeOperator();

using BackendTypes =
    ::testing::Types<HeapKeyedStateBackend, ByteKeyedStateBackend>;

template <typename Entries>
auto entriesInOrder(const Entries& entries) {
  using Pair =
      std::pair<typename Entries::key_type, typename Entries::mapped_type>;
  return std::vector<Pair>(entries.begin(), entries.end());
}

// The memory manager is set once per process: the typed suite below is
// instantiated once per backend type and each instantiation runs
// SetUpTestSuite, but replacing the manager would pull it from under the
// pools of the other instantiation.
void ensureMemoryManager() {
  static const bool initialized = [] {
    memory::MemoryManager::testingSetInstance({});
    return true;
  }();
  (void)initialized;
}

constexpr int64_t kCollisionKeyA = 391;
constexpr int64_t kCollisionKeyB = 32728;
constexpr uint32_t kMaxParallelism = 128;

// The declared initial value of the operator column in the descriptor
// variants that declare one.
constexpr int64_t kOperatorColumnInitial = 5;

// A real partial sum(BIGINT) aggregate: the descriptor carries the function
// next to its accumulator, the state wires the function to its rows at
// creation, and the counter records init callback runs. Declared before the
// backend it feeds and outliving it: the closures capture 'function' by raw
// pointer. One instance per state: the state wires 'function' to its own
// storage, so two states over one instance would rewire the first.
struct SumAggregate {
  static std::unique_ptr<exec::Aggregate> makeFunction() {
    aggregate::prestosql::registerAllAggregateFunctions();
    return exec::Aggregate::create(
        "sum",
        core::AggregationNode::Step::kPartial,
        {BIGINT()},
        BIGINT(),
        core::QueryConfig({}));
  }

  std::unique_ptr<exec::Aggregate> function = makeFunction();

  int initCount = 0;

  // With 'operatorColumn', the descriptor declares one operator-owned
  // BIGINT column after the accumulator, starting at kOperatorColumnInitial.
  AggregatingStateDescriptor descriptor(
      memory::MemoryPool* pool,
      bool operatorColumn = false) {
    AggregatingStateDescriptor descriptor(
        "acc",
        {function.get()},
        {exec::Accumulator(function.get(), BIGINT())},
        [this](char** rows, size_t numRows) {
          initCount += numRows;
          std::vector<vector_size_t> indices(numRows);
          for (size_t i = 0; i < numRows; ++i) {
            indices[i] = static_cast<vector_size_t>(i);
          }
          function->initializeNewGroups(
              rows,
              folly::Range<const vector_size_t*>(
                  indices.data(), indices.size()));
        },
        [this](char* row, const std::vector<VectorPtr>& columns) {
          function->addSingleGroupIntermediateResults(
              row, SelectivityVector(1), columns, false);
        },
        pool);
    if (operatorColumn) {
      descriptor.setOperatorColumns({BIGINT()}, {kOperatorColumnInitial});
    }
    return descriptor;
  }

  // Adds 'input' (a one-row BIGINT vector) to 'row' as the operator's
  // addRawInput would, through the handle alone.
  void add(char* row, const VectorPtr& input) {
    function->addSingleGroupRawInput(row, SelectivityVector(1), {input}, false);
  }

  // The running total of 'row'.
  int64_t valueOf(char* row, memory::MemoryPool* pool) {
    char* groups[1] = {row};
    VectorPtr result = BaseVector::create(BIGINT(), 1, pool);
    function->extractAccumulators(groups, 1, &result);
    return result->asFlatVector<int64_t>()->valueAt(0);
  }
};

// A window-like second namespace type: a value, a clone per call, its own
// kind - so the registry's namespace rules and the states' kind guard have
// something to refuse.
struct TagNamespace : public Namespace {
  static constexpr uint32_t kKind = 2;

  explicit TagNamespace(int64_t tag, int64_t representation = 0)
      : tag_(tag), representation_(representation) {}
  bool equals(const Namespace& other) const override {
    return other.kind() == kind() &&
        static_cast<const TagNamespace&>(other).tag_ == tag_;
  }
  uint64_t hash() const override {
    return static_cast<uint64_t>(tag_) * 0x9E3779B97F4A7C15ULL;
  }
  uint32_t kind() const override {
    return kKind;
  }
  std::shared_ptr<const Namespace> clone() const override {
    return std::make_shared<TagNamespace>(*this);
  }
  int64_t tag_;
  int64_t representation_;
};

class TagNamespaceSerializer : public TypeSerializer<TagNamespace> {
 public:
  std::string schemaId() const override {
    return "test-tag-namespace(i64,i64)";
  }
  std::string serialize(const TagNamespace& ns) override {
    return littleEndianBytes(ns.tag_) + littleEndianBytes(ns.representation_);
  }
  TagNamespace deserialize(std::string_view bytes) override {
    return TagNamespace(
        littleEndianValue<int64_t>(bytes.substr(0, sizeof(int64_t))),
        littleEndianValue<int64_t>(bytes.substr(sizeof(int64_t))));
  }
  bool hasCanonicalKeyEncoding() const override {
    return true;
  }
  std::string keyEqualitySchemaId() const override {
    return "test-tag-only-v1";
  }
  std::string serializeCanonicalKey(
      const std::shared_ptr<const void>& ns) override {
    return littleEndianBytes(restoreTypeRef<TagNamespace>(ns).tag_);
  }
};

// The trait is specialized where it is declared, for the test's namespace
// type (visible here through the enclosing namespace).
template <>
struct NamespaceSerializerTraits<TagNamespace> {
  static std::shared_ptr<NamespaceSerializer> create() {
    return std::make_shared<TypedNamespaceSerializer<TagNamespace>>(
        std::make_shared<TagNamespaceSerializer>());
  }
};

// A CheckpointSink that keeps every append as its own piece: the test sees
// how the backend handed the stream over.
class RecordingSink : public CheckpointSink {
 public:
  void append(std::string_view bytes) override {
    appends_.emplace_back(bytes);
  }

  const std::vector<std::string>& appends() const {
    return appends_;
  }

  std::string bytes() const {
    std::string all;
    for (const auto& piece : appends_) {
      all += piece;
    }
    return all;
  }

 private:
  std::vector<std::string> appends_;
};

// A CheckpointSource that delivers its bytes in pieces no larger than
// 'chunkSize', whatever the backend asks for: restore must take the stream
// piece by piece.
class ChunkingSource : public CheckpointSource {
 public:
  ChunkingSource(std::string_view bytes, size_t chunkSize)
      : bytes_(bytes), chunkSize_(chunkSize) {}

  std::string_view next(size_t maxSize) override {
    const size_t length =
        std::min({maxSize, chunkSize_, bytes_.size() - offset_});
    const std::string_view chunk(bytes_.data() + offset_, length);
    offset_ += length;
    ++reads_;
    return chunk;
  }

  size_t offset() const {
    return offset_;
  }

  size_t reads() const {
    return reads_;
  }

 private:
  const std::string_view bytes_;
  const size_t chunkSize_;
  size_t offset_{0};
  size_t reads_{0};
};

template <typename B>
class KeyedStateBackendContractTest : public ::testing::TestWithParam<B>,
                                      public test::VectorTestBase {
 protected:
  using AggState = TypedAggregatingState<VoidNamespace>;

  static void SetUpTestSuite() {
    ensureMemoryManager();
  }

  // A backend owning the whole key-group range.
  std::unique_ptr<B> makeBackend() {
    return makeBackend(0, kMaxParallelism);
  }

  // A backend owning the key groups [startKeyGroup, startKeyGroup +
  // numKeyGroups) only, as a subtask after a rescale.
  std::unique_ptr<B> makeBackend(
      uint32_t startKeyGroup,
      uint32_t numKeyGroups) {
    return std::make_unique<B>(
        std::vector<TypePtr>{BIGINT()},
        kMaxParallelism,
        startKeyGroup,
        numKeyGroups,
        pool());
  }

  rocksdb::DB& openRocksDB(rocksdb::Options options = {}) {
    auto directory = exec::test::TempDirectoryPath::create();
    options.create_if_missing = true;
    rocksdb::DB* db = nullptr;
    const auto status = rocksdb::DB::Open(options, directory->getPath(), &db);
    VELOX_CHECK(status.ok(), "{}", status.ToString());
    databases_.emplace_back(
        std::move(directory), std::unique_ptr<rocksdb::DB>(db));
    return *db;
  }

  std::unique_ptr<RocksDBKeyedStateBackend> makeRocksDBBackend(
      rocksdb::DB& db,
      std::string operatorId,
      uint32_t startKeyGroup = 0,
      uint32_t numKeyGroups = kMaxParallelism,
      TypePtr keyType = BIGINT(),
      rocksdb::ColumnFamilyHandle* columnFamily = nullptr,
      uint32_t maxParallelism = kMaxParallelism) {
    std::unordered_map<std::string, int64_t> columnFamilies;
    if (columnFamily == nullptr) {
      columnFamily = db.DefaultColumnFamily();
    }
    for (const auto* name :
         {"acc", "s", "m", "v", "value", "count", "list", "map", "nullable"}) {
      columnFamilies.emplace(name, reinterpret_cast<int64_t>(columnFamily));
    }
    RocksDBStateBackend taskBackend(
        std::make_shared<const RocksDBKeyedStateBackendParameters>(
            StateBackendType::ROCKSDB,
            "job",
            std::move(operatorId),
            reinterpret_cast<int64_t>(&db),
            reinterpret_cast<int64_t>(&readOptions_),
            reinterpret_cast<int64_t>(&writeOptions_),
            columnFamilies,
            maxParallelism,
            startKeyGroup,
            numKeyGroups));
    const StateKeySpec spec({0}, {std::move(keyType)});
    auto backend = taskBackend.createKeyedStateBackend(spec, pool());
    auto* rocksBackend = dynamic_cast<RocksDBKeyedStateBackend*>(backend.get());
    VELOX_CHECK_NOT_NULL(rocksBackend);
    backend.release();
    return std::unique_ptr<RocksDBKeyedStateBackend>(rocksBackend);
  }

  // Probes 'values' through the production grouping path and returns the
  // resulting per-row state keys.
  std::vector<StateKeyHandle> probeKeys(
      KeySelector& selector,
      const std::vector<int64_t>& values) {
    selector.probe(
        this->makeRowVector({this->template makeFlatVector<int64_t>(values)}));
    const auto keys = selector.keys();
    return std::vector<StateKeyHandle>(keys.begin(), keys.end());
  }

  static folly::Range<const StateKeyHandle*> range(
      const std::vector<StateKeyHandle>& keys) {
    return folly::Range<const StateKeyHandle*>(keys.data(), keys.size());
  }

  // A one-row BIGINT vector holding 'value'. The explicit vector keeps the
  // braced literal off the makeFlatVector<T>(size_t size) overload, which
  // would build an N-element uninitialized vector instead.
  VectorPtr one(int64_t value) {
    return this->template makeFlatVector<int64_t>(std::vector<int64_t>{value});
  }

  FlatVectorPtr<int64_t> int64s(std::vector<int64_t> values) {
    return this->template makeFlatVector<int64_t>(std::move(values));
  }

  // The aggregating state of 'descriptor' under the void namespace.
  std::shared_ptr<AggState> aggState(
      B& backend,
      const AggregatingStateDescriptor& descriptor) {
    return backend.template getOrCreateAggregatingState<VoidNamespace>(
        descriptor);
  }

  // The handles of 'keys' from 'state', in key order.
  std::vector<char*> handles(
      const std::shared_ptr<AggState>& state,
      const std::vector<StateKeyHandle>& keys) {
    std::vector<char*> rows(keys.size(), nullptr);
    state->rows(range(keys), ns, rows.data(), nullptr);
    return rows;
  }

  // Same, with rows()'s created report: created[i] is true when this call
  // created the entry of keys[i].
  std::vector<char*> handles(
      const std::shared_ptr<AggState>& state,
      const std::vector<StateKeyHandle>& keys,
      bool* created) {
    std::vector<char*> rows(keys.size(), nullptr);
    state->rows(range(keys), ns, rows.data(), created);
    return rows;
  }

  // The value / list / map families' serializers: a shared int64 value,
  // int64 list elements, and an int64 -> int64 map.
  TypeSerializerPtr sharedInt64Serializer() {
    return std::make_shared<SharedPtrSerializer<int64_t>>(
        std::make_shared<ValueSerializer<int64_t>>());
  }

  TypeSerializerPtr int64Serializer() {
    return std::make_shared<ValueSerializer<int64_t>>();
  }

  // A shared-int64 value state named 'name' under the void namespace.
  std::shared_ptr<TypedValueState<VoidNamespace, std::shared_ptr<int64_t>>>
  sharedValueState(B& backend, const std::string& name) {
    return backend.template getOrCreateValueState<
        VoidNamespace,
        std::shared_ptr<int64_t>>(
        ValueStateDescriptor<std::shared_ptr<int64_t>>(
            name, sharedInt64Serializer(), pool()));
  }

  const VoidNamespace ns = VoidNamespace::instance();

 private:
  rocksdb::ReadOptions readOptions_;
  rocksdb::WriteOptions writeOptions_;
  std::vector<std::pair<
      std::shared_ptr<exec::test::TempDirectoryPath>,
      std::unique_ptr<rocksdb::DB>>>
      databases_;
};

TYPED_TEST_SUITE(KeyedStateBackendContractTest, BackendTypes);

TYPED_TEST(KeyedStateBackendContractTest, aggregatingPointOperations) {
  SumAggregate sum;
  auto backend = this->makeBackend();
  KeySelector selector(backend->keySpace(), {0});
  const auto keys = this->probeKeys(selector, {kCollisionKeyA});
  auto state = this->aggState(*backend, sum.descriptor(this->pool()));
  const auto& key = keys[0];
  if constexpr (std::is_same_v<TypeParam, HeapKeyedStateBackend>) {
    VELOX_ASSERT_THROW(
        state->get(key, this->ns, [](char*) {}),
        "HeapAggregatingState::get is not implemented");
    VELOX_ASSERT_THROW(
        state->add(key, this->ns, [](char*) {}),
        "HeapAggregatingState::add is not implemented");
    VELOX_ASSERT_THROW(
        state->mergeNamespaces(key, this->ns, {this->ns}),
        "HeapAggregatingState::mergeNamespaces is not implemented");
    EXPECT_EQ(0, sum.initCount);
    return;
  }
  int64_t value = 0;
  auto read = [&](char* row) { value = sum.valueOf(row, this->pool()); };
  EXPECT_FALSE(state->get(key, this->ns, read));
  EXPECT_EQ(0, sum.initCount);
  state->add(key, this->ns, [&](char* row) { sum.add(row, this->one(7)); });
  state->add(key, this->ns, [&](char* row) { sum.add(row, this->one(5)); });
  ASSERT_TRUE(state->get(key, this->ns, read));
  EXPECT_EQ(12, value);
  state->remove(key, this->ns);
  EXPECT_FALSE(state->get(key, this->ns, read));
}

// rows() hands out one handle per key - equal keys share it, the collision
// pair does not - initialized through the descriptor's callback, with the
// aggregate functions already wired by the state: the test adds through
// the handles alone and reads the running totals back.
TYPED_TEST(KeyedStateBackendContractTest, rowsHandsOutWiredHandles) {
  SumAggregate sum;
  auto backend = this->makeBackend();
  KeySelector selector(backend->keySpace(), {0});
  const auto keys = this->probeKeys(
      selector, {kCollisionKeyA, kCollisionKeyB, kCollisionKeyA});
  auto state = this->aggState(*backend, sum.descriptor(this->pool()));
  const auto rows = this->handles(state, keys);

  ASSERT_EQ(3, rows.size());
  EXPECT_EQ(rows[0], rows[2]);
  EXPECT_NE(rows[0], rows[1]);
  EXPECT_EQ(2, sum.initCount);

  sum.add(rows[0], this->one(7));
  sum.add(rows[0], this->one(5));
  sum.add(rows[1], this->one(9));
  EXPECT_EQ(12, sum.valueOf(rows[0], this->pool()));
  EXPECT_EQ(9, sum.valueOf(rows[1], this->pool()));

  // The single-key entry point lands on the same handle.
  EXPECT_EQ(rows[0], state->row(keys[2], this->ns));
  // A second call with the same descriptor is served by the same storage:
  // one registration, and the new adapter hands out the same handle.
  auto again = this->aggState(*backend, sum.descriptor(this->pool()));
  EXPECT_EQ(1, backend->registry().size());
  EXPECT_EQ(rows[0], again->row(keys[0], this->ns));
}

// commit() hands the state to storage, and the operator re-fetches its
// handles afterwards instead of holding the old ones across it (a
// write-back backend drops them). reclaim() then keeps every key an entry
// refers to.
TYPED_TEST(
    KeyedStateBackendContractTest,
    commitKeepsEntriesAndReclaimKeepsTheirKeys) {
  SumAggregate sum;
  auto backend = this->makeBackend();
  KeySelector selector(backend->keySpace(), {0});
  const auto keys = this->probeKeys(selector, {kCollisionKeyA, kCollisionKeyB});
  auto state = this->aggState(*backend, sum.descriptor(this->pool()));
  const auto rows = this->handles(state, keys);
  sum.add(rows[0], this->one(7));
  sum.add(rows[1], this->one(9));
  const auto serializer = backend->keySpace().keySerializer();
  const auto encodedA = serializer->serialize(keys[0]);
  const auto encodedB = serializer->serialize(keys[1]);

  backend->commit();

  // Fetched anew after the commit: the committed values.
  const auto again = this->handles(state, keys);
  EXPECT_EQ(7, sum.valueOf(again[0], this->pool()));
  EXPECT_EQ(9, sum.valueOf(again[1], this->pool()));

  backend->reclaim();

  // Both keys still have their entries: fetched again after the boundary,
  // neither is created anew and the keys read back as the same keys.
  const auto rekeys =
      this->probeKeys(selector, {kCollisionKeyA, kCollisionKeyB});
  bool created[2] = {true, true};
  this->handles(state, rekeys, created);
  EXPECT_FALSE(created[0]);
  EXPECT_FALSE(created[1]);
  EXPECT_EQ(encodedA, serializer->serialize(rekeys[0]));
  EXPECT_EQ(encodedB, serializer->serialize(rekeys[1]));
  // Removing an entry and reclaiming: the next fetch creates that entry
  // again, the other one is still there.
  state->remove(rekeys[0], this->ns);
  backend->reclaim();
  const auto last = this->probeKeys(selector, {kCollisionKeyA, kCollisionKeyB});
  this->handles(state, last, created);
  EXPECT_TRUE(created[0]);
  EXPECT_FALSE(created[1]);
  EXPECT_EQ(encodedB, serializer->serialize(last[1]));
}

// snapshot() goes through any CheckpointSink and commits first (the test
// never calls commit() itself); restore() reads the stream back through a
// CheckpointSource that delivers it in small pieces, into a fresh backend
// of the same kind between its beginRestore / completeRestore, and the
// entries arrive with their values.
TYPED_TEST(
    KeyedStateBackendContractTest,
    checkpointStreamsThroughSinkAndSource) {
  SumAggregate sumA;
  auto backendA = this->makeBackend();
  KeySelector selectorA(backendA->keySpace(), {0});
  const auto keysA =
      this->probeKeys(selectorA, {kCollisionKeyA, kCollisionKeyB});
  auto stateA = this->aggState(*backendA, sumA.descriptor(this->pool()));
  const auto rowsA = this->handles(stateA, keysA);
  sumA.add(rowsA[0], this->one(7));
  sumA.add(rowsA[1], this->one(9));

  RecordingSink sink;
  backendA->snapshot(sink);
  const auto bytes = sink.bytes();
  EXPECT_FALSE(bytes.empty());
  EXPECT_GE(sink.appends().size(), 1);
  // The in-memory convenience writes the same stream: same entries, same
  // order, so the bytes are identical.
  EXPECT_EQ(bytes, backendA->snapshotBytes());

  SumAggregate sumB;
  auto backendB = this->makeBackend();
  KeySelector selectorB(backendB->keySpace(), {0});
  auto stateB = this->aggState(*backendB, sumB.descriptor(this->pool()));

  ChunkingSource source(bytes, 7);
  backendB->beginRestore();
  EXPECT_EQ(BackendPhase::kRestoring, backendB->phase());
  backendB->restore(source);
  EXPECT_EQ(bytes.size(), source.offset());
  EXPECT_GT(source.reads(), 1);
  backendB->completeRestore();
  EXPECT_EQ(BackendPhase::kRunning, backendB->phase());

  // The restored entries exist (not created anew), and the handles carry
  // the committed values.
  const auto keysB =
      this->probeKeys(selectorB, {kCollisionKeyA, kCollisionKeyB});
  bool created[2] = {true, true};
  const auto rowsB = this->handles(stateB, keysB, created);
  EXPECT_FALSE(created[0]);
  EXPECT_FALSE(created[1]);
  EXPECT_EQ(7, sumB.valueOf(rowsB[0], this->pool()));
  EXPECT_EQ(9, sumB.valueOf(rowsB[1], this->pool()));

  // restoreBytes() takes the same stream through the convenience.
  SumAggregate sumC;
  auto backendC = this->makeBackend();
  KeySelector selectorC(backendC->keySpace(), {0});
  auto stateC = this->aggState(*backendC, sumC.descriptor(this->pool()));
  backendC->restoreBytes(bytes);
  const auto keysC =
      this->probeKeys(selectorC, {kCollisionKeyA, kCollisionKeyB});
  const auto rowsC = this->handles(stateC, keysC);
  EXPECT_EQ(7, sumC.valueOf(rowsC[0], this->pool()));
  EXPECT_EQ(9, sumC.valueOf(rowsC[1], this->pool()));
}

// restore() merges the stream into the states registered beforehand, as in
// Flink: an entry of the stream overwrites a live entry of the same key, a
// live entry the stream does not carry is left alone, and a key the stream
// adds lands in the heap key space (no new group on probe).
TYPED_TEST(
    KeyedStateBackendContractTest,
    restoreAccumulatesStreamsOverExistingEntries) {
  constexpr int64_t kLiveOnlyKey = 5;
  SumAggregate sumA;
  auto backendA = this->makeBackend();
  KeySelector selectorA(backendA->keySpace(), {0});
  const auto keysA =
      this->probeKeys(selectorA, {kCollisionKeyA, kCollisionKeyB});
  auto stateA = this->aggState(*backendA, sumA.descriptor(this->pool()));
  const auto rowsA = this->handles(stateA, keysA);
  sumA.add(rowsA[0], this->one(7));
  sumA.add(rowsA[1], this->one(9));
  const auto bytes = backendA->snapshotBytes();

  // A backend that already holds A with another value, and a key the
  // stream does not carry.
  SumAggregate sumB;
  auto backendB = this->makeBackend();
  KeySelector selectorB(backendB->keySpace(), {0});
  const auto keysDirty =
      this->probeKeys(selectorB, {kCollisionKeyA, kLiveOnlyKey});
  auto stateB = this->aggState(*backendB, sumB.descriptor(this->pool()));
  const auto rowsDirty = this->handles(stateB, keysDirty);
  sumB.add(rowsDirty[0], this->one(100));
  sumB.add(rowsDirty[1], this->one(5));
  backendB->commit();

  backendB->restoreBytes(bytes);

  // A took the stream's value, B arrived with the stream, the live-only
  // key kept its own; no entry is created anew.
  const auto keysB = this->probeKeys(
      selectorB, {kCollisionKeyA, kCollisionKeyB, kLiveOnlyKey});
  bool created[3] = {true, true, true};
  const auto rowsB = this->handles(stateB, keysB, created);
  EXPECT_FALSE(created[0]);
  EXPECT_FALSE(created[1]);
  EXPECT_FALSE(created[2]);
  EXPECT_EQ(7, sumB.valueOf(rowsB[0], this->pool()));
  EXPECT_EQ(9, sumB.valueOf(rowsB[1], this->pool()));
  EXPECT_EQ(5, sumB.valueOf(rowsB[2], this->pool()));
}

// One restore takes several streams in sequence, as a scale-down hands a
// subtask the records of several old subtasks: every stream's entries
// arrive, between one beginRestore / completeRestore pair.
TYPED_TEST(
    KeyedStateBackendContractTest,
    restoreTakesSeveralStreamsInOneRestore) {
  constexpr int64_t kOtherKey = 5;
  SumAggregate sumA;
  auto backendA = this->makeBackend();
  KeySelector selectorA(backendA->keySpace(), {0});
  const auto keysA = this->probeKeys(selectorA, {kCollisionKeyA});
  auto stateA = this->aggState(*backendA, sumA.descriptor(this->pool()));
  const auto rowsA = this->handles(stateA, keysA);
  sumA.add(rowsA[0], this->one(7));
  const auto bytesA = backendA->snapshotBytes();

  SumAggregate sumC;
  auto backendC = this->makeBackend();
  KeySelector selectorC(backendC->keySpace(), {0});
  const auto keysC = this->probeKeys(selectorC, {kOtherKey});
  auto stateC = this->aggState(*backendC, sumC.descriptor(this->pool()));
  const auto rowsC = this->handles(stateC, keysC);
  sumC.add(rowsC[0], this->one(5));
  const auto bytesC = backendC->snapshotBytes();

  SumAggregate sumB;
  auto backendB = this->makeBackend();
  KeySelector selectorB(backendB->keySpace(), {0});
  auto stateB = this->aggState(*backendB, sumB.descriptor(this->pool()));
  backendB->beginRestore();
  BufferCheckpointSource sourceA(bytesA);
  backendB->restore(sourceA);
  BufferCheckpointSource sourceC(bytesC);
  backendB->restore(sourceC);
  backendB->completeRestore();

  const auto keysB = this->probeKeys(selectorB, {kCollisionKeyA, kOtherKey});
  bool created[2] = {true, true};
  const auto rowsB = this->handles(stateB, keysB, created);
  EXPECT_FALSE(created[0]);
  EXPECT_FALSE(created[1]);
  EXPECT_EQ(7, sumB.valueOf(rowsB[0], this->pool()));
  EXPECT_EQ(5, sumB.valueOf(rowsB[1], this->pool()));
}

// restore() lands uncommitted changes first, as the contract says: a handle
// fetched before the restore (a staged row on a write-back storage) must
// neither shadow the restored entry nor be written back over it at the
// next boundary.
TYPED_TEST(KeyedStateBackendContractTest, restoreFlushesUncommittedRows) {
  SumAggregate sumA;
  auto backendA = this->makeBackend();
  KeySelector selectorA(backendA->keySpace(), {0});
  const auto keysA =
      this->probeKeys(selectorA, {kCollisionKeyA, kCollisionKeyB});
  auto stateA = this->aggState(*backendA, sumA.descriptor(this->pool()));
  const auto rowsA = this->handles(stateA, keysA);
  sumA.add(rowsA[0], this->one(7));
  sumA.add(rowsA[1], this->one(9));
  const auto bytes = backendA->snapshotBytes();

  // The same key staged with another value and no commit: on a write-back
  // storage this is exactly the row the next rows() would hand back.
  SumAggregate sumB;
  auto backendB = this->makeBackend();
  KeySelector selectorB(backendB->keySpace(), {0});
  const auto keysStaged = this->probeKeys(selectorB, {kCollisionKeyA});
  auto stateB = this->aggState(*backendB, sumB.descriptor(this->pool()));
  const auto rowsStaged = this->handles(stateB, keysStaged);
  sumB.add(rowsStaged[0], this->one(100));

  backendB->restoreBytes(bytes);

  // The restored value wins over the staged one, and keeps winning after
  // the boundary commits whatever the backend still holds: both entries
  // exist, neither is created anew.
  const auto keysB =
      this->probeKeys(selectorB, {kCollisionKeyA, kCollisionKeyB});
  bool created[2] = {true, true};
  const auto rowsB = this->handles(stateB, keysB, created);
  EXPECT_FALSE(created[0]);
  EXPECT_FALSE(created[1]);
  EXPECT_EQ(7, sumB.valueOf(rowsB[0], this->pool()));
  EXPECT_EQ(9, sumB.valueOf(rowsB[1], this->pool()));
  backendB->commit();
  const auto rowsCommitted = this->handles(stateB, keysB);
  EXPECT_EQ(7, sumB.valueOf(rowsCommitted[0], this->pool()));
}

// rows() reports which entries it created: an operator's question for +I
// versus -U/+U is about the state entry, not about the key row. The first
// rows() creates, a repeated rows() and a restored entry do not, and an
// entry removed earlier is created again.
TYPED_TEST(KeyedStateBackendContractTest, rowsReportsCreatedEntries) {
  SumAggregate sumA;
  auto backendA = this->makeBackend();
  KeySelector selectorA(backendA->keySpace(), {0});
  const auto keysA =
      this->probeKeys(selectorA, {kCollisionKeyA, kCollisionKeyB});
  auto stateA = this->aggState(*backendA, sumA.descriptor(this->pool()));
  bool created[2] = {false, false};
  const auto rowsA = this->handles(stateA, keysA, created);
  EXPECT_TRUE(created[0]);
  EXPECT_TRUE(created[1]);
  sumA.add(rowsA[0], this->one(7));
  sumA.add(rowsA[1], this->one(9));
  this->handles(stateA, keysA, created);
  EXPECT_FALSE(created[0]);
  EXPECT_FALSE(created[1]);
  const auto bytes = backendA->snapshotBytes();

  SumAggregate sumB;
  auto backendB = this->makeBackend();
  KeySelector selectorB(backendB->keySpace(), {0});
  auto stateB = this->aggState(*backendB, sumB.descriptor(this->pool()));
  backendB->restoreBytes(bytes);
  const auto keysB =
      this->probeKeys(selectorB, {kCollisionKeyA, kCollisionKeyB});
  this->handles(stateB, keysB, created);
  EXPECT_FALSE(created[0]);
  EXPECT_FALSE(created[1]);
  stateB->remove(keysB[0], this->ns);
  const auto rowsAgain = this->handles(stateB, keysB, created);
  EXPECT_TRUE(created[0]);
  EXPECT_FALSE(created[1]);
  // The untouched entry kept its value; the re-created one is a fresh,
  // initialized row (no value until the operator adds to it).
  EXPECT_EQ(9, sumB.valueOf(rowsAgain[1], this->pool()));
}

// The operator-owned columns: declared on the descriptor, written at their
// initial value by the state when a row materializes (fresh or re-created),
// written and read by the operator through the accessors, kept across
// commit() and carried through a checkpoint; a stream written without them
// is refused at restore rather than read as zeros.
TYPED_TEST(
    KeyedStateBackendContractTest,
    operatorColumnsStartAtTheirInitialValuesAndRoundTrip) {
  SumAggregate sumA;
  auto backendA = this->makeBackend();
  KeySelector selectorA(backendA->keySpace(), {0});
  const auto keysA =
      this->probeKeys(selectorA, {kCollisionKeyA, kCollisionKeyB});
  const auto descriptor = sumA.descriptor(this->pool(), true);
  EXPECT_EQ("velox-agg:(BIGINT)+dependent:BIGINT", descriptor.valueSchemaId());
  auto stateA = this->aggState(*backendA, descriptor);
  EXPECT_EQ(
      "presto-agg:(BIGINT)+dependent:BIGINT",
      backendA->registry().find("acc")->metadata().valueSchemaId);
  ASSERT_EQ(1, stateA->numOperatorColumns());
  const auto rowsA = this->handles(stateA, keysA);
  EXPECT_EQ(kOperatorColumnInitial, stateA->readOperatorColumn(rowsA[0], 0));
  EXPECT_EQ(kOperatorColumnInitial, stateA->readOperatorColumn(rowsA[1], 0));
  // A write survives the commit boundary (the write-back backend included).
  stateA->writeOperatorColumn(rowsA[0], 0, 42);
  sumA.add(rowsA[0], this->one(7));
  backendA->commit();
  const auto committed = this->handles(stateA, keysA);
  EXPECT_EQ(42, stateA->readOperatorColumn(committed[0], 0));
  EXPECT_EQ(
      kOperatorColumnInitial, stateA->readOperatorColumn(committed[1], 0));
  // A column out of range is refused, not read past the row.
  VELOX_ASSERT_THROW(
      stateA->readOperatorColumn(committed[0], 1), "does not exist");
  // A removed entry is re-created with the initial value, not the old one.
  stateA->remove(keysA[0], this->ns);
  const auto recreated = this->handles(stateA, {keysA[0]});
  EXPECT_EQ(
      kOperatorColumnInitial, stateA->readOperatorColumn(recreated[0], 0));
  stateA->writeOperatorColumn(recreated[0], 0, 42);
  sumA.add(recreated[0], this->one(7));
  const auto bytes = backendA->snapshotBytes();

  // Restore into a backend registered with the same declaration: the
  // written values come back, next to the accumulators.
  SumAggregate sumB;
  auto backendB = this->makeBackend();
  KeySelector selectorB(backendB->keySpace(), {0});
  auto stateB = this->aggState(*backendB, sumB.descriptor(this->pool(), true));
  backendB->restoreBytes(bytes);
  const auto keysB =
      this->probeKeys(selectorB, {kCollisionKeyA, kCollisionKeyB});
  const auto rowsB = this->handles(stateB, keysB);
  EXPECT_EQ(42, stateB->readOperatorColumn(rowsB[0], 0));
  EXPECT_EQ(7, sumB.valueOf(rowsB[0], this->pool()));
  EXPECT_EQ(kOperatorColumnInitial, stateB->readOperatorColumn(rowsB[1], 0));

  // Restore into a backend registered without the column: refused on the
  // value schema before any entry is read; the backend stays in its
  // restore, nothing half-read.
  SumAggregate sumC;
  auto backendC = this->makeBackend();
  auto stateC = this->aggState(*backendC, sumC.descriptor(this->pool()));
  VELOX_ASSERT_THROW(backendC->restoreBytes(bytes), "Value schema of state");
  EXPECT_EQ(BackendPhase::kRestoring, backendC->phase());
}

// A rescale restore feeds a wider stream to a backend that owns part of
// its key-group range: the backend takes the entries of its own key groups
// and reads the others past, on both backends alike.
TYPED_TEST(
    KeyedStateBackendContractTest,
    restoreSkipsKeyGroupsOutsideTheBackendRange) {
  SumAggregate sumA;
  auto backendA = this->makeBackend();
  KeySelector selectorA(backendA->keySpace(), {0});
  const auto keysA =
      this->probeKeys(selectorA, {kCollisionKeyA, kCollisionKeyB});
  ASSERT_NE(keysA[0].keyGroup(), keysA[1].keyGroup());
  auto stateA = this->aggState(*backendA, sumA.descriptor(this->pool()));
  const auto rowsA = this->handles(stateA, keysA);
  sumA.add(rowsA[0], this->one(7));
  sumA.add(rowsA[1], this->one(9));
  const auto bytes = backendA->snapshotBytes();

  // The backend owns A's key group alone.
  SumAggregate sumB;
  auto backendB = this->makeBackend(keysA[0].keyGroup(), 1);
  KeySelector selectorB(backendB->keySpace(), {0});
  auto stateB = this->aggState(*backendB, sumB.descriptor(this->pool()));
  backendB->restoreBytes(bytes);

  // A came back with its value; B's entry stayed
  // out (B's key group is not this backend's, so the state is not asked
  // for it).
  const auto keysB =
      this->probeKeys(selectorB, {kCollisionKeyA, kCollisionKeyB});
  bool created[1] = {true};
  const auto rowsB = this->handles(stateB, {keysB[0]}, created);
  EXPECT_FALSE(created[0]);
  EXPECT_EQ(7, sumB.valueOf(rowsB[0], this->pool()));
  EXPECT_EQ(0, backendB->skippedNonOverlappingStreams());
}

// A stream that covers none of the backend's key groups is skipped as a
// whole - counted, not an error - and the backend still leaves the
// restoring phase: on rescale every subtask receives every old subtask's
// records, and a disjoint one is the normal case.
TYPED_TEST(KeyedStateBackendContractTest, restoreSkipsDisjointStream) {
  auto backendProbe = this->makeBackend();
  KeySelector selectorProbe(backendProbe->keySpace(), {0});
  const auto probed =
      this->probeKeys(selectorProbe, {kCollisionKeyA, kCollisionKeyB});
  ASSERT_NE(probed[0].keyGroup(), probed[1].keyGroup());

  // A's stream covers A's key group alone.
  SumAggregate sumA;
  auto backendA = this->makeBackend(probed[0].keyGroup(), 1);
  KeySelector selectorA(backendA->keySpace(), {0});
  auto stateA = this->aggState(*backendA, sumA.descriptor(this->pool()));
  const auto keysA = this->probeKeys(selectorA, {kCollisionKeyA});
  sumA.add(this->handles(stateA, keysA)[0], this->one(7));
  const auto bytes = backendA->snapshotBytes();

  // B owns B's key group alone: nothing of the stream is B's.
  SumAggregate sumB;
  auto backendB = this->makeBackend(probed[1].keyGroup(), 1);
  auto stateB = this->aggState(*backendB, sumB.descriptor(this->pool()));
  backendB->restoreBytes(bytes);
  EXPECT_EQ(1, backendB->skippedNonOverlappingStreams());
  EXPECT_EQ(BackendPhase::kRunning, backendB->phase());
  KeySelector selectorB(backendB->keySpace(), {0});
  const auto keysB = this->probeKeys(selectorB, {kCollisionKeyB});
  bool created[1] = {false};
  this->handles(stateB, {keysB[0]}, created);
  EXPECT_TRUE(created[0]);
}

// The lifecycle checks, through the base class's entry points: a restore is
// refused on a running backend (production restore happens at
// initialization), completeRestore is idempotent while running, close()
// releases the storages and is idempotent too, and nothing but close() is
// allowed after it.
TYPED_TEST(KeyedStateBackendContractTest, closeReleasesAndLifecycleIsChecked) {
  SumAggregate sum;
  auto backend = this->makeBackend();
  KeySelector selector(backend->keySpace(), {0});
  this->probeKeys(selector, {kCollisionKeyA});
  this->aggState(*backend, sum.descriptor(this->pool()));
  const auto bytes = backend->snapshotBytes();
  backend->restoreBytes(bytes);
  EXPECT_EQ(BackendPhase::kRunning, backend->phase());

  VELOX_ASSERT_THROW(backend->beginRestore(), "cannot begin a restore while");
  backend->completeRestore();
  EXPECT_EQ(BackendPhase::kRunning, backend->phase());

  EXPECT_EQ(1, backend->registry().size());
  backend->close();
  EXPECT_EQ(BackendPhase::kClosed, backend->phase());
  EXPECT_EQ(0, backend->registry().size());
  backend->close();
  VELOX_ASSERT_THROW(backend->snapshotBytes(), "cannot snapshot while");
  VELOX_ASSERT_THROW(
      backend->restoreBytes(bytes), "cannot begin a restore while");
}

// The registry's same-name rule, through the typed face: one name is one
// state - reused only with the same kind, namespace type and value types,
// by schema and by C++ type alike; a conflicting reuse is refused before
// anything is built, and the registered state stays.
TYPED_TEST(KeyedStateBackendContractTest, registryRefusesConflictingReuse) {
  auto backend = this->makeBackend();
  auto value = this->sharedValueState(*backend, "s");
  // Another family under the name.
  VELOX_ASSERT_THROW(
      (backend->template getOrCreateListState<VoidNamespace, int64_t>(
          ListStateDescriptor<int64_t>(
              "s", this->int64Serializer(), this->pool()))),
      "already registered as VALUE, requested LIST");
  // Another namespace type under the name.
  VELOX_ASSERT_THROW(
      (backend->template getOrCreateValueState<
          TagNamespace,
          std::shared_ptr<int64_t>>(
          ValueStateDescriptor<std::shared_ptr<int64_t>>(
              "s", this->sharedInt64Serializer(), this->pool()))),
      "already registered under namespace kind");
  // Another user-value type under a map's name.
  auto map =
      backend->template getOrCreateMapState<VoidNamespace, int64_t, int64_t>(
          MapStateDescriptor<int64_t, int64_t>(
              "m",
              this->int64Serializer(),
              this->int64Serializer(),
              this->pool()));
  VELOX_ASSERT_THROW(
      (backend->template getOrCreateMapState<
          VoidNamespace,
          int64_t,
          std::shared_ptr<int64_t>>(
          MapStateDescriptor<int64_t, std::shared_ptr<int64_t>>(
              "m",
              this->int64Serializer(),
              this->sharedInt64Serializer(),
              this->pool()))),
      "incompatible value schema");
  EXPECT_EQ(2, backend->registry().size());
  // The registered states are the ones asked for: same storage, same
  // adapter checks, a write through one adapter reads through the other.
  KeySelector selector(backend->keySpace(), {0});
  const auto keys = this->probeKeys(selector, {kCollisionKeyA});
  value->update(keys[0], this->ns, std::make_shared<int64_t>(7));
  const auto reread =
      this->sharedValueState(*backend, "s")->value(keys[0], this->ns);
  ASSERT_TRUE(reread.has_value());
  EXPECT_EQ(7, **reread);
  map->put(keys[0], this->ns, 1, 11);
  EXPECT_EQ(11, *map->get(keys[0], this->ns, 1));
}

// The states' namespace guard: a state created under one namespace kind
// refuses a namespace of another kind at its entry points - through the
// typed face the types already keep them apart, so the check is probed at
// the storage's own entry - instead of being probed with it.
TYPED_TEST(KeyedStateBackendContractTest, stateRefusesNamespaceOfAnotherKind) {
  SumAggregate sum;
  auto backend = this->makeBackend();
  KeySelector selector(backend->keySpace(), {0});
  const auto keys = this->probeKeys(selector, {kCollisionKeyA});
  this->sharedValueState(*backend, "v");
  const auto valueStorage = std::dynamic_pointer_cast<ValueStateStorage>(
      backend->registry().find("v"));
  ASSERT_NE(nullptr, valueStorage.get());
  VELOX_ASSERT_THROW(
      valueStorage->value(keys[0], TagNamespace(3)), "cannot take one of kind");
  this->aggState(*backend, sum.descriptor(this->pool()));
  const auto aggregatingStorage = std::dynamic_pointer_cast<AggregatingState>(
      backend->registry().find("acc"));
  ASSERT_NE(nullptr, aggregatingStorage.get());
  char* row = nullptr;
  VELOX_ASSERT_THROW(
      aggregatingStorage->rows(
          this->range(keys), TagNamespace(3), &row, nullptr),
      "cannot take one of kind");
}

// A key owns its values: the probe input is a batch buffer a driver
// reuses, and overwriting it after the probe changes neither the key's
// identity nor the values extractKeyColumn reads back.
TYPED_TEST(KeyedStateBackendContractTest, keysOwnTheirValues) {
  auto backend = this->makeBackend();
  KeySelector selector(backend->keySpace(), {0});
  auto state = this->sharedValueState(*backend, "value");
  auto input = this->int64s({kCollisionKeyA});
  const auto rowVector = this->makeRowVector({input});
  selector.probe(rowVector);
  const std::vector<StateKeyHandle> first(
      selector.keys().begin(), selector.keys().end());
  state->update(first[0], this->ns, std::make_shared<int64_t>(7));

  // The buffer is reused for the next batch: the first key keeps its
  // values and its entry.
  input->set(0, kCollisionKeyB);
  selector.probe(rowVector);
  const std::vector<StateKeyHandle> second(
      selector.keys().begin(), selector.keys().end());
  EXPECT_FALSE(first[0].equals(second[0]));

  const std::vector<StateKeyHandle> both{first[0], second[0]};
  const std::vector<vector_size_t> positions{0, 1};
  auto read = this->int64s({0, 0});
  selector.extractKeyColumn(this->range(both), positions, 0, 0, read);
  EXPECT_EQ(kCollisionKeyA, read->valueAt(0));
  EXPECT_EQ(kCollisionKeyB, read->valueAt(1));
  EXPECT_EQ(7, **state->value(first[0], this->ns));
  EXPECT_EQ(std::nullopt, state->value(second[0], this->ns));
}

// Key values come back through extractKeyColumn() - the RowContainer::
// extractColumn shape over key views, at the given result offset - both
// through the selector and through the index; the key rows themselves stay
// behind the index.
TYPED_TEST(KeyedStateBackendContractTest, extractKeyColumnReadsKeyValues) {
  auto backend = this->makeBackend();
  KeySelector selector(backend->keySpace(), {0});
  this->probeKeys(selector, {kCollisionKeyA, kCollisionKeyB, kCollisionKeyA});
  const auto distinct = selector.distinctKeys();
  ASSERT_EQ(2, distinct.size());
  const std::vector<vector_size_t> positions{0, 1};

  auto values = this->int64s({0, 0});
  selector.extractKeyColumn(distinct, positions, 0, 0, values);
  EXPECT_EQ(kCollisionKeyA, values->valueAt(0));
  EXPECT_EQ(kCollisionKeyB, values->valueAt(1));

  // Through the index, landing at offset 1 of a three-row result, with
  // the positions in reverse order.
  auto shifted = this->int64s({0, 0, 0});
  const std::vector<vector_size_t> reversed{1, 0};
  backend->keySpace().extractKeyColumn(distinct, reversed, 0, 1, shifted);
  EXPECT_EQ(0, shifted->valueAt(0));
  EXPECT_EQ(kCollisionKeyB, shifted->valueAt(1));
  EXPECT_EQ(kCollisionKeyA, shifted->valueAt(2));

  // A negative position writes null, as RowContainer::extractColumn does;
  // a position at or past the key count is refused rather than read as a
  // foreign row pointer.
  auto withNull = this->int64s({0, 0});
  const std::vector<vector_size_t> negative{0, -1};
  backend->keySpace().extractKeyColumn(distinct, negative, 0, 0, withNull);
  EXPECT_EQ(kCollisionKeyA, withNull->valueAt(0));
  EXPECT_TRUE(withNull->isNullAt(1));
  const std::vector<vector_size_t> pastEnd{0, 2};
  VELOX_ASSERT_THROW(
      backend->keySpace().extractKeyColumn(distinct, pastEnd, 0, 0, withNull),
      "past the end of the keys");
}

// The value family through the typed face: the typed state over the
// backend's erased storage, with Flink's read semantics - a miss is null -
// and a checkpoint round trip through both backends. A pointer-like null
// update removes the entry: nothing stored carries a null.
TYPED_TEST(KeyedStateBackendContractTest, valueStateRoundTrips) {
  auto backendA = this->makeBackend();
  KeySelector selectorA(backendA->keySpace(), {0});
  const auto keysA =
      this->probeKeys(selectorA, {kCollisionKeyA, kCollisionKeyB});
  auto stateA = this->sharedValueState(*backendA, "value");
  EXPECT_EQ(std::nullopt, stateA->value(keysA[0], this->ns));
  stateA->update(keysA[0], this->ns, std::make_shared<int64_t>(7));
  EXPECT_EQ(7, **stateA->value(keysA[0], this->ns));
  EXPECT_EQ(std::nullopt, stateA->value(keysA[1], this->ns));
  stateA->update(keysA[1], this->ns, std::make_shared<int64_t>(9));
  ASSERT_TRUE(stateA->value(keysA[1], this->ns).has_value());
  stateA->update(keysA[1], this->ns, nullptr);
  EXPECT_EQ(std::nullopt, stateA->value(keysA[1], this->ns));
  // A same-name state with another value type is refused at the registry.
  VELOX_ASSERT_THROW(
      (backendA->template getOrCreateValueState<VoidNamespace, int64_t>(
          ValueStateDescriptor<int64_t>(
              "value", this->int64Serializer(), this->pool()))),
      "incompatible value schema");
  const auto bytes = backendA->snapshotBytes();

  auto backendB = this->makeBackend();
  KeySelector selectorB(backendB->keySpace(), {0});
  auto stateB = this->sharedValueState(*backendB, "value");
  backendB->restoreBytes(bytes);
  const auto keysB =
      this->probeKeys(selectorB, {kCollisionKeyA, kCollisionKeyB});
  EXPECT_EQ(7, **stateB->value(keysB[0], this->ns));
  EXPECT_EQ(std::nullopt, stateB->value(keysB[1], this->ns));
  stateB->remove(keysB[0], this->ns);
  EXPECT_EQ(std::nullopt, stateB->value(keysB[0], this->ns));
}

// A scalar value state: a miss is nullopt and a stored zero is a value -
// the distinction the legacy pointer face could not make - and both
// survive a checkpoint.
TYPED_TEST(KeyedStateBackendContractTest, scalarValueStateTellsMissFromZero) {
  auto backendA = this->makeBackend();
  KeySelector selectorA(backendA->keySpace(), {0});
  const auto keysA =
      this->probeKeys(selectorA, {kCollisionKeyA, kCollisionKeyB});
  auto stateA =
      backendA->template getOrCreateValueState<VoidNamespace, int64_t>(
          ValueStateDescriptor<int64_t>(
              "count", this->int64Serializer(), this->pool()));
  EXPECT_EQ(std::nullopt, stateA->value(keysA[0], this->ns));
  stateA->update(keysA[0], this->ns, 0);
  stateA->update(keysA[1], this->ns, -1);
  ASSERT_TRUE(stateA->value(keysA[0], this->ns).has_value());
  EXPECT_EQ(0, *stateA->value(keysA[0], this->ns));
  EXPECT_EQ(-1, *stateA->value(keysA[1], this->ns));
  const auto bytes = backendA->snapshotBytes();

  auto backendB = this->makeBackend();
  KeySelector selectorB(backendB->keySpace(), {0});
  auto stateB =
      backendB->template getOrCreateValueState<VoidNamespace, int64_t>(
          ValueStateDescriptor<int64_t>(
              "count", this->int64Serializer(), this->pool()));
  backendB->restoreBytes(bytes);
  const auto keysB =
      this->probeKeys(selectorB, {kCollisionKeyA, kCollisionKeyB});
  ASSERT_TRUE(stateB->value(keysB[0], this->ns).has_value());
  EXPECT_EQ(0, *stateB->value(keysB[0], this->ns));
  EXPECT_EQ(-1, *stateB->value(keysB[1], this->ns));
  stateB->remove(keysB[1], this->ns);
  EXPECT_EQ(std::nullopt, stateB->value(keysB[1], this->ns));
}

// The list family: a missing list reads as empty, add appends, remove
// drops the list, and the elements round-trip through a checkpoint. A
// pointer-like null element is an element: stored as null, read as null.
TYPED_TEST(KeyedStateBackendContractTest, listStateRoundTrips) {
  auto backendA = this->makeBackend();
  KeySelector selectorA(backendA->keySpace(), {0});
  const auto keysA =
      this->probeKeys(selectorA, {kCollisionKeyA, kCollisionKeyB});
  auto stateA = backendA->template getOrCreateListState<VoidNamespace, int64_t>(
      ListStateDescriptor<int64_t>(
          "list", this->int64Serializer(), this->pool()));
  EXPECT_EQ(std::vector<int64_t>{}, stateA->get(keysA[0], this->ns));
  stateA->add(keysA[0], this->ns, 1);
  stateA->add(keysA[0], this->ns, 2);
  stateA->add(keysA[1], this->ns, 9);
  EXPECT_EQ((std::vector<int64_t>{1, 2}), stateA->get(keysA[0], this->ns));
  stateA->remove(keysA[1], this->ns);
  EXPECT_EQ(std::vector<int64_t>{}, stateA->get(keysA[1], this->ns));
  stateA->update(keysA[0], this->ns, {3, 4});
  stateA->add(keysA[0], this->ns, 5);
  EXPECT_EQ((std::vector<int64_t>{3, 4, 5}), stateA->get(keysA[0], this->ns));
  stateA->update(keysA[1], this->ns, {9});
  stateA->update(keysA[1], this->ns, {});
  EXPECT_EQ(std::vector<int64_t>{}, stateA->get(keysA[1], this->ns));
  auto nullsA = backendA->template getOrCreateListState<
      VoidNamespace,
      std::shared_ptr<int64_t>>(ListStateDescriptor<std::shared_ptr<int64_t>>(
      "nullable", this->sharedInt64Serializer(), this->pool()));
  nullsA->add(keysA[0], this->ns, std::make_shared<int64_t>(1));
  nullsA->add(keysA[0], this->ns, nullptr);
  nullsA->add(keysA[0], this->ns, std::make_shared<int64_t>(2));
  const auto bytes = backendA->snapshotBytes();

  auto backendB = this->makeBackend();
  KeySelector selectorB(backendB->keySpace(), {0});
  auto stateB = backendB->template getOrCreateListState<VoidNamespace, int64_t>(
      ListStateDescriptor<int64_t>(
          "list", this->int64Serializer(), this->pool()));
  auto nullsB = backendB->template getOrCreateListState<
      VoidNamespace,
      std::shared_ptr<int64_t>>(ListStateDescriptor<std::shared_ptr<int64_t>>(
      "nullable", this->sharedInt64Serializer(), this->pool()));
  backendB->restoreBytes(bytes);
  const auto keysB =
      this->probeKeys(selectorB, {kCollisionKeyA, kCollisionKeyB});
  EXPECT_EQ((std::vector<int64_t>{3, 4, 5}), stateB->get(keysB[0], this->ns));
  EXPECT_EQ(std::vector<int64_t>{}, stateB->get(keysB[1], this->ns));
  const auto nullable = nullsB->get(keysB[0], this->ns);
  ASSERT_EQ(3, nullable.size());
  EXPECT_EQ(1, *nullable[0]);
  EXPECT_EQ(nullptr, nullable[1].get());
  EXPECT_EQ(2, *nullable[2]);
}

// The map family: get misses (nullopt) on an absent user key, put
// overwrites, entries() is the ordered map, removing the last user entry
// drops the map, and the entries round-trip through a checkpoint in user
// key order. A pointer-like null user value is a present null: get returns
// an engaged optional holding null, entries() carries it.
TYPED_TEST(KeyedStateBackendContractTest, mapStateRoundTrips) {
  auto backendA = this->makeBackend();
  KeySelector selectorA(backendA->keySpace(), {0});
  const auto keysA =
      this->probeKeys(selectorA, {kCollisionKeyA, kCollisionKeyB});
  auto stateA =
      backendA->template getOrCreateMapState<VoidNamespace, int64_t, int64_t>(
          MapStateDescriptor<int64_t, int64_t>(
              "map",
              this->int64Serializer(),
              this->int64Serializer(),
              this->pool()));
  EXPECT_EQ(std::nullopt, stateA->get(keysA[0], this->ns, 10));
  stateA->put(keysA[0], this->ns, 20, 200);
  stateA->put(keysA[0], this->ns, 10, 100);
  stateA->put(keysA[0], this->ns, 10, 101);
  stateA->put(keysA[1], this->ns, 30, 300);
  EXPECT_EQ(101, *stateA->get(keysA[0], this->ns, 10));
  EXPECT_EQ(std::nullopt, stateA->get(keysA[0], this->ns, 30));
  EXPECT_EQ(
      (std::vector<std::pair<int64_t, int64_t>>{{10, 101}, {20, 200}}),
      entriesInOrder(stateA->entries(keysA[0], this->ns)));
  stateA->remove(keysA[0], this->ns, 20);
  stateA->remove(keysA[1], this->ns, 30);
  EXPECT_EQ(std::nullopt, stateA->get(keysA[1], this->ns, 30));
  auto nullsA = backendA->template getOrCreateMapState<
      VoidNamespace,
      int64_t,
      std::shared_ptr<int64_t>>(
      MapStateDescriptor<int64_t, std::shared_ptr<int64_t>>(
          "nullable",
          this->int64Serializer(),
          this->sharedInt64Serializer(),
          this->pool()));
  EXPECT_EQ(std::nullopt, nullsA->get(keysA[0], this->ns, 5));
  nullsA->put(keysA[0], this->ns, 5, nullptr);
  nullsA->put(keysA[0], this->ns, 6, std::make_shared<int64_t>(66));
  const auto bytes = backendA->snapshotBytes();

  auto backendB = this->makeBackend();
  KeySelector selectorB(backendB->keySpace(), {0});
  auto stateB =
      backendB->template getOrCreateMapState<VoidNamespace, int64_t, int64_t>(
          MapStateDescriptor<int64_t, int64_t>(
              "map",
              this->int64Serializer(),
              this->int64Serializer(),
              this->pool()));
  auto nullsB = backendB->template getOrCreateMapState<
      VoidNamespace,
      int64_t,
      std::shared_ptr<int64_t>>(
      MapStateDescriptor<int64_t, std::shared_ptr<int64_t>>(
          "nullable",
          this->int64Serializer(),
          this->sharedInt64Serializer(),
          this->pool()));
  backendB->restoreBytes(bytes);
  const auto keysB =
      this->probeKeys(selectorB, {kCollisionKeyA, kCollisionKeyB});
  EXPECT_EQ(
      (std::vector<std::pair<int64_t, int64_t>>{{10, 101}}),
      entriesInOrder(stateB->entries(keysB[0], this->ns)));
  EXPECT_TRUE(stateB->entries(keysB[1], this->ns).empty());
  // Present with a null value: engaged, holding null; absent: nullopt.
  const auto nullValue = nullsB->get(keysB[0], this->ns, 5);
  ASSERT_TRUE(nullValue.has_value());
  EXPECT_EQ(nullptr, nullValue->get());
  EXPECT_EQ(66, **nullsB->get(keysB[0], this->ns, 6));
  EXPECT_EQ(std::nullopt, nullsB->get(keysB[0], this->ns, 7));
  const auto entries = nullsB->entries(keysB[0], this->ns);
  ASSERT_EQ(2, entries.size());
  EXPECT_EQ(nullptr, entries.at(5).get());
  EXPECT_EQ(66, *entries.at(6));
}

using RocksDBStateContractTest =
    KeyedStateBackendContractTest<RocksDBKeyedStateBackend>;

TEST_F(RocksDBStateContractTest, rejectsLegacyValueState) {
  auto backend = makeRocksDBBackend(openRocksDB(), "op");
  StateDescriptor descriptor("value", "op", pool());
  VELOX_ASSERT_THROW(
      backend->getOrCreateValueState(descriptor),
      "Use the typed ValueState API with RocksDB");
}

TEST_F(RocksDBStateContractTest, mergesIntoMissingNamespace) {
  SumAggregate sum;
  auto backend = makeRocksDBBackend(openRocksDB(), "op");
  KeySelector selector(backend->keySpace(), {0});
  const auto keys = probeKeys(selector, {kCollisionKeyA});
  const auto& key = keys[0];
  const TagNamespace first(1);
  const TagNamespace second(2);
  const TagNamespace target(3);
  auto state =
      backend->getOrCreateAggregatingState<TagNamespace>(sum.descriptor(pool()));
  state->add(key, first, [&](char* row) { sum.add(row, one(7)); });
  state->add(key, second, [&](char* row) { sum.add(row, one(5)); });
  state->mergeNamespaces(key, target, {first, second, target, second});
  auto read = [&](char* row) { EXPECT_EQ(12, sum.valueOf(row, pool())); };
  EXPECT_FALSE(state->get(key, first, read));
  EXPECT_FALSE(state->get(key, second, read));
  EXPECT_TRUE(state->get(key, target, read));
  state->mergeNamespaces(key, target, {first, second});
  EXPECT_TRUE(state->get(key, target, read));
}

TEST_F(RocksDBStateContractTest, vectorValuePreservesTimestampPrecision) {
  auto backend = makeRocksDBBackend(openRocksDB(), "op");
  const Timestamp timestamp(1, 123456000);
  auto value = makeRowVector({makeFlatVector<Timestamp>({timestamp})});
  auto state = backend->getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<RowVectorPtr>(
          "value",
          std::make_shared<ComplexVectorSerializer<RowVectorPtr>>(
              value->type(), pool()),
          pool()));
  KeySelector selector(backend->keySpace(), {0});
  const auto key = probeKeys(selector, {kCollisionKeyA}).front();

  state->update(key, ns, value);
  const auto stored = state->value(key, ns);
  ASSERT_TRUE(stored.has_value());
  test::assertEqualVectors(value, *stored);
}

TEST_F(RocksDBStateContractTest, listAndMapPreserveNullVectorValues) {
  rocksdb::Options options;
  options.merge_operator = makeTestListMergeOperator();
  auto backend = makeRocksDBBackend(openRocksDB(options), "op");
  auto emptyRow = makeRowVector({makeFlatVector<int64_t>(0)});
  auto serializer = std::make_shared<ComplexVectorSerializer<RowVectorPtr>>(
      emptyRow->type(), pool());
  auto list = backend->getOrCreateListState<VoidNamespace>(
      ListStateDescriptor<RowVectorPtr>("list", serializer, pool()));
  auto map = backend->getOrCreateMapState<VoidNamespace>(
      MapStateDescriptor<int64_t, RowVectorPtr>(
          "map", int64Serializer(), serializer, pool()));
  KeySelector selector(backend->keySpace(), {0});
  const auto key = probeKeys(selector, {kCollisionKeyA}).front();

  list->update(key, ns, {nullptr, emptyRow});
  list->add(key, ns, nullptr);
  const auto values = list->get(key, ns);
  ASSERT_EQ(3, values.size());
  EXPECT_EQ(nullptr, values[0]);
  ASSERT_NE(nullptr, values[1]);
  test::assertEqualVectors(emptyRow, values[1]);
  EXPECT_EQ(nullptr, values[2]);

  map->put(key, ns, 1, nullptr);
  map->put(key, ns, 2, emptyRow);
  const auto nullValue = map->get(key, ns, 1);
  ASSERT_TRUE(nullValue.has_value());
  EXPECT_EQ(nullptr, *nullValue);
  EXPECT_EQ(std::nullopt, map->get(key, ns, 3));
  const auto entries = map->entries(key, ns);
  ASSERT_EQ(2, entries.size());
  EXPECT_EQ(nullptr, entries.at(1));
  ASSERT_NE(nullptr, entries.at(2));
  test::assertEqualVectors(emptyRow, entries.at(2));
}

TEST_F(RocksDBStateContractTest, accumulatorPreservesTimestampPrecision) {
  aggregate::prestosql::registerAllAggregateFunctions();
  auto function = exec::Aggregate::create(
      "arbitrary",
      core::AggregationNode::Step::kPartial,
      {TIMESTAMP()},
      TIMESTAMP(),
      core::QueryConfig({}));
  auto backend = makeRocksDBBackend(openRocksDB(), "op");
  AggregatingStateDescriptor descriptor(
      "acc",
      {function.get()},
      {exec::Accumulator(function.get(), TIMESTAMP())},
      [&](char** rows, size_t count) {
        std::vector<vector_size_t> indices(count);
        std::iota(indices.begin(), indices.end(), 0);
        function->initializeNewGroups(rows, {indices.data(), indices.size()});
      },
      [&](char* row, const std::vector<VectorPtr>& columns) {
        function->addSingleGroupIntermediateResults(
            row, SelectivityVector(1), columns, false);
      },
      pool());
  auto state = aggState(*backend, descriptor);
  KeySelector selector(backend->keySpace(), {0});
  const auto key = probeKeys(selector, {kCollisionKeyA}).front();
  const Timestamp timestamp(1, 123456000);
  auto input = makeFlatVector<Timestamp>({timestamp});

  state->add(key, ns, [&](char* row) {
    function->addSingleGroupRawInput(row, SelectivityVector(1), {input}, false);
  });
  ASSERT_TRUE(state->get(key, ns, [&](char* row) {
    auto output = BaseVector::create(TIMESTAMP(), 1, pool());
    function->extractAccumulators(&row, 1, &output);
    test::assertEqualVectors(input, output);
  }));
}

TEST_F(RocksDBStateContractTest, aggregatingPointAddWritesBeforeCommit) {
  auto& db = openRocksDB();
  SumAggregate sum;
  auto backend = makeRocksDBBackend(db, "op");
  KeySelector selector(backend->keySpace(), {0});
  const auto keys = probeKeys(selector, {kCollisionKeyA});
  auto state = aggState(*backend, sum.descriptor(pool()));
  EXPECT_EQ(
      "presto-lossless:presto-agg:(BIGINT)",
      backend->registry().find("acc")->metadata().valueSchemaId);

  SumAggregate readerSum;
  auto reader = makeRocksDBBackend(db, "op");
  KeySelector readerSelector(reader->keySpace(), {0});
  const auto readerKeys = probeKeys(readerSelector, {kCollisionKeyA});
  auto readState = aggState(*reader, readerSum.descriptor(pool()));
  int64_t result = 0;
  auto read = [&](char* row) { result = readerSum.valueOf(row, pool()); };
  EXPECT_FALSE(readState->get(readerKeys[0], ns, read));
  EXPECT_EQ(0, readerSum.initCount);

  state->add(keys[0], ns, [&](char* row) { sum.add(row, one(7)); });
  ASSERT_TRUE(readState->get(readerKeys[0], ns, read));
  EXPECT_EQ(7, result);
  sum.add(state->row(keys[0], ns), one(5));
  VELOX_ASSERT_THROW(
      state->add(
          keys[0],
          ns,
          [&](char* row) {
            sum.add(row, one(99));
            VELOX_FAIL("update failed");
          }),
      "update failed");
  EXPECT_EQ(12, sum.valueOf(state->row(keys[0], ns), pool()));
  ASSERT_TRUE(readState->get(readerKeys[0], ns, read));
  EXPECT_EQ(7, result);

  state->add(keys[0], ns, [&](char* row) { sum.add(row, one(6)); });
  ASSERT_TRUE(readState->get(readerKeys[0], ns, read));
  EXPECT_EQ(18, result);
  backend->commit();
  ASSERT_TRUE(readState->get(readerKeys[0], ns, read));
  EXPECT_EQ(18, result);
}

TEST_F(RocksDBStateContractTest, equalNamespacesUseTheSameRocksDBEntry) {
  auto backend = makeRocksDBBackend(openRocksDB(), "op");
  auto value = backend->getOrCreateValueState<TagNamespace>(
      ValueStateDescriptor<int64_t>("value", int64Serializer(), pool()));
  KeySelector selector(backend->keySpace(), {0});
  const auto key = probeKeys(selector, {kCollisionKeyA}).front();
  const TagNamespace first(7, 1);
  const TagNamespace alias(7, 2);
  ASSERT_TRUE(first.equals(alias));

  value->update(key, first, 11);
  EXPECT_EQ(11, value->value(key, alias));
  value->remove(key, alias);
  EXPECT_EQ(std::nullopt, value->value(key, first));
}

TEST_F(RocksDBStateContractTest, rejectsNamespaceKeySchemaChange) {
  class OtherKeySchema : public TagNamespaceSerializer {
   public:
    std::string keyEqualitySchemaId() const override {
      return "test-tag-only-v2";
    }
  };

  auto backend = makeRocksDBBackend(openRocksDB(), "op");
  const ValueStateDescriptor<int64_t> descriptor(
      "value", int64Serializer(), pool());
  backend->getOrCreateValueState<TagNamespace>(descriptor);
  VELOX_ASSERT_THROW(
      backend->getOrCreateValueStateStorage(
          descriptor,
          int64Serializer(),
          std::make_shared<TypedNamespaceSerializer<TagNamespace>>(
              std::make_shared<OtherKeySchema>())),
      "incompatible namespace key schema");
}

TEST_F(RocksDBStateContractTest, mergesEquivalentNamespacesOnce) {
  SumAggregate sum;
  auto backend = makeRocksDBBackend(openRocksDB(), "op");
  auto state = backend->getOrCreateAggregatingState<TagNamespace>(
      sum.descriptor(pool()));
  KeySelector selector(backend->keySpace(), {0});
  const auto key = probeKeys(selector, {kCollisionKeyA}).front();
  const TagNamespace first(7, 1);
  const TagNamespace alias(7, 2);
  const TagNamespace target(9);
  ASSERT_TRUE(first.equals(alias));
  state->add(key, first, [&](char* row) { sum.add(row, one(7)); });
  state->mergeNamespaces(key, target, {first, alias});
  EXPECT_TRUE(state->get(
      key, target, [&](char* row) { EXPECT_EQ(7, sum.valueOf(row, pool())); }));
}

TEST_F(RocksDBStateContractTest, aggregatingMergeNamespacesWritesAndDeletes) {
  auto& db = openRocksDB();
  SumAggregate sum;
  auto backend = makeRocksDBBackend(db, "op");
  KeySelector selector(backend->keySpace(), {0});
  const auto keys = probeKeys(selector, {kCollisionKeyA, kCollisionKeyB});
  const auto& key = keys[0];
  auto state = backend->getOrCreateAggregatingState<TagNamespace>(
      sum.descriptor(pool(), true));
  const TagNamespace first(1);
  const TagNamespace second(2);
  const TagNamespace target(3);
  const TagNamespace missing(4);
  char* staged = state->row(key, first);
  sum.add(staged, one(10));
  state->writeOperatorColumn(staged, 0, -1);
  state->add(key, second, [&](char* row) {
    sum.add(row, one(20));
    state->writeOperatorColumn(row, 0, 2);
  });
  state->add(key, target, [&](char* row) {
    sum.add(row, one(30));
    state->writeOperatorColumn(row, 0, 3);
  });
  state->add(keys[1], second, [&](char* row) { sum.add(row, one(40)); });

  const std::vector<TagNamespace> sources{first, missing, second, first};
  VELOX_ASSERT_THROW(
      state->mergeNamespaces(key, target, sources), "column merge function");
  EXPECT_TRUE(state->get(
      key, first, [&](char* row) { EXPECT_EQ(10, sum.valueOf(row, pool())); }));
  EXPECT_TRUE(state->get(
      key, second, [&](char* row) { EXPECT_EQ(20, sum.valueOf(row, pool())); }));
  EXPECT_TRUE(state->get(
      key, target, [&](char* row) { EXPECT_EQ(30, sum.valueOf(row, pool())); }));
  state->mergeNamespaces(
      key, target, sources, [](int32_t, int64_t left, int64_t right) {
        return left * 10 + right;
      });

  SumAggregate readerSum;
  auto reader = makeRocksDBBackend(db, "op");
  KeySelector readerSelector(reader->keySpace(), {0});
  const auto readerKeys =
      probeKeys(readerSelector, {kCollisionKeyA, kCollisionKeyB});
  auto readState = reader->getOrCreateAggregatingState<TagNamespace>(
      readerSum.descriptor(pool(), true));
  int64_t result = 0;
  auto read = [&](char* row) { result = readerSum.valueOf(row, pool()); };
  ASSERT_TRUE(readState->get(readerKeys[0], target, [&](char* row) {
    read(row);
    EXPECT_EQ(-77, readState->readOperatorColumn(row, 0));
  }));
  EXPECT_EQ(60, result);
  EXPECT_FALSE(readState->get(readerKeys[0], first, read));
  EXPECT_FALSE(readState->get(readerKeys[0], second, read));
  EXPECT_FALSE(readState->get(readerKeys[0], missing, read));
  ASSERT_TRUE(readState->get(readerKeys[1], second, read));
  EXPECT_EQ(40, result);
  backend->commit();
  EXPECT_FALSE(readState->get(readerKeys[0], first, read));
  EXPECT_FALSE(readState->get(readerKeys[0], second, read));
  state->mergeNamespaces(key, missing, {target});
  EXPECT_FALSE(readState->get(readerKeys[0], target, read));
  EXPECT_TRUE(readState->get(readerKeys[0], missing, [&](char* row) {
    EXPECT_EQ(60, readerSum.valueOf(row, pool()));
    EXPECT_EQ(-77, readState->readOperatorColumn(row, 0));
  }));
}

TEST_F(RocksDBStateContractTest, aggregatingRowsRetryAfterFailedLoad) {
  auto backend = makeRocksDBBackend(openRocksDB(), "op");
  SumAggregate sum;
  const auto base = sum.descriptor(pool());
  bool failLoad = true;
  AggregatingStateDescriptor descriptor(
      "acc",
      base.aggregates(),
      base.accumulators(),
      base.initializeRows(),
      [&](char* row, const std::vector<VectorPtr>& columns) {
        VELOX_CHECK(!failLoad, "injected load failure");
        base.mergeRow()(row, columns);
      },
      pool());
  auto state = aggState(*backend, descriptor);
  KeySelector selector(backend->keySpace(), {0});
  const auto key = probeKeys(selector, {kCollisionKeyA}).front();
  state->add(key, ns, [&](char* row) { sum.add(row, one(7)); });
  VELOX_ASSERT_THROW(state->row(key, ns), "injected load failure");
  failLoad = false;
  EXPECT_EQ(7, sum.valueOf(state->row(key, ns), pool()));
}

TEST_F(RocksDBStateContractTest, writesOnlyTheOperatorColumnsNullFlag) {
  auto backend = makeRocksDBBackend(openRocksDB(), "op");
  SumAggregate sum;
  auto descriptor = sum.descriptor(pool());
  descriptor.setOperatorColumns({BIGINT(), BIGINT()}, {1, 2});
  exec::RowContainer layout(
      std::vector<TypePtr>{},
      true,
      descriptor.accumulators(),
      descriptor.operatorColumnTypes(),
      false,
      false,
      false,
      false,
      pool());
  const auto first = layout.columnAt(1);
  const auto second = layout.columnAt(2);
  ASSERT_EQ(first.nullByte(), second.nullByte());

  auto state = aggState(*backend, descriptor);
  KeySelector selector(backend->keySpace(), {0});
  const auto key = probeKeys(selector, {kCollisionKeyA}).front();
  auto* row = state->row(key, ns);
  auto& flags = reinterpret_cast<uint8_t*>(row)[first.nullByte()];
  const auto saved = flags;
  flags |= first.nullMask() | second.nullMask();
  state->writeOperatorColumn(row, 0, 42);
  EXPECT_EQ(0, flags & first.nullMask());
  EXPECT_EQ(second.nullMask(), flags & second.nullMask());
  EXPECT_EQ(42, state->readOperatorColumn(row, 0));
  EXPECT_EQ(2, state->readOperatorColumn(row, 1));
  flags = saved;
}

TEST_F(RocksDBStateContractTest, mapPointOperationsTouchOnlyOneEntry) {
  class CountingSerializer : public ValueSerializer<int64_t> {
   public:
    std::string serialize(const int64_t& value) override {
      ++writes;
      return ValueSerializer<int64_t>::serialize(value);
    }

    int64_t deserialize(std::string_view bytes) override {
      ++reads;
      return ValueSerializer<int64_t>::deserialize(bytes);
    }

    size_t writes{0};
    size_t reads{0};
  };

  auto& db = openRocksDB();
  auto backend = makeRocksDBBackend(db, "op");
  auto values = std::make_shared<CountingSerializer>();
  const MapStateDescriptor<int64_t, int64_t> descriptor(
      "map", int64Serializer(), values, pool());
  auto state = backend->getOrCreateMapState<TagNamespace, int64_t, int64_t>(
      descriptor);
  KeySelector selector(backend->keySpace(), {0});
  const auto keys = probeKeys(selector, {kCollisionKeyA, kCollisionKeyB});
  const TagNamespace first(1);
  const TagNamespace second(2);
  state->put(keys[0], first, 256, 1);
  state->put(keys[0], first, 1, 2);
  state->put(keys[0], second, 256, 3);
  state->put(keys[1], first, 256, 4);
  state->put(keys[0], first, 256, 5);
  EXPECT_EQ(5, values->writes);
  EXPECT_EQ(0, values->reads);

  EXPECT_EQ(5, state->get(keys[0], first, 256));
  EXPECT_EQ(std::nullopt, state->get(keys[0], first, 2));
  state->remove(keys[0], first, 1);
  EXPECT_EQ(1, values->reads);
  EXPECT_EQ(5, values->writes);
  EXPECT_EQ(std::nullopt, state->get(keys[0], first, 1));
  EXPECT_EQ(
      (std::vector<std::pair<int64_t, int64_t>>{{256, 5}}),
      entriesInOrder(state->entries(keys[0], first)));
  EXPECT_EQ(
      (std::vector<std::pair<int64_t, int64_t>>{{256, 3}}),
      entriesInOrder(state->entries(keys[0], second)));
  EXPECT_EQ(
      (std::vector<std::pair<int64_t, int64_t>>{{256, 4}}),
      entriesInOrder(state->entries(keys[1], first)));
}

TEST_F(RocksDBStateContractTest, mapPointOperationsUseSerializerKeyEquality) {
  auto& db = openRocksDB();
  class AbsoluteValueKeySerializer : public ValueSerializer<int64_t> {
   public:
    bool lessTypeErased(
        const std::shared_ptr<const void>& left,
        const std::shared_ptr<const void>& right) override {
      return std::abs(restoreTypeRef<int64_t>(left)) <
          std::abs(restoreTypeRef<int64_t>(right));
    }

    std::string keyEqualitySchemaId() const override {
      return "absolute-value-order-v1";
    }
  };
  const MapStateDescriptor<int64_t, int64_t> ordinary(
      "map", int64Serializer(), int64Serializer(), pool());
  {
    auto writer = makeRocksDBBackend(db, "op");
    auto state = writer->getOrCreateMapState<VoidNamespace>(ordinary);
    KeySelector selector(writer->keySpace(), {0});
    const auto key = probeKeys(selector, {kCollisionKeyA}).front();
    state->put(key, ns, 7, 11);
    state->put(key, ns, -7, 12);
  }
  const MapStateDescriptor<int64_t, int64_t> absolute(
      "map",
      std::make_shared<AbsoluteValueKeySerializer>(),
      int64Serializer(),
      pool());
  auto reopened = makeRocksDBBackend(db, "op");
  VELOX_ASSERT_THROW(
      reopened->getOrCreateMapState<VoidNamespace>(absolute),
      "Incompatible RocksDB schema for state 'map'");

  auto backend = makeRocksDBBackend(db, "other-op");
  auto state = backend->getOrCreateMapState<VoidNamespace>(absolute);
  VELOX_ASSERT_THROW(
      backend->getOrCreateMapState<VoidNamespace>(ordinary),
      "incompatible map key equality schema");
  KeySelector selector(backend->keySpace(), {0});
  const auto key = probeKeys(selector, {kCollisionKeyA}).front();
  state->put(key, ns, 7, 9);
  EXPECT_EQ(9, state->get(key, ns, -7));
  state->put(key, ns, -7, 10);
  EXPECT_EQ(
      (std::vector<std::pair<int64_t, int64_t>>{{7, 10}}),
      entriesInOrder(state->entries(key, ns)));
  state->remove(key, ns, -7);
  EXPECT_EQ(std::nullopt, state->get(key, ns, 7));
}

TEST_F(RocksDBStateContractTest, mapEntriesUseCustomKeyEquality) {
  class SignedZeroSerializer final : public ValueSerializer<double> {
   public:
    std::string keyEqualitySchemaId() const override {
      return "signed-zero-order-v1";
    }

    bool lessTypeErased(
        const std::shared_ptr<const void>& left,
        const std::shared_ptr<const void>& right) override {
      const auto a = restoreTypeRef<double>(left);
      const auto b = restoreTypeRef<double>(right);
      if (a == 0 && b == 0) {
        return std::signbit(a) && !std::signbit(b);
      }
      return ValueSerializer<double>::lessTypeErased(left, right);
    }
  };
  auto backend = makeRocksDBBackend(openRocksDB(), "op");
  auto state = backend->getOrCreateMapState<VoidNamespace>(
      MapStateDescriptor<double, int64_t>(
          "map",
          std::make_shared<SignedZeroSerializer>(),
          int64Serializer(),
          pool()));
  KeySelector selector(backend->keySpace(), {0});
  const auto key = probeKeys(selector, {kCollisionKeyA}).front();
  state->put(key, ns, -0.0, 10);
  state->put(key, ns, 0.0, 20);
  EXPECT_EQ(10, state->get(key, ns, -0.0));
  EXPECT_EQ(20, state->get(key, ns, 0.0));
  const auto entries = state->entries(key, ns);
  ASSERT_EQ(2, entries.size());
  EXPECT_EQ(10, entries.at(-0.0));
  EXPECT_EQ(20, entries.at(0.0));
}

TEST_F(RocksDBStateContractTest, mapEntriesDecodeCanonicalKeyEncoding) {
  class BigEndianCanonicalSerializer final : public ValueSerializer<int64_t> {
   public:
    bool hasCanonicalKeyEncoding() const override {
      return true;
    }

    std::string keyEqualitySchemaId() const override {
      return "big-endian-value-order-v1";
    }

    std::string serializeCanonicalKey(
        const std::shared_ptr<const void>& key) override {
      const auto value = static_cast<uint64_t>(restoreTypeRef<int64_t>(key));
      std::string bytes;
      bytes.reserve(sizeof(value));
      for (int shift = 56; shift >= 0; shift -= 8) {
        bytes.push_back(static_cast<char>(value >> shift));
      }
      return bytes;
    }

    std::shared_ptr<const void> deserializeCanonicalKey(
        std::string_view bytes) override {
      VELOX_CHECK_EQ(bytes.size(), sizeof(uint64_t));
      uint64_t value = 0;
      for (const auto byte : bytes) {
        value = (value << 8) | static_cast<uint8_t>(byte);
      }
      return eraseType<int64_t>(static_cast<int64_t>(value));
    }
  };

  auto backend = makeRocksDBBackend(openRocksDB(), "op");
  auto state = backend->getOrCreateMapState<VoidNamespace>(
      MapStateDescriptor<int64_t, int64_t>(
          "map",
          std::make_shared<BigEndianCanonicalSerializer>(),
          int64Serializer(),
          pool()));
  KeySelector selector(backend->keySpace(), {0});
  const auto key = probeKeys(selector, {kCollisionKeyA}).front();
  const int64_t userKey = 0x0102030405060708LL;
  state->put(key, ns, userKey, 42);

  EXPECT_EQ(42, state->get(key, ns, userKey));
  EXPECT_EQ(
      (std::vector<std::pair<int64_t, int64_t>>{{userKey, 42}}),
      entriesInOrder(state->entries(key, ns)));
}

TEST_F(RocksDBStateContractTest, rejectsKeyTypesWithCustomComparison) {
  VELOX_ASSERT_THROW(
      (RocksDBStateKeySpace(
          {TIMESTAMP_WITH_TIME_ZONE()}, kMaxParallelism, pool())),
      "requires a key encoding that preserves its custom equality");
}

TEST_F(RocksDBStateContractTest, mapFloatingPointKeysDistinguishNaNAndNumbers) {
  auto backend = makeRocksDBBackend(openRocksDB(), "op");
  auto state = backend->getOrCreateMapState<VoidNamespace>(
      MapStateDescriptor<double, int64_t>(
          "map",
          std::make_shared<ValueSerializer<double>>(),
          int64Serializer(),
          pool()));
  KeySelector selector(backend->keySpace(), {0});
  const auto key = probeKeys(selector, {kCollisionKeyA}).front();
  const auto nan = std::numeric_limits<double>::quiet_NaN();
  state->put(key, ns, 1.0, 10);
  state->put(key, ns, nan, 20);
  state->put(key, ns, -nan, 30);
  state->put(key, ns, -0.0, 40);
  state->put(key, ns, 0.0, 50);
  EXPECT_EQ(10, state->get(key, ns, 1.0));
  EXPECT_EQ(30, state->get(key, ns, nan));
  EXPECT_EQ(50, state->get(key, ns, -0.0));
  const auto entries = state->entries(key, ns);
  EXPECT_EQ(3, entries.size());
  EXPECT_EQ(30, entries.at(nan));
  state->remove(key, ns, -nan);
  EXPECT_EQ(10, state->get(key, ns, 1.0));
  EXPECT_EQ(std::nullopt, state->get(key, ns, nan));
}

TEST_F(
    RocksDBStateContractTest,
    rejectsConflictingLiveSchemasBeforeFirstWrite) {
  auto& db = openRocksDB();
  auto writer = makeRocksDBBackend(db, "op");
  auto reader = makeRocksDBBackend(db, "op");
  const ValueStateDescriptor<int64_t> descriptor(
      "value", int64Serializer(), pool());
  auto first = writer->getOrCreateValueState<VoidNamespace>(descriptor);
  VELOX_ASSERT_THROW(
      reader->getOrCreateValueState<VoidNamespace>(ValueStateDescriptor<double>(
          "value", std::make_shared<ValueSerializer<double>>(), pool())),
      "Incompatible RocksDB schema for state 'value' already open");
  auto second = reader->getOrCreateValueState<VoidNamespace>(descriptor);
  KeySelector writerSelector(writer->keySpace(), {0});
  KeySelector readerSelector(reader->keySpace(), {0});
  first->update(probeKeys(writerSelector, {1}).front(), ns, 7);
  EXPECT_EQ(7, second->value(probeKeys(readerSelector, {1}).front(), ns));
}

TEST_F(RocksDBStateContractTest, probesEncodedKeysIndependentlyPerSelector) {
  const std::vector<TypePtr> types{BIGINT(), VARCHAR()};
  RocksDBStateKeySpace rocks(types, kMaxParallelism, pool());
  HeapKeyedStateBackend heap(
      types, kMaxParallelism, 0, kMaxParallelism, pool());
  const std::string label = "a non-inline key column";
  auto input = makeRowVector(
      {wrapInDictionary(
           makeIndices(std::vector<vector_size_t>{2, 0, 1, 0}),
           makeNullableFlatVector<int64_t>(
               {kCollisionKeyA, kCollisionKeyB, std::nullopt})),
       makeConstant(variant(label), 4)});
  KeySelector rocksSelector(rocks, {0, 1});
  KeySelector heapSelector(heap.keySpace(), {0, 1});
  rocksSelector.probe(input);
  heapSelector.probe(input);
  EXPECT_EQ(3, rocksSelector.distinctKeys().size());
  EXPECT_EQ(rocksSelector.distinctOf()[1], rocksSelector.distinctOf()[3]);
  EXPECT_NE(rocksSelector.distinctOf()[1], rocksSelector.distinctOf()[2]);
  const auto keys = rocksSelector.keys();
  const auto serializer = rocks.keySerializer();
  const auto expectedSerializer = heap.keySpace().keySerializer();
  for (size_t i = 0; i < keys.size(); ++i) {
    EXPECT_EQ(heapSelector.keys()[i].hash(), keys[i].hash());
    EXPECT_EQ(heapSelector.keys()[i].keyGroup(), keys[i].keyGroup());
    EXPECT_EQ(
        expectedSerializer->serialize(heapSelector.keys()[i]),
        serializer->serialize(keys[i]));
  }

  KeySelector other(rocks, {0, 1});
  other.probe(makeRowVector(
      {makeFlatVector<int64_t>({kCollisionKeyB, kCollisionKeyA}),
       makeConstant(variant(label), 2)}));
  EXPECT_EQ(keys[1], other.keys()[1]);
  const auto roundTripped =
      serializer->deserialize(serializer->serialize(keys[1]));
  EXPECT_EQ(keys[1], roundTripped);
  EXPECT_EQ(keys[1].keyGroup(), roundTripped.keyGroup());

  const std::vector<vector_size_t> rows{2, 0, -1, 1};
  auto result = BaseVector::create(BIGINT(), rows.size() + 1, pool());
  rocks.extractKeyColumn(keys, {rows.data(), rows.size()}, 0, 1, result);
  EXPECT_EQ(kCollisionKeyB, result->asFlatVector<int64_t>()->valueAt(1));
  EXPECT_TRUE(result->isNullAt(2));
  EXPECT_TRUE(result->isNullAt(3));
  EXPECT_EQ(kCollisionKeyA, result->asFlatVector<int64_t>()->valueAt(4));
  auto strings = BaseVector::create(VARCHAR(), rows.size(), pool());
  rocks.extractKeyColumn(keys, {rows.data(), rows.size()}, 1, 0, strings);
  EXPECT_EQ(StringView(label), strings->asFlatVector<StringView>()->valueAt(0));
  EXPECT_TRUE(strings->isNullAt(2));
}

TEST_F(RocksDBStateContractTest, globalKeyUsesGroupZero) {
  RocksDBStateKeySpace rocks({}, kMaxParallelism, pool());
  ProbeResult probe;
  rocks.probe(3, {}, probe);
  ASSERT_EQ(1, probe.distinctKeys.size());
  EXPECT_EQ((std::vector<vector_size_t>{0, 0, 0}), probe.distinctOf);
  const auto key = probe.distinctKeys.front();
  EXPECT_FALSE(key.empty());
  EXPECT_EQ(0, key.keyGroup());
  EXPECT_TRUE(rocks.keyBytes(key).empty());
  EXPECT_EQ(key, rocks.keySerializer()->deserialize(""));
  rocks.probe(0, {}, probe);
  EXPECT_TRUE(probe.distinctKeys.empty());
}

TEST_F(RocksDBStateContractTest, sharedColumnFamilyAndKeyGroupIsolation) {
  auto& db = openRocksDB();
  auto backend = makeRocksDBBackend(db, "op");
  KeySelector selector(backend->keySpace(), {0});
  auto keys = probeKeys(selector, {kCollisionKeyA, kCollisionKeyB});
  ASSERT_NE(keys[0].keyGroup(), keys[1].keyGroup());
  const auto group = keys[0].keyGroup();
  const auto descriptor =
      ValueStateDescriptor<int64_t>("count", int64Serializer(), pool());
  auto state =
      backend->getOrCreateValueState<TagNamespace, int64_t>(descriptor);
  auto otherState = sharedValueState(*backend, "value");
  auto otherOperator = makeRocksDBBackend(db, "other-op");
  KeySelector otherSelector(otherOperator->keySpace(), {0});
  const auto otherKeys = probeKeys(otherSelector, {kCollisionKeyA});
  auto otherOperatorState =
      otherOperator->getOrCreateValueState<TagNamespace, int64_t>(descriptor);

  state->update(keys[0], TagNamespace(1), 7);
  state->update(keys[0], TagNamespace(2), 8);
  state->update(keys[1], TagNamespace(1), 9);
  otherState->update(keys[0], ns, std::make_shared<int64_t>(10));
  otherOperatorState->update(otherKeys[0], TagNamespace(1), 11);
  backend->commit();
  backend->reclaim();

  auto shard = makeRocksDBBackend(db, "op", group, 1);
  auto shardState =
      shard->getOrCreateValueState<TagNamespace, int64_t>(descriptor);
  KeySelector shardSelector(shard->keySpace(), {0});
  const auto shardKeys =
      probeKeys(shardSelector, {kCollisionKeyA, kCollisionKeyB});
  EXPECT_EQ(7, shardState->value(shardKeys[0], TagNamespace(1)));
  EXPECT_EQ(8, shardState->value(shardKeys[0], TagNamespace(2)));
  VELOX_ASSERT_THROW(
      shardState->value(shardKeys[1], TagNamespace(1)),
      "outside this backend's range");
  shardState->clear();

  keys = probeKeys(selector, {kCollisionKeyA, kCollisionKeyB});
  EXPECT_EQ(std::nullopt, state->value(keys[0], TagNamespace(1)));
  EXPECT_EQ(std::nullopt, state->value(keys[0], TagNamespace(2)));
  EXPECT_EQ(9, state->value(keys[1], TagNamespace(1)));
  EXPECT_EQ(10, **otherState->value(keys[0], ns));
  EXPECT_EQ(11, otherOperatorState->value(otherKeys[0], TagNamespace(1)));
}

TEST_F(RocksDBStateContractTest, floatingPointKeysAcrossBatches) {
  auto backend =
      makeRocksDBBackend(openRocksDB(), "op", 0, kMaxParallelism, DOUBLE());
  auto state = backend->getOrCreateValueState<VoidNamespace, int64_t>(
      ValueStateDescriptor<int64_t>("count", int64Serializer(), pool()));
  KeySelector selector(backend->keySpace(), {0});
  selector.probe(
      makeRowVector({makeFlatVector<double>({-0.0, std::nan("1")})}));
  state->update(selector.keys()[0], ns, 7);
  state->update(selector.keys()[1], ns, 9);
  backend->reclaim();

  selector.probe(makeRowVector({makeFlatVector<double>({0.0, std::nan("2")})}));
  EXPECT_EQ(7, state->value(selector.keys()[0], ns));
  EXPECT_EQ(9, state->value(selector.keys()[1], ns));
}

TEST_F(RocksDBStateContractTest, encodesTwoByteFlinkKeyGroupPrefix) {
  constexpr uint32_t kParallelism = 1024;
  auto& db = openRocksDB();
  auto backend = makeRocksDBBackend(
      db, "op", 0, kParallelism, BIGINT(), nullptr, kParallelism);
  auto state = sharedValueState(*backend, "value");
  KeySelector selector(backend->keySpace(), {0});
  const auto keys = probeKeys(selector, {kCollisionKeyA, kCollisionKeyB});
  for (const auto& key : keys) {
    state->update(key, ns, std::make_shared<int64_t>(7));
  }
  std::unique_ptr<rocksdb::Iterator> entries(db.NewIterator({}));
  entries->SeekToFirst();
  ASSERT_TRUE(entries->Valid());
  const auto group = std::min(keys[0].keyGroup(), keys[1].keyGroup());
  EXPECT_EQ(group >> 8, static_cast<uint8_t>(entries->key()[0]));
  EXPECT_EQ(group & 0xff, static_cast<uint8_t>(entries->key()[1]));
}

TEST_F(RocksDBStateContractTest, listAppendSerializesOnlyNewElements) {
  class CountingSerializer : public ValueSerializer<int64_t> {
   public:
    std::string serialize(const int64_t& value) override {
      ++serialized;
      return ValueSerializer<int64_t>::serialize(value);
    }

    int64_t deserialize(std::string_view bytes) override {
      ++deserialized;
      return ValueSerializer<int64_t>::deserialize(bytes);
    }

    size_t serialized{0};
    size_t deserialized{0};
  };

  rocksdb::Options options;
  options.merge_operator = makeTestListMergeOperator();
  auto backend = makeRocksDBBackend(openRocksDB(options), "op");
  const auto serializer = std::make_shared<CountingSerializer>();
  const ListStateDescriptor<int64_t> descriptor("list", serializer, pool());
  auto state = backend->getOrCreateListState<TagNamespace, int64_t>(descriptor);
  KeySelector selector(backend->keySpace(), {0});
  const auto keys = probeKeys(selector, {kCollisionKeyA});
  const auto& key = keys[0];
  const TagNamespace first(1);
  const TagNamespace second(2);
  state->update(key, first, {1, 44, 3});
  serializer->serialized = 0;
  state->add(key, first, 4);
  state->add(key, first, 5);
  state->add(key, second, 6);
  EXPECT_EQ(3, serializer->serialized);
  EXPECT_EQ(0, serializer->deserialized);
  EXPECT_EQ((std::vector<int64_t>{1, 44, 3, 4, 5}), state->get(key, first));
  EXPECT_EQ((std::vector<int64_t>{6}), state->get(key, second));

  state->add(key, first, 7);
  state->update(key, first, {8, 9});
  EXPECT_EQ((std::vector<int64_t>{8, 9}), state->get(key, first));
  state->add(key, first, 10);
  state->update(key, first, {});
  EXPECT_TRUE(state->get(key, first).empty());
  state->add(key, first, 11);
  EXPECT_EQ((std::vector<int64_t>{11}), state->get(key, first));
  EXPECT_EQ((std::vector<int64_t>{6}), state->get(key, second));
}

TEST_F(RocksDBStateContractTest, listRequiresFlinkMergeOperator) {
  auto backend = makeRocksDBBackend(openRocksDB(), "op");
  const auto descriptor =
      ListStateDescriptor<int64_t>("list", int64Serializer(), pool());
  VELOX_ASSERT_THROW(
      (backend->getOrCreateListState<VoidNamespace, int64_t>(descriptor)),
      "requires Flink's stringappendtest merge operator");
}

TEST_F(RocksDBStateContractTest, listStatePreservesStoredBytes) {
  rocksdb::Options options;
  options.merge_operator = makeTestListMergeOperator();
  auto& db = openRocksDB(options);
  auto backend = makeRocksDBBackend(db, "op");
  const ListStateDescriptor<int64_t> descriptor(
      "list", int64Serializer(), pool());
  KeySelector selector(backend->keySpace(), {0});
  const auto key = probeKeys(selector, {7}).front();

  // The v1 key suffix contains the operator and state names, the entry
  // format byte, an empty namespace, and one non-null BIGINT key column.
  constexpr char kKeySuffix[] =
      "velox-keyed-state-v1"
      "\x02\0\0\0"
      "op"
      "\x04\0\0\0"
      "list"
      "\0\0\0\0\0"
      "\x0d\0\0\0\x09\0\0\0\x01\x07\0\0\0\0\0\0\0";
  std::string storedKey(1, static_cast<char>(key.keyGroup()));
  storedKey.append(kKeySuffix, sizeof(kKeySuffix) - 1);
  // Each segment contains a count and one length-prefixed BIGINT.
  constexpr char kFirstSegment[] = "\x01\0\0\0\x08\0\0\0\x0b\0\0\0\0\0\0\0";
  constexpr char kSecondSegment[] = "\x01\0\0\0\x08\0\0\0\x0d\0\0\0\0\0\0\0";
  const std::string firstSegment(kFirstSegment, sizeof(kFirstSegment) - 1);
  const std::string secondSegment(kSecondSegment, sizeof(kSecondSegment) - 1);
  ASSERT_TRUE(db.Put({}, storedKey, firstSegment).ok());
  VELOX_ASSERT_THROW(
      (backend->getOrCreateListState<VoidNamespace, int64_t>(descriptor)),
      "Missing RocksDB schema for existing state 'list'");
  ASSERT_TRUE(db.Delete({}, storedKey).ok());

  auto list = backend->getOrCreateListState<VoidNamespace, int64_t>(descriptor);
  list->update(key, ns, {5});
  ASSERT_TRUE(db.Put({}, storedKey, firstSegment).ok());
  EXPECT_EQ((std::vector<int64_t>{11}), list->get(key, ns));

  list->update(key, ns, {11});
  list->add(key, ns, 13);
  std::string storedValue;
  ASSERT_TRUE(db.Get({}, storedKey, &storedValue).ok());
  EXPECT_EQ(firstSegment + "," + secondSegment, storedValue);
}

TEST_F(RocksDBStateContractTest, readsStateFromExternalRocksDBCheckpoint) {
  constexpr uint32_t kParallelism = 1024;
  auto& db = openRocksDB();
  rocksdb::ColumnFamilyHandle* handle = nullptr;
  rocksdb::ColumnFamilyOptions managedOptions;
  managedOptions.merge_operator = makeTestListMergeOperator();
  auto status = db.CreateColumnFamily(managedOptions, "managed", &handle);
  ASSERT_TRUE(status.ok()) << status.ToString();
  std::unique_ptr<rocksdb::ColumnFamilyHandle> managed(handle);
  const auto valueDescriptor =
      ValueStateDescriptor<int64_t>("count", int64Serializer(), pool());
  const auto listDescriptor =
      ListStateDescriptor<int64_t>("list", int64Serializer(), pool());
  const auto mapDescriptor = MapStateDescriptor<int64_t, int64_t>(
      "map", int64Serializer(), int64Serializer(), pool());
  SumAggregate sum;
  auto backend = makeRocksDBBackend(
      db, "op", 0, kParallelism, BIGINT(), managed.get(), kParallelism);
  KeySelector selector(backend->keySpace(), {0});
  const auto keys = probeKeys(selector, {kCollisionKeyA});
  const auto group = keys[0].keyGroup();
  auto value =
      backend->getOrCreateValueState<TagNamespace, int64_t>(valueDescriptor);
  auto list =
      backend->getOrCreateListState<VoidNamespace, int64_t>(listDescriptor);
  auto map = backend->getOrCreateMapState<VoidNamespace, int64_t, int64_t>(
      mapDescriptor);
  auto agg = aggState(*backend, sum.descriptor(pool(), true));
  value->update(keys[0], TagNamespace(1), 7);
  list->update(keys[0], ns, {11});
  list->add(keys[0], ns, 13);
  map->put(keys[0], ns, 17, 19);
  auto* row = agg->row(keys[0], ns);
  sum.add(row, one(23));
  agg->writeOperatorColumn(row, 0, 29);
  probeKeys(selector, {kCollisionKeyB});

  // The hook commits the staged accumulator before the embedding runtime
  // takes the RocksDB checkpoint.
  EXPECT_TRUE(backend->snapshotBytes().empty());
  std::unique_ptr<rocksdb::Iterator> entries(db.NewIterator({}, managed.get()));
  entries->SeekToFirst();
  ASSERT_TRUE(entries->Valid());
  EXPECT_EQ(group >> 8, static_cast<uint8_t>(entries->key()[0]));
  EXPECT_EQ(group & 0xff, static_cast<uint8_t>(entries->key()[1]));
  entries.reset();

  auto directory = exec::test::TempDirectoryPath::create();
  const auto path = directory->getPath() + "/checkpoint";
  rocksdb::Checkpoint* rawCheckpoint = nullptr;
  status = rocksdb::Checkpoint::Create(&db, &rawCheckpoint);
  ASSERT_TRUE(status.ok()) << status.ToString();
  std::unique_ptr<rocksdb::Checkpoint> checkpoint(rawCheckpoint);
  status = checkpoint->CreateCheckpoint(path, 0);
  ASSERT_TRUE(status.ok()) << status.ToString();

  rocksdb::DB* rawRestoredDB = nullptr;
  std::vector<rocksdb::ColumnFamilyHandle*> restoredHandles;
  status = rocksdb::DB::Open(
      rocksdb::DBOptions{},
      path,
      {{rocksdb::kDefaultColumnFamilyName, {}}, {"managed", managedOptions}},
      &restoredHandles,
      &rawRestoredDB);
  ASSERT_TRUE(status.ok()) << status.ToString();
  std::unique_ptr<rocksdb::DB> restoredDB(rawRestoredDB);
  std::unique_ptr<rocksdb::ColumnFamilyHandle> restoredDefault(
      restoredHandles[0]);
  std::unique_ptr<rocksdb::ColumnFamilyHandle> restoredManaged(
      restoredHandles[1]);
  SumAggregate restoredSum;
  auto restored = makeRocksDBBackend(
      *restoredDB,
      "op",
      group,
      1,
      BIGINT(),
      restoredManaged.get(),
      kParallelism);
  VELOX_ASSERT_THROW(
      restored->getOrCreateValueState<TagNamespace>(
          ValueStateDescriptor<double>(
              "count", std::make_shared<ValueSerializer<double>>(), pool())),
      "Incompatible RocksDB schema for state 'count'");
  auto restoredValue =
      restored->getOrCreateValueState<TagNamespace, int64_t>(valueDescriptor);
  auto restoredList =
      restored->getOrCreateListState<VoidNamespace, int64_t>(listDescriptor);
  auto restoredMap =
      restored->getOrCreateMapState<VoidNamespace, int64_t, int64_t>(
          mapDescriptor);
  auto restoredAgg = aggState(*restored, restoredSum.descriptor(pool(), true));
  restored->beginRestore();
  BufferCheckpointSource foreign("unexpected native checkpoint");
  VELOX_ASSERT_THROW(restored->restore(foreign), "Flink must restore");
  restored->completeRestore();
  KeySelector restoredSelector(restored->keySpace(), {0});
  const auto restoredKeys = probeKeys(restoredSelector, {kCollisionKeyA});
  EXPECT_EQ(7, restoredValue->value(restoredKeys[0], TagNamespace(1)));
  EXPECT_EQ(
      (std::vector<int64_t>{11, 13}), restoredList->get(restoredKeys[0], ns));
  EXPECT_EQ(19, restoredMap->get(restoredKeys[0], ns, 17));
  bool created = true;
  const auto restoredRows = handles(restoredAgg, restoredKeys, &created);
  EXPECT_FALSE(created);
  EXPECT_EQ(23, restoredSum.valueOf(restoredRows[0], pool()));
  EXPECT_EQ(29, restoredAgg->readOperatorColumn(restoredRows[0], 0));
}

} // namespace facebook::velox::stateful
