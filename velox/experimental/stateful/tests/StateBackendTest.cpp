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
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string_view>
#include <vector>

#include <folly/dynamic.h>

#include "velox/common/base/Exceptions.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/memory/MemoryPool.h"
#include "velox/core/PlanNode.h"
#include "velox/core/QueryConfig.h"
#include "velox/exec/Aggregate.h"
#include "velox/exec/RowContainer.h"
#include "velox/experimental/stateful/KeySelector.h"
#include "velox/experimental/stateful/StateKeySpec.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/HashMapStateBackend.h"
#include "velox/experimental/stateful/state/HeapKeyedStateBackend.h"
#include "velox/experimental/stateful/state/KeyTable.h"
#include "velox/experimental/stateful/state/Namespace.h"
#include "velox/experimental/stateful/state/NamespaceSerializer.h"
#include "velox/experimental/stateful/state/RocksDBStateBackend.h"
#include "velox/experimental/stateful/state/StateBackend.h"
#include "velox/experimental/stateful/state/StateKey.h"
#include "velox/experimental/stateful/state/StateKeyHandle.h"
#include "velox/experimental/stateful/state/StateMap.h"
#include "velox/experimental/stateful/state/StateTable.h"
#include "velox/experimental/stateful/state/StreamOperatorStateHandler.h"
#include "velox/functions/prestosql/aggregates/RegisterAggregateFunctions.h"
#include "velox/type/Type.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/SelectivityVector.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::stateful {
namespace {

using namespace facebook::velox;

// 391 and 32728 are the collision pair that broke the old identity: both
// map to 250707955 under fmix64 % INT_MAX, so the old partition() silently
// merged them. The storage below must keep them apart.
constexpr int64_t kCollisionKeyA = 391;
constexpr int64_t kCollisionKeyB = 32728;
constexpr uint32_t kMaxParallelism = 128;

// The declared initial value of the operator column in the descriptor
// variants that declare one.
constexpr int64_t kOperatorColumnInitial = 5;

class StateBackendTest : public testing::Test, public test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance({});
  }

  RowVectorPtr makeInput(const std::vector<std::optional<int64_t>>& keys) {
    return makeRowVector({makeNullableFlatVector<int64_t>(keys)});
  }

  // Probes 'values' through the production grouping path and returns the
  // resulting per-row state keys.
  std::vector<StateKeyHandle> probeKeys(
      KeySelector& selector,
      const std::vector<std::optional<int64_t>>& values) {
    selector.probe(makeInput(values));
    auto keys = selector.keys();
    return std::vector<StateKeyHandle>(keys.begin(), keys.end());
  }

  // The value container is the heap storage's own, not part of the typed
  // state interface (operators treat the rows() handles as opaque); these
  // tests reach the engine storage behind a registered state through the
  // backend's registry to assert how many accumulator rows are resident.
  static exec::RowContainer* valueRows(
      const HeapKeyedStateBackend& backend,
      const std::string& name) {
    return std::static_pointer_cast<HeapAggregatingState>(
               backend.registry().find(name))
        ->valueRows();
  }

  // Likewise for the key container of the heap key table: it sits behind
  // KeyIndex (operators read key values through extractKeyColumn()), and
  // these tests reach it through the concrete table to assert how many key
  // rows are resident.
  static exec::RowContainer* keyRows(HeapKeyedStateBackend& backend) {
    return static_cast<KeyTable&>(backend.keyIndex()).keyRows();
  }

  // The key rows currently in the backend's table: the observable for
  // reclamation (keyRows()->numRows() counts allocations and never shrinks).
  static int64_t liveKeyRows(HeapKeyedStateBackend& backend) {
    return static_cast<KeyTable&>(backend.keyIndex()).numLiveKeyRows();
  }

  // Keys for the state-table tests, produced the way every production
  // key is: a real key table probes the value and hands out the StateKeyHandle
  // (a row of the table behind the table's ops), with the table's stable
  // hash and key group. Equal values give the same key row.
  struct KeyLab {
    memory::MemoryPool* pool;
    KeyTable table;
    KeySelector selector;

    explicit KeyLab(memory::MemoryPool* poolArg)
        : pool(poolArg),
          table({BIGINT()}, kMaxParallelism, poolArg),
          selector(table, {0}) {}

    StateKeyHandle key(int64_t value) {
      auto column = std::static_pointer_cast<FlatVector<int64_t>>(
          BaseVector::create(BIGINT(), 1, pool));
      column->set(0, value);
      selector.probe(std::make_shared<RowVector>(
          pool,
          ROW({BIGINT()}),
          BufferPtr(nullptr),
          1,
          std::vector<VectorPtr>{column}));
      return selector.keys()[0];
    }
  };

  // A real partial sum(BIGINT) aggregate: the descriptor's aggregate, its
  // accumulator array, the init callback (initializeNewGroups) and the merge
  // callback (addSingleGroupIntermediateResults) all come from the aggregate
  // function, and the state wires the function to its value rows at
  // creation, so the tests exercise the production accumulator layout
  // instead of hand-written row offsets. The counters record callback runs
  // for assertions. An instance must be declared before the backend and
  // outlive it: the accumulator closures capture 'function' by raw pointer
  // and the value container destroys accumulators through them.
  struct SumAggregate {
    // Registration must precede the create call in the member initializer,
    // hence the static factory.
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
    int mergeCount = 0;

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
            ++mergeCount;
            function->addSingleGroupIntermediateResults(
                row, SelectivityVector(1), columns, false);
          },
          pool);
      if (operatorColumn) {
        descriptor.setOperatorColumns({BIGINT()}, {kOperatorColumnInitial});
      }
      return descriptor;
    }

    // Adds 'input' (a single-row BIGINT vector) to 'row' as the operator's
    // addRawInput would.
    void add(char* row, const VectorPtr& input) {
      function->addSingleGroupRawInput(
          row, SelectivityVector(1), {input}, false);
    }

    // The current intermediate value (running total) of 'row', the same
    // extraction the snapshot path performs. extractAccumulators requires a
    // pre-allocated flat result vector, like HashAggregation's extract.
    int64_t valueOf(char* row, memory::MemoryPool* pool) {
      char* groups[1] = {row};
      VectorPtr result = BaseVector::create(BIGINT(), 1, pool);
      function->extractAccumulators(groups, 1, &result);
      return result->asFlatVector<int64_t>()->valueAt(0);
    }
  };

  // sum(BIGINT) + avg(BIGINT) + min(BIGINT) in one descriptor: unlike
  // SumAggregate this exercises a multi-accumulator array (descriptor order
  // against column order, checkpoint frame order and merge dispatch), a
  // complex intermediate type (avg: row(double, bigint) through the presto
  // serde) and the null-accumulator lifecycle (aggregates of no non-null
  // input snapshot as null and restore as null). Same lifecycle rules as
  // SumAggregate.
  struct SumAvgMin {
    static std::unique_ptr<exec::Aggregate> makeFunction(
        const std::string& name,
        const TypePtr& resultType) {
      aggregate::prestosql::registerAllAggregateFunctions();
      return exec::Aggregate::create(
          name,
          core::AggregationNode::Step::kPartial,
          {BIGINT()},
          resultType,
          core::QueryConfig({}));
    }

    std::unique_ptr<exec::Aggregate> sum = makeFunction("sum", BIGINT());
    std::unique_ptr<exec::Aggregate> avg = makeFunction("avg", DOUBLE());
    std::unique_ptr<exec::Aggregate> min = makeFunction("min", BIGINT());

    // The avg accumulator serializes as row(double, bigint): (total, count).
    static TypePtr avgIntermediateType() {
      return ROW({DOUBLE(), BIGINT()});
    }

    int initCount = 0;
    int mergeCount = 0;

    AggregatingStateDescriptor descriptor(memory::MemoryPool* pool) {
      std::vector<exec::Accumulator> accumulators;
      accumulators.emplace_back(sum.get(), BIGINT());
      accumulators.emplace_back(avg.get(), avgIntermediateType());
      accumulators.emplace_back(min.get(), BIGINT());
      return AggregatingStateDescriptor(
          "acc",
          {sum.get(), avg.get(), min.get()},
          std::move(accumulators),
          [this](char** rows, size_t numRows) {
            initCount += numRows;
            std::vector<vector_size_t> indices(numRows);
            for (size_t i = 0; i < numRows; ++i) {
              indices[i] = static_cast<vector_size_t>(i);
            }
            for (auto* function : {sum.get(), avg.get(), min.get()}) {
              function->initializeNewGroups(
                  rows,
                  folly::Range<const vector_size_t*>(
                      indices.data(), indices.size()));
            }
          },
          [this](char* row, const std::vector<VectorPtr>& columns) {
            ++mergeCount;
            exec::Aggregate* functions[] = {sum.get(), avg.get(), min.get()};
            for (size_t i = 0; i < std::size(functions); ++i) {
              functions[i]->addSingleGroupIntermediateResults(
                  row, SelectivityVector(1), {columns[i]}, false);
            }
          },
          pool);
    }

    // Adds 'input' (a one-row nullable BIGINT vector) to every aggregate, as
    // the operator's addRawInput would.
    void add(char* row, const VectorPtr& input) {
      for (auto* function : {sum.get(), avg.get(), min.get()}) {
        function->addSingleGroupRawInput(
            row, SelectivityVector(1), {input}, false);
      }
    }

    // The current intermediate state of 'row', one extractor per aggregate —
    // the same extraction the snapshot path performs.
    int64_t sumOf(char* row, memory::MemoryPool* pool) {
      char* groups[1] = {row};
      VectorPtr result = BaseVector::create(BIGINT(), 1, pool);
      sum->extractAccumulators(groups, 1, &result);
      return result->asFlatVector<int64_t>()->valueAt(0);
    }

    std::pair<double, int64_t> avgOf(char* row, memory::MemoryPool* pool) {
      char* groups[1] = {row};
      VectorPtr result = BaseVector::create(avgIntermediateType(), 1, pool);
      avg->extractAccumulators(groups, 1, &result);
      const auto* intermediate = result->as<RowVector>();
      return {
          intermediate->childAt(0)->asFlatVector<double>()->valueAt(0),
          intermediate->childAt(1)->asFlatVector<int64_t>()->valueAt(0)};
    }

    bool minIsNull(char* row, memory::MemoryPool* pool) {
      char* groups[1] = {row};
      VectorPtr result = BaseVector::create(BIGINT(), 1, pool);
      min->extractAccumulators(groups, 1, &result);
      return result->asFlatVector<int64_t>()->isNullAt(0);
    }

    int64_t minOf(char* row, memory::MemoryPool* pool) {
      char* groups[1] = {row};
      VectorPtr result = BaseVector::create(BIGINT(), 1, pool);
      min->extractAccumulators(groups, 1, &result);
      return result->asFlatVector<int64_t>()->valueAt(0);
    }
  };

  // Descriptor serializers of the value types used across the tests.
  TypeSerializerPtr int64Serializer() {
    return std::make_shared<ValueSerializer<int64_t>>();
  }

  TypeSerializerPtr sharedInt64Serializer() {
    return std::make_shared<SharedPtrSerializer<int64_t>>(
        std::make_shared<ValueSerializer<int64_t>>());
  }
};

// Basics of the (K, N) -> S map: miss is nullptr, put / get / containsKey /
// remove / size, and the collision pair stays two entries.
TEST_F(StateBackendTest, stateMapBasics) {
  KeyLab lab(pool());
  auto keyA = lab.key(kCollisionKeyA);
  auto keyB = lab.key(kCollisionKeyB);
  const VoidNamespace ns;

  StateMap<char*> map;
  char valueA{'a'};
  char valueB{'b'};

  EXPECT_EQ(nullptr, map.get(keyA, ns));
  map.put(keyA, ns, &valueA);
  map.put(keyB, ns, &valueB);
  EXPECT_EQ(&valueA, map.get(keyA, ns));
  EXPECT_EQ(&valueB, map.get(keyB, ns));
  EXPECT_NE(map.get(keyA, ns), map.get(keyB, ns));
  EXPECT_TRUE(map.containsKey(keyA, ns));
  EXPECT_TRUE(map.containsKey(keyB, ns));
  EXPECT_EQ(2, map.size());

  map.remove(keyA, ns);
  EXPECT_EQ(nullptr, map.get(keyA, ns));
  EXPECT_FALSE(map.containsKey(keyA, ns));
  EXPECT_EQ(&valueB, map.get(keyB, ns));
  EXPECT_EQ(1, map.size());
}

// Key identity is the key value, not the row instance: a different
// StateKey over an equal value hits the same entry.
TEST_F(StateBackendTest, stateMapKeyEqualityByValue) {
  KeyLab lab(pool());
  auto keyA1 = lab.key(kCollisionKeyA);
  auto keyA2 = lab.key(kCollisionKeyA);
  ASSERT_TRUE(keyA1.equals(keyA2));
  const VoidNamespace ns;

  StateMap<char*> map;
  char value{'v'};
  map.put(keyA1, ns, &value);
  EXPECT_EQ(&value, map.get(keyA2, ns));
  EXPECT_EQ(1, map.size());
}

// Growth beyond the capacity threshold doubles the table and rehashes
// incrementally; every entry stays reachable across the process.
TEST_F(StateBackendTest, stateMapGrowsAndRehashes) {
  KeyLab lab(pool());
  const VoidNamespace ns;
  StateMap<char*> map;

  constexpr int kNumKeys = 300;
  std::vector<StateKeyHandle> keys;
  keys.reserve(kNumKeys);
  std::vector<char> values(kNumKeys);
  for (int i = 0; i < kNumKeys; ++i) {
    keys.push_back(lab.key(i));
    values[i] = static_cast<char>('a' + (i % 26));
    map.put(keys[i], ns, &values[i]);
  }
  ASSERT_EQ(kNumKeys, map.size());
  for (int i = 0; i < kNumKeys; ++i) {
    ASSERT_EQ(&values[i], map.get(keys[i], ns)) << "lost key " << i;
  }

  map.remove(keys[7], ns);
  map.remove(keys[173], ns);
  EXPECT_EQ(kNumKeys - 2, map.size());
  EXPECT_EQ(nullptr, map.get(keys[7], ns));
  EXPECT_EQ(&values[8], map.get(keys[8], ns));
}

// An open StateMap snapshot keeps seeing the entries as they were: later
// puts prepend entries the captured heads cannot reach, and removals and
// overwrites copy-on-write the touched entries. After release, the live
// view reflects the mutations.
TEST_F(StateBackendTest, stateMapSnapshotIsolation) {
  KeyLab lab(pool());
  auto key1 = lab.key(1);
  auto key2 = lab.key(2);
  auto key3 = lab.key(3);
  const VoidNamespace ns;
  StateMap<char*> map(8);
  char a{'a'}, b{'b'}, x{'x'}, c{'c'};
  map.put(key1, ns, &a);
  map.put(key2, ns, &b);

  auto snapshot = map.createSnapshot();
  map.put(key1, ns, &x);
  map.remove(key2, ns);
  map.put(key3, ns, &c);

  std::map<const void*, char*> observed;
  for (const auto& head : snapshot.heads) {
    for (auto entry = head; entry != nullptr; entry = entry->next_) {
      observed[entry->key_.handle()] = entry->state_;
    }
  }
  EXPECT_EQ(2, observed.size());
  EXPECT_EQ(&a, observed[key1.handle()]);
  EXPECT_EQ(&b, observed[key2.handle()]);
  EXPECT_EQ(observed.end(), observed.find(key3.handle()));

  snapshot.release();
  EXPECT_EQ(&x, map.get(key1, ns));
  EXPECT_EQ(nullptr, map.get(key2, ns));
  EXPECT_EQ(&c, map.get(key3, ns));
  EXPECT_EQ(2, map.size());
}

// A snapshot that goes out of scope without an explicit release gives its
// version back: a serializer throwing between createSnapshot() and the end
// of the scope must not leave the map copying on write. Observed through
// releaseSnapshot(), which refuses a version that is no longer open.
TEST_F(StateBackendTest, stateMapSnapshotReleasesOnDestruction) {
  KeyLab lab(pool());
  auto key = lab.key(1);
  const VoidNamespace ns;
  StateMap<char*> map(8);
  char a{'a'};
  map.put(key, ns, &a);

  int32_t version;
  {
    auto snapshot = map.createSnapshot();
    version = snapshot.version;
  }
  EXPECT_THROW(map.releaseSnapshot(version), VeloxException);

  // An explicit release hands the version back once; the destructor that
  // follows does nothing.
  auto snapshot = map.createSnapshot();
  snapshot.release();
  EXPECT_THROW(map.releaseSnapshot(snapshot.version), VeloxException);
}

// A snapshot taken while an incremental rehash is in flight captures the
// split layout (primary tail plus both incremental segments) and still
// observes every entry exactly once; the live map stays consistent.
TEST_F(StateBackendTest, stateMapSnapshotDuringIncrementalRehash) {
  KeyLab lab(pool());
  const VoidNamespace ns;
  StateMap<char*> map(8);

  std::vector<StateKeyHandle> keys;
  std::vector<char> values;
  keys.reserve(64);
  values.reserve(64);
  std::set<const void*> rows;
  bool caughtMidRehash = false;
  for (int64_t value = 0; value < 64 && !caughtMidRehash; ++value) {
    keys.push_back(lab.key(value));
    values.push_back(static_cast<char>('a' + value % 26));
    map.put(keys.back(), ns, &values.back());
    rows.insert(keys.back().handle());
    auto snapshot = map.createSnapshot();
    // Mid-rehash capture: the old capacity plus rehashIndex, never a
    // power of two (steady and fully-rehashed tables are).
    const size_t numHeads = snapshot.heads.size();
    if (numHeads > 8 && (numHeads & (numHeads - 1)) != 0) {
      caughtMidRehash = true;
      size_t entryCount = 0;
      std::set<const void*> observed;
      for (const auto& head : snapshot.heads) {
        for (auto entry = head; entry != nullptr; entry = entry->next_) {
          ++entryCount;
          observed.insert(entry->key_.handle());
        }
      }
      EXPECT_EQ(map.size(), entryCount);
      EXPECT_EQ(rows, observed);
      for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_EQ(&values[i], map.get(keys[i], ns)) << "lost key " << i;
      }
    }
  }
  ASSERT_TRUE(caughtMidRehash);
}

// The table buckets by key group over its sub-range; the bucket index is
// keyGroup - startKeyGroup, keys outside the range are rejected.
TEST_F(StateBackendTest, stateTableBucketsBySubRange) {
  KeyLab lab(pool());
  std::vector<StateKeyHandle> keys;
  for (int64_t value = 0; value < 8; ++value) {
    keys.push_back(lab.key(value));
  }
  uint32_t minGroup = kMaxParallelism;
  uint32_t maxGroup = 0;
  for (const auto& key : keys) {
    minGroup = std::min<uint32_t>(minGroup, key.keyGroup());
    maxGroup = std::max<uint32_t>(maxGroup, key.keyGroup());
  }

  StateTable<char*> table(minGroup, maxGroup - minGroup + 1);
  EXPECT_EQ(minGroup, table.startKeyGroup());
  EXPECT_EQ(maxGroup - minGroup + 1, table.numKeyGroups());

  const VoidNamespace ns;
  std::vector<char> values(keys.size());
  for (size_t i = 0; i < keys.size(); ++i) {
    values[i] = static_cast<char>('0' + i);
    table.put(keys[i], ns, &values[i]);
  }
  EXPECT_EQ(keys.size(), table.size());
  for (size_t i = 0; i < keys.size(); ++i) {
    EXPECT_EQ(&values[i], table.get(keys[i], ns));
  }

  // A key outside the sub-range must be rejected, not silently mapped.
  StateKeyHandle outside = [&] {
    for (int64_t value = 100; value < 1000; ++value) {
      auto key = lab.key(value);
      if (key.keyGroup() < minGroup || key.keyGroup() > maxGroup) {
        return key;
      }
    }
    // unreachable with 128 key groups and 900 candidates
    return lab.key(0);
  }();
  ASSERT_TRUE(outside.keyGroup() < minGroup || outside.keyGroup() > maxGroup);
  EXPECT_THROW(table.put(outside, ns, nullptr), VeloxException);

  // Two keys in the same key group stay separate entries; clearing drops
  // all buckets.
  table.clear();
  EXPECT_EQ(0, table.size());
}

// Storage-level regression for the collision pair through the state table.
TEST_F(StateBackendTest, stateTableCollisionPairStaysApart) {
  KeyTable keyTable({BIGINT()}, kMaxParallelism, pool());
  KeySelector selector(keyTable, {0});
  auto keys =
      probeKeys(selector, {kCollisionKeyA, kCollisionKeyB, kCollisionKeyA});
  ASSERT_EQ(3, keys.size());

  const VoidNamespace ns;
  StateTable<char*> table(0, kMaxParallelism);
  char valueA{'a'};
  char valueB{'b'};
  table.put(keys[0], ns, &valueA);
  table.put(keys[1], ns, &valueB);
  EXPECT_EQ(&valueA, table.get(keys[0], ns));
  EXPECT_EQ(&valueB, table.get(keys[1], ns));
  EXPECT_EQ(&valueA, table.get(keys[2], ns));
}

// AggregatingState: misses materialize + initialize fresh value rows, duplicate
// keys share a row, the collision pair accumulates independently, and the
// state is idempotent per descriptor name. Accumulation runs through a real
// partial sum(BIGINT) aggregate over the accumulator-layout value rows.
TEST_F(StateBackendTest, backendAggregatingState) {
  SumAggregate sum;
  HeapKeyedStateBackend backend(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selector(backend.keyIndex(), {0});
  auto keys =
      probeKeys(selector, {kCollisionKeyA, kCollisionKeyB, kCollisionKeyA});
  ASSERT_EQ(3, keys.size());

  auto state = backend.getOrCreateAggregatingState<VoidNamespace>(
      sum.descriptor(pool()));
  // Same name returns the same engine state; identity is asserted on the
  // value container.
  EXPECT_EQ(valueRows(backend, "acc"), valueRows(backend, "acc"));
  // Same name, same engine storage: the registry hands back the one
  // storage the first call created.
  EXPECT_EQ(backend.registry().find("acc"), backend.registry().find("acc"));

  std::vector<char*> rows(keys.size(), nullptr);
  state->rows(
      folly::Range<const StateKeyHandle*>(keys.data(), keys.size()),
      VoidNamespace::instance(),
      rows.data(),
      nullptr);
  EXPECT_EQ(2, sum.initCount);
  EXPECT_EQ(rows[0], rows[2]);
  EXPECT_NE(rows[0], rows[1]);

  // Accumulate through the aggregate, as the operator's addRawInput would.
  // Note the explicit one-element vectors: a braced {N} literal would resolve
  // to the makeFlatVector<T>(size_t size) overload and build an N-element
  // uninitialized vector.
  sum.add(rows[0], makeNullableFlatVector<int64_t>({10}));
  sum.add(rows[1], makeNullableFlatVector<int64_t>({20}));
  sum.add(rows[2], makeNullableFlatVector<int64_t>({11}));

  // Fresh key instances resolve to the same rows with the accumulated
  // values; nothing crossed between the collision pair.
  auto readKeys = probeKeys(selector, {kCollisionKeyA, kCollisionKeyB});
  std::vector<char*> readRows(readKeys.size(), nullptr);
  state->rows(
      folly::Range<const StateKeyHandle*>(readKeys.data(), readKeys.size()),
      VoidNamespace::instance(),
      readRows.data(),
      nullptr);
  EXPECT_EQ(2, sum.initCount);
  EXPECT_EQ(rows[0], readRows[0]);
  EXPECT_EQ(rows[1], readRows[1]);
  EXPECT_EQ(21, sum.valueOf(readRows[0], pool()));
  EXPECT_EQ(20, sum.valueOf(readRows[1], pool()));
}

// The accumulator rows live in the state's value container, outside the
// state table: remove() returns the row to the container instead of only
// dropping the entry. RowContainer never shrinks its row count, so the
// observable is address reuse - the next miss lands on the freed row - and
// removing a key nobody stored is a no-op.
TEST_F(StateBackendTest, aggregatingStateRemoveReclaimsValueRow) {
  SumAggregate sum;
  HeapKeyedStateBackend backend(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selector(backend.keyIndex(), {0});
  auto keys = probeKeys(selector, {kCollisionKeyA, kCollisionKeyB});
  const VoidNamespace ns;

  auto state = backend.getOrCreateAggregatingState<VoidNamespace>(
      sum.descriptor(pool()));
  auto* rowA = state->row(keys[0], ns);
  state->row(keys[1], ns);
  const auto rowsBefore = valueRows(backend, "acc")->numRows();
  ASSERT_EQ(2, rowsBefore);
  ASSERT_EQ(2, sum.initCount);

  state->remove(probeKeys(selector, {999})[0], ns);
  EXPECT_EQ(rowsBefore, valueRows(backend, "acc")->numRows());

  state->remove(keys[0], ns);
  auto* rebuilt = state->row(keys[0], ns);
  EXPECT_EQ(rowA, rebuilt);
  EXPECT_EQ(rowsBefore, valueRows(backend, "acc")->numRows());
  EXPECT_EQ(3, sum.initCount);
}

// clear() drops every entry and returns every accumulator row to the value
// container: the rows allocated after the clear are served from the freed
// addresses and the container does not grow.
TEST_F(StateBackendTest, aggregatingStateClearReclaimsValueRows) {
  SumAggregate sum;
  HeapKeyedStateBackend backend(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selector(backend.keyIndex(), {0});
  auto keys = probeKeys(selector, {kCollisionKeyA, kCollisionKeyB});
  const VoidNamespace ns;

  auto state = backend.getOrCreateAggregatingState<VoidNamespace>(
      sum.descriptor(pool()));
  auto* rowA = state->row(keys[0], ns);
  auto* rowB = state->row(keys[1], ns);
  const auto rowsBefore = valueRows(backend, "acc")->numRows();
  ASSERT_EQ(2, rowsBefore);

  state->clear();
  auto* freshA = state->row(keys[0], ns);
  auto* freshB = state->row(keys[1], ns);
  EXPECT_TRUE(
      (freshA == rowA && freshB == rowB) || (freshA == rowB && freshB == rowA));
  EXPECT_EQ(rowsBefore, valueRows(backend, "acc")->numRows());
}

// Restoring the same stream twice overwrites the earlier entries (Flink's
// last-write-wins on duplicate restores); the overwritten accumulator rows
// return to the value container instead of leaking, so the row count after
// the second restore equals the count after the first.
TEST_F(StateBackendTest, aggregatingStateRestoreOverwriteReleasesOldRow) {
  SumAggregate sumA;
  HeapKeyedStateBackend backendA(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorA(backendA.keyIndex(), {0});
  auto keysA = probeKeys(selectorA, {kCollisionKeyA});
  const VoidNamespace ns;
  auto stateA = backendA.getOrCreateAggregatingState<VoidNamespace>(
      sumA.descriptor(pool()));
  sumA.add(stateA->row(keysA[0], ns), makeNullableFlatVector<int64_t>({7}));
  const auto bytes = backendA.snapshotBytes();

  SumAggregate sumB;
  HeapKeyedStateBackend backendB(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorB(backendB.keyIndex(), {0});
  auto stateB = backendB.getOrCreateAggregatingState<VoidNamespace>(
      sumB.descriptor(pool()));
  // Two streams inside one begin / complete pair, as the walk restores a
  // scale-down's pieces: the second carries the same key.
  backendB.beginRestore();
  {
    BufferCheckpointSource source(bytes);
    backendB.restore(source);
  }
  const auto rowsAfterFirstRestore = valueRows(backendB, "acc")->numRows();
  ASSERT_EQ(1, rowsAfterFirstRestore);
  {
    BufferCheckpointSource source(bytes);
    backendB.restore(source);
  }
  backendB.completeRestore();
  EXPECT_EQ(rowsAfterFirstRestore, valueRows(backendB, "acc")->numRows());

  auto keysB = probeKeys(selectorB, {kCollisionKeyA});
  EXPECT_EQ(7, sumB.valueOf(stateB->row(keysB[0], ns), pool()));
}

// A namespace that clones the way a window's does - a fresh object, not a
// singleton - and counts its clones, so the per-call sharing is observable.
struct CloneCountingNs : public Namespace {
  // No default constructor, as a window namespace: the kind is the type's.
  static constexpr uint32_t kKind = 7;

  explicit CloneCountingNs(int64_t sliceEnd) : sliceEnd_(sliceEnd) {}
  bool equals(const Namespace& other) const override {
    return other.kind() == kind() &&
        static_cast<const CloneCountingNs&>(other).sliceEnd_ == sliceEnd_;
  }
  uint64_t hash() const override {
    return static_cast<uint64_t>(sliceEnd_) * 0x9E3779B97F4A7C15ULL;
  }
  uint32_t kind() const override {
    return kKind;
  }
  std::shared_ptr<const Namespace> clone() const override {
    ++cloneCount();
    return std::make_shared<CloneCountingNs>(*this);
  }
  int64_t sliceEnd_;
  static int64_t& cloneCount() {
    static int64_t count = 0;
    return count;
  }
};

class CloneCountingNsSerializer : public TypeSerializer<CloneCountingNs> {
 public:
  std::string schemaId() const override {
    return "test-ns(i64)";
  }
  std::string serialize(const CloneCountingNs& ns) override {
    return littleEndianBytes(ns.sliceEnd_);
  }
  CloneCountingNs deserialize(std::string_view bytes) override {
    return CloneCountingNs(littleEndianValue<int64_t>(bytes));
  }
};

} // namespace

// The trait is specialized where it is declared, for the test's namespace
// type (visible here through the enclosing namespace).
template <>
struct NamespaceSerializerTraits<CloneCountingNs> {
  static std::shared_ptr<NamespaceSerializer> create() {
    return std::make_shared<TypedNamespaceSerializer<CloneCountingNs>>(
        std::make_shared<CloneCountingNsSerializer>());
  }
};

namespace {

// The entries of one call share one namespace clone: a batch under a
// window, and the next call under the same window, clone the namespace
// once; another window clones once more; restore hands the deserialized
// namespace to the entry without a clone. The void namespace's clone is a
// singleton, so this needs a window-like namespace to be observable.
TEST_F(StateBackendTest, aggregatingStateClonesTheNamespaceOncePerCall) {
  SumAggregate sum;
  HeapKeyedStateBackend backend(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selector(backend.keyIndex(), {0});
  const auto keys = probeKeys(selector, {1, 2, 3});
  ASSERT_EQ(3, keys.size());
  auto state = backend.getOrCreateAggregatingState<CloneCountingNs>(
      sum.descriptor(pool()));

  CloneCountingNs::cloneCount() = 0;
  std::vector<char*> rows(3, nullptr);
  bool created[3] = {false, false, false};
  state->rows(
      folly::Range<const StateKeyHandle*>(keys.data(), keys.size()),
      CloneCountingNs(7),
      rows.data(),
      created);
  EXPECT_EQ(1, CloneCountingNs::cloneCount());
  state->row(keys[0], CloneCountingNs(7));
  EXPECT_EQ(1, CloneCountingNs::cloneCount());
  state->row(keys[0], CloneCountingNs(8));
  EXPECT_EQ(2, CloneCountingNs::cloneCount());
  const auto bytes = backend.snapshotBytes();

  SumAggregate sumB;
  HeapKeyedStateBackend backendB(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorB(backendB.keyIndex(), {0});
  const auto keysB = probeKeys(selectorB, {1, 2, 3});
  auto stateB = backendB.getOrCreateAggregatingState<CloneCountingNs>(
      sumB.descriptor(pool()));
  CloneCountingNs::cloneCount() = 0;
  backendB.restoreBytes(bytes);
  // The entries restored under the window exist without one clone each: a
  // lookup under that window finds them and clones nothing; the first new
  // entry under another window clones once.
  EXPECT_EQ(0, CloneCountingNs::cloneCount());
  ASSERT_NE(nullptr, stateB->row(keysB[1], CloneCountingNs(7)));
  EXPECT_EQ(0, CloneCountingNs::cloneCount());
  ASSERT_NE(nullptr, stateB->row(keysB[2], CloneCountingNs(9)));
  EXPECT_EQ(1, CloneCountingNs::cloneCount());
}

// Value / List / Map states on the same backend: Flink read semantics
// (miss is default), overwrite on map put, and the collision pair stays
// independent in each.
TEST_F(StateBackendTest, backendValueListMapStates) {
  HeapKeyedStateBackend backend(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selector(backend.keyIndex(), {0});
  auto keys = probeKeys(selector, {kCollisionKeyA, kCollisionKeyB, 999});
  const auto& keyA = keys[0];
  const auto& keyB = keys[1];
  const auto& keyC = keys[2];
  const VoidNamespace ns;

  auto valueState = backend.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "value", sharedInt64Serializer(), pool()));
  auto stored = std::make_shared<int64_t>(7);
  EXPECT_FALSE(valueState->value(keyA, ns).has_value());
  valueState->update(keyA, ns, stored);
  EXPECT_EQ(stored, *valueState->value(keyA, ns));
  EXPECT_FALSE(valueState->value(keyB, ns).has_value());
  valueState->remove(keyA, ns);
  EXPECT_FALSE(valueState->value(keyA, ns).has_value());

  auto listState = backend.getOrCreateListState<VoidNamespace>(
      ListStateDescriptor<int64_t>("list", int64Serializer(), pool()));
  listState->add(keyA, ns, 1);
  listState->add(keyA, ns, 2);
  listState->add(keyB, ns, 3);
  EXPECT_EQ((std::vector<int64_t>{1, 2}), listState->get(keyA, ns));
  EXPECT_EQ((std::vector<int64_t>{3}), listState->get(keyB, ns));
  EXPECT_TRUE(listState->get(keyC, ns).empty());
  listState->remove(keyA, ns);
  EXPECT_TRUE(listState->get(keyA, ns).empty());

  auto mapState = backend.getOrCreateMapState<VoidNamespace>(
      MapStateDescriptor<int64_t, int64_t>(
          "map", int64Serializer(), int64Serializer(), pool()));
  mapState->put(keyA, ns, 10, 100);
  mapState->put(keyA, ns, 10, 111);
  mapState->put(keyA, ns, 20, 200);
  mapState->put(keyB, ns, 30, 300);
  EXPECT_EQ(111, mapState->get(keyA, ns, 10));
  EXPECT_EQ(200, mapState->get(keyA, ns, 20));
  EXPECT_EQ(std::nullopt, mapState->get(keyA, ns, 99));
  EXPECT_EQ(std::nullopt, mapState->get(keyC, ns, 10));
  EXPECT_EQ(2, mapState->entries(keyA, ns).size());
  EXPECT_EQ(1, mapState->entries(keyB, ns).size());
  mapState->remove(keyA, ns, 10);
  EXPECT_EQ(std::nullopt, mapState->get(keyA, ns, 10));
  EXPECT_EQ(1, mapState->entries(keyA, ns).size());
}

// The heap map / list / value states reject StringView element types at
// construction: the StringView serializer's deserialize() returns a view
// borrowing the checkpoint buffer, and a long-lived container would outlive
// the buffer (the key path is unaffected - restored keys copy their bytes
// into the key row).
TEST_F(StateBackendTest, stringViewStatesFailLoudAtConstruction) {
  HeapKeyedStateBackend backend(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  auto stringViewSerializer = [] {
    return std::make_shared<ValueSerializer<StringView>>();
  };
  EXPECT_THROW(
      backend.getOrCreateMapState<VoidNamespace>(
          MapStateDescriptor<StringView, int64_t>(
              "map-sv-key", stringViewSerializer(), int64Serializer(), pool())),
      VeloxException);
  EXPECT_THROW(
      backend.getOrCreateMapState<VoidNamespace>(
          MapStateDescriptor<int64_t, StringView>(
              "map-sv-value",
              int64Serializer(),
              stringViewSerializer(),
              pool())),
      VeloxException);
  EXPECT_THROW(
      backend.getOrCreateListState<VoidNamespace>(
          ListStateDescriptor<StringView>(
              "list-sv", stringViewSerializer(), pool())),
      VeloxException);
  EXPECT_THROW(
      backend.getOrCreateValueState<VoidNamespace>(
          ValueStateDescriptor<StringView>(
              "value-sv", stringViewSerializer(), pool())),
      VeloxException);
}

// A full checkpoint round trip through all four state kinds: backend A
// populates, backend B restores the stream into freshly registered states
// and reads the same entries back. The collision pair stays independent,
// aggregating entries restore through the same construct-then-merge sequence
// used to reload spilled aggregation state, and snapshotting unchanged
// state twice yields identical bytes.
TEST_F(StateBackendTest, snapshotRestoreRoundTrip) {
  SumAggregate sumA;
  HeapKeyedStateBackend backendA(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorA(backendA.keyIndex(), {0});
  auto keysA =
      probeKeys(selectorA, {kCollisionKeyA, kCollisionKeyB, kCollisionKeyA});
  ASSERT_EQ(3, keysA.size());

  auto aggregatingState = backendA.getOrCreateAggregatingState<VoidNamespace>(
      sumA.descriptor(pool()));
  auto valueState = backendA.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "value", sharedInt64Serializer(), pool()));
  auto listState = backendA.getOrCreateListState<VoidNamespace>(
      ListStateDescriptor<int64_t>("list", int64Serializer(), pool()));
  auto mapState = backendA.getOrCreateMapState<VoidNamespace>(
      MapStateDescriptor<int64_t, int64_t>(
          "map", int64Serializer(), int64Serializer(), pool()));

  // Accumulate 21 / 20 over the collision pair through the aggregate, as
  // addRawInput would.
  std::vector<char*> rows(keysA.size(), nullptr);
  aggregatingState->rows(
      folly::Range<const StateKeyHandle*>(keysA.data(), keysA.size()),
      VoidNamespace::instance(),
      rows.data(),
      nullptr);
  sumA.add(rows[0], makeNullableFlatVector<int64_t>({10}));
  sumA.add(rows[1], makeNullableFlatVector<int64_t>({20}));
  sumA.add(rows[2], makeNullableFlatVector<int64_t>({11}));
  EXPECT_EQ(2, sumA.initCount);

  const VoidNamespace ns;
  valueState->update(keysA[0], ns, std::make_shared<int64_t>(7));
  listState->add(keysA[0], ns, 1);
  listState->add(keysA[0], ns, 2);
  listState->add(keysA[1], ns, 3);
  mapState->put(keysA[0], ns, 10, 111);
  mapState->put(keysA[1], ns, 30, 300);

  const auto bytes = backendA.snapshotBytes();
  EXPECT_EQ(bytes, backendA.snapshotBytes());

  // Side B: a fresh backend over its own key container. Each restored
  // aggregating entry runs the init callback on a fresh row and merges the
  // intermediate payload in through the merge callback; a later lookup hits
  // the restored rows without further initialization.
  SumAggregate sumB;
  HeapKeyedStateBackend backendB(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorB(backendB.keyIndex(), {0});
  auto keysB =
      probeKeys(selectorB, {kCollisionKeyA, kCollisionKeyB, kCollisionKeyA});
  auto aggregatingStateB = backendB.getOrCreateAggregatingState<VoidNamespace>(
      sumB.descriptor(pool()));
  auto valueStateB = backendB.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "value", sharedInt64Serializer(), pool()));
  auto listStateB = backendB.getOrCreateListState<VoidNamespace>(
      ListStateDescriptor<int64_t>("list", int64Serializer(), pool()));
  auto mapStateB = backendB.getOrCreateMapState<VoidNamespace>(
      MapStateDescriptor<int64_t, int64_t>(
          "map", int64Serializer(), int64Serializer(), pool()));
  backendB.restoreBytes(bytes);
  EXPECT_EQ(2, sumB.initCount);
  EXPECT_EQ(2, sumB.mergeCount);

  std::vector<char*> rowsB(keysB.size(), nullptr);
  aggregatingStateB->rows(
      folly::Range<const StateKeyHandle*>(keysB.data(), keysB.size()),
      VoidNamespace::instance(),
      rowsB.data(),
      nullptr);
  EXPECT_EQ(2, sumB.initCount);
  EXPECT_EQ(21, sumB.valueOf(rowsB[0], pool()));
  EXPECT_EQ(20, sumB.valueOf(rowsB[1], pool()));
  EXPECT_EQ(rowsB[0], rowsB[2]);
  EXPECT_NE(rowsB[0], rowsB[1]);

  auto restoredValue = valueStateB->value(keysB[0], ns);
  ASSERT_TRUE(restoredValue.has_value());
  ASSERT_NE(nullptr, *restoredValue);
  EXPECT_EQ(7, **restoredValue);
  EXPECT_FALSE(valueStateB->value(keysB[1], ns).has_value());
  EXPECT_EQ((std::vector<int64_t>{1, 2}), listStateB->get(keysB[0], ns));
  EXPECT_EQ((std::vector<int64_t>{3}), listStateB->get(keysB[1], ns));
  EXPECT_EQ(111, mapStateB->get(keysB[0], ns, 10));
  EXPECT_EQ(std::nullopt, mapStateB->get(keysB[0], ns, 99));
  EXPECT_EQ(300, mapStateB->get(keysB[1], ns, 30));
}

// The operator-owned columns on the heap state: declared on the descriptor,
// written at their initial value by the state when a row materializes
// (fresh or re-created), written and read by the operator through the
// accessors, kept across commit() and carried through a checkpoint; a
// stream written without them is refused at restore rather than read as
// zeros. Heap-only here; the contract suite runs the same checks over
// every backend once the byte-keyed one exists.
TEST_F(StateBackendTest, aggregatingStateOperatorColumns) {
  SumAggregate sumA;
  HeapKeyedStateBackend backendA(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorA(backendA.keyIndex(), {0});
  const auto keysA = probeKeys(selectorA, {kCollisionKeyA, kCollisionKeyB});
  auto stateA = backendA.getOrCreateAggregatingState<VoidNamespace>(
      sumA.descriptor(pool(), true));
  ASSERT_EQ(1, stateA->numOperatorColumns());
  std::vector<char*> rowsA(keysA.size(), nullptr);
  stateA->rows(
      folly::Range<const StateKeyHandle*>(keysA.data(), keysA.size()),
      VoidNamespace::instance(),
      rowsA.data(),
      nullptr);
  EXPECT_EQ(kOperatorColumnInitial, stateA->readOperatorColumn(rowsA[0], 0));
  EXPECT_EQ(kOperatorColumnInitial, stateA->readOperatorColumn(rowsA[1], 0));
  // A write survives the commit boundary.
  stateA->writeOperatorColumn(rowsA[0], 0, 42);
  sumA.add(rowsA[0], makeNullableFlatVector<int64_t>({7}));
  backendA.commit();
  stateA->rows(
      folly::Range<const StateKeyHandle*>(keysA.data(), keysA.size()),
      VoidNamespace::instance(),
      rowsA.data(),
      nullptr);
  EXPECT_EQ(42, stateA->readOperatorColumn(rowsA[0], 0));
  EXPECT_EQ(kOperatorColumnInitial, stateA->readOperatorColumn(rowsA[1], 0));
  // A column out of range is refused, not read past the row.
  VELOX_ASSERT_THROW(stateA->readOperatorColumn(rowsA[0], 1), "does not exist");
  // A removed entry is re-created with the initial value, not the old one.
  stateA->remove(keysA[0], VoidNamespace::instance());
  std::vector<char*> recreated(1, nullptr);
  stateA->rows(
      folly::Range<const StateKeyHandle*>(keysA.data(), 1),
      VoidNamespace::instance(),
      recreated.data(),
      nullptr);
  EXPECT_EQ(
      kOperatorColumnInitial, stateA->readOperatorColumn(recreated[0], 0));
  stateA->writeOperatorColumn(recreated[0], 0, 42);
  sumA.add(recreated[0], makeNullableFlatVector<int64_t>({7}));
  const auto bytes = backendA.snapshotBytes();

  // Restore into a backend registered with the same declaration: the
  // written values come back, next to the accumulators.
  SumAggregate sumB;
  HeapKeyedStateBackend backendB(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  auto stateB = backendB.getOrCreateAggregatingState<VoidNamespace>(
      sumB.descriptor(pool(), true));
  backendB.restoreBytes(bytes);
  KeySelector selectorB(backendB.keyIndex(), {0});
  const auto keysB = probeKeys(selectorB, {kCollisionKeyA, kCollisionKeyB});
  std::vector<char*> rowsB(keysB.size(), nullptr);
  stateB->rows(
      folly::Range<const StateKeyHandle*>(keysB.data(), keysB.size()),
      VoidNamespace::instance(),
      rowsB.data(),
      nullptr);
  EXPECT_EQ(42, stateB->readOperatorColumn(rowsB[0], 0));
  EXPECT_EQ(7, sumB.valueOf(rowsB[0], pool()));
  EXPECT_EQ(kOperatorColumnInitial, stateB->readOperatorColumn(rowsB[1], 0));

  // Restore into a backend registered without the column: refused on the
  // value schema before any entry is read.
  SumAggregate sumC;
  HeapKeyedStateBackend backendC(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  auto stateC = backendC.getOrCreateAggregatingState<VoidNamespace>(
      sumC.descriptor(pool()));
  VELOX_ASSERT_THROW(
      backendC.restoreBytes(bytes), "changed since the checkpoint");
}

// sum + avg + min in one descriptor across a snapshot/restore round trip:
// the three accumulator columns keep descriptor order through the checkpoint
// frames and the merge dispatch (a mixed-up order would corrupt values or
// crash the decode), avg's row(double, bigint) intermediate round-trips the
// presto serde as a complex type, and an aggregate that saw only null input
// (kCollisionKeyB) restores with a null accumulator.
TEST_F(StateBackendTest, aggregatingStateMultipleAggregatesRoundTrip) {
  SumAvgMin aggsA;
  HeapKeyedStateBackend backendA(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorA(backendA.keyIndex(), {0});
  auto keysA = probeKeys(selectorA, {kCollisionKeyA, kCollisionKeyB});
  ASSERT_EQ(2, keysA.size());

  auto stateA = backendA.getOrCreateAggregatingState<VoidNamespace>(
      aggsA.descriptor(pool()));
  std::vector<char*> rows(keysA.size(), nullptr);
  stateA->rows(
      folly::Range<const StateKeyHandle*>(keysA.data(), keysA.size()),
      VoidNamespace::instance(),
      rows.data(),
      nullptr);
  EXPECT_EQ(2, aggsA.initCount);

  aggsA.add(rows[0], makeNullableFlatVector<int64_t>({10}));
  aggsA.add(rows[0], makeNullableFlatVector<int64_t>({20}));
  // Only null input: the min accumulator stays null.
  aggsA.add(rows[1], makeNullableFlatVector<int64_t>({std::nullopt}));

  const auto bytes = backendA.snapshotBytes();

  SumAvgMin aggsB;
  HeapKeyedStateBackend backendB(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorB(backendB.keyIndex(), {0});
  auto keysB = probeKeys(selectorB, {kCollisionKeyA, kCollisionKeyB});
  auto stateB = backendB.getOrCreateAggregatingState<VoidNamespace>(
      aggsB.descriptor(pool()));
  backendB.restoreBytes(bytes);
  EXPECT_EQ(2, aggsB.initCount);
  EXPECT_EQ(2, aggsB.mergeCount);

  std::vector<char*> rowsB(keysB.size(), nullptr);
  stateB->rows(
      folly::Range<const StateKeyHandle*>(keysB.data(), keysB.size()),
      VoidNamespace::instance(),
      rowsB.data(),
      nullptr);
  // Restored rows are found without re-initialization.
  EXPECT_EQ(2, aggsB.initCount);

  EXPECT_EQ(30, aggsB.sumOf(rowsB[0], pool()));
  const auto [total, count] = aggsB.avgOf(rowsB[0], pool());
  EXPECT_EQ(30.0, total);
  EXPECT_EQ(2, count);
  EXPECT_EQ(10, aggsB.minOf(rowsB[0], pool()));

  EXPECT_TRUE(aggsB.minIsNull(rowsB[1], pool()));
}

// Checkpointing registered but empty states round-trips as an empty
// stream: restore leaves every state at its miss semantics.
TEST_F(StateBackendTest, snapshotRestoreEmptyStates) {
  HeapKeyedStateBackend backendA(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  backendA.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "value", sharedInt64Serializer(), pool()));
  backendA.getOrCreateListState<VoidNamespace>(
      ListStateDescriptor<int64_t>("list", int64Serializer(), pool()));
  const auto bytes = backendA.snapshotBytes();

  HeapKeyedStateBackend backendB(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorB(backendB.keyIndex(), {0});
  auto valueState = backendB.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "value", sharedInt64Serializer(), pool()));
  auto listState = backendB.getOrCreateListState<VoidNamespace>(
      ListStateDescriptor<int64_t>("list", int64Serializer(), pool()));
  backendB.restoreBytes(bytes);
  EXPECT_EQ(bytes, backendB.snapshotBytes());

  auto key = probeKeys(selectorB, {42})[0];
  const VoidNamespace ns;
  EXPECT_FALSE(valueState->value(key, ns).has_value());
  EXPECT_TRUE(listState->get(key, ns).empty());
}

// One descriptor name is one state: registering a second type under a used
// name fails instead of returning a mistyped handle.
TEST_F(StateBackendTest, backendRejectsNameReuseAcrossTypes) {
  HeapKeyedStateBackend backend(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  backend.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "dup", sharedInt64Serializer(), pool()));
  EXPECT_THROW(
      backend.getOrCreateListState<VoidNamespace>(
          ListStateDescriptor<int64_t>("dup", int64Serializer(), pool())),
      VeloxException);
}

// The pre-generic interface of the base stays abstract-compatible but is
// not implemented on the heap backend until the operators migrate.
TEST_F(StateBackendTest, backendPreGenericInterfaceIsNyi) {
  HeapKeyedStateBackend backend(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeyedStateBackend& raw = backend;
  StateDescriptor descriptor("x");
  EXPECT_THROW(raw.getOrCreateValueState(descriptor), VeloxException);
  EXPECT_THROW(raw.createTimerService(nullptr), VeloxException);
}

// Out-of-range key-group configurations are rejected at construction.
TEST_F(StateBackendTest, backendRejectsInvalidKeyGroupRange) {
  EXPECT_THROW(
      (HeapKeyedStateBackend(
          {BIGINT()}, kMaxParallelism, 100, kMaxParallelism, pool())),
      VeloxException);
  EXPECT_THROW(
      (HeapKeyedStateBackend({BIGINT()}, kMaxParallelism, 0, 0, pool())),
      VeloxException);
}

// Restoring a checkpoint that contains a state the target backend has not
// registered fails before any entry is applied: one name is one state, and
// states must be registered before restore. Both source states carry data,
// and the target already holds its own entry under the same key, so a
// restore that applied the registered state before rejecting the unknown
// one would show up as a changed or appended list.
TEST_F(StateBackendTest, restoreRejectsUnknownState) {
  HeapKeyedStateBackend backendA(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorA(backendA.keyIndex(), {0});
  auto keysA = probeKeys(selectorA, {42, 43});
  auto listStateA = backendA.getOrCreateListState<VoidNamespace>(
      ListStateDescriptor<int64_t>("list", int64Serializer(), pool()));
  auto valueStateA = backendA.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "value", sharedInt64Serializer(), pool()));
  const VoidNamespace ns;
  listStateA->add(keysA[0], ns, 1);
  listStateA->add(keysA[0], ns, 2);
  listStateA->add(keysA[1], ns, 3);
  valueStateA->update(keysA[0], ns, std::make_shared<int64_t>(7));
  const auto bytes = backendA.snapshotBytes();

  HeapKeyedStateBackend backendB(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorB(backendB.keyIndex(), {0});
  auto keysB = probeKeys(selectorB, {42, 43});
  auto listStateB = backendB.getOrCreateListState<VoidNamespace>(
      ListStateDescriptor<int64_t>("list", int64Serializer(), pool()));
  listStateB->add(keysB[0], ns, 99);
  VELOX_ASSERT_THROW(
      backendB.restoreBytes(bytes),
      "Checkpoint contains state 'value' which is not registered; states "
      "must be registered before restore");
  // No partial restore: the target's own entry is unchanged and nothing
  // of the checkpoint's list landed, not even under the key only the
  // checkpoint knows.
  EXPECT_EQ((std::vector<int64_t>{99}), listStateB->get(keysB[0], ns));
  EXPECT_TRUE(listStateB->get(keysB[1], ns).empty());
}

// A stream whose key-group range does not overlap the backend's is skipped
// as a whole instead of failing the restore: on rescale the embedding
// layer hands every subtask the records of all old subtasks (the keyed
// records are opaque operator state to it), so a disjoint stream is the
// normal case. The skip is counted; an overlapping stream is applied and
// not counted.
TEST_F(StateBackendTest, restoreSkipsNonOverlappingStream) {
  HeapKeyedStateBackend backendA({BIGINT()}, kMaxParallelism, 4, 2, pool());
  backendA.getOrCreateListState<VoidNamespace>(
      ListStateDescriptor<int64_t>("list", int64Serializer(), pool()));
  const auto bytes = backendA.snapshotBytes();

  HeapKeyedStateBackend backendB({BIGINT()}, kMaxParallelism, 100, 28, pool());
  backendB.getOrCreateListState<VoidNamespace>(
      ListStateDescriptor<int64_t>("list", int64Serializer(), pool()));
  backendB.restoreBytes(bytes);
  EXPECT_EQ(1, backendB.skippedNonOverlappingStreams());
  // A running backend does not restore again (production restore is the
  // initialization step); a second disjoint stream lands on a fresh
  // backend and is counted there too.
  EXPECT_THROW(backendB.restoreBytes(bytes), VeloxException);
  HeapKeyedStateBackend backendB2({BIGINT()}, kMaxParallelism, 100, 28, pool());
  backendB2.getOrCreateListState<VoidNamespace>(
      ListStateDescriptor<int64_t>("list", int64Serializer(), pool()));
  backendB2.restoreBytes(bytes);
  EXPECT_EQ(1, backendB2.skippedNonOverlappingStreams());

  HeapKeyedStateBackend backendC({BIGINT()}, kMaxParallelism, 0, 8, pool());
  backendC.getOrCreateListState<VoidNamespace>(
      ListStateDescriptor<int64_t>("list", int64Serializer(), pool()));
  backendC.restoreBytes(bytes);
  EXPECT_EQ(0, backendC.skippedNonOverlappingStreams());
}

// A header with a zero key-group count is corruption, not an empty range:
// [64, 64) inside the local range would otherwise sneak past the overlap
// check (an empty range overlaps nothing) and restore nothing.
TEST_F(StateBackendTest, restoreRejectsZeroKeyGroupCount) {
  HeapKeyedStateBackend backend(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  backend.getOrCreateListState<VoidNamespace>(
      ListStateDescriptor<int64_t>("list", int64Serializer(), pool()));

  std::string bytes;
  CheckpointWriter writer(bytes);
  CheckpointHeader header;
  header.flags = kCheckpointFlagLittleEndian;
  header.maxParallelism = kMaxParallelism;
  header.startKeyGroup = kMaxParallelism / 2;
  header.numKeyGroups = 0;
  writeCheckpointHeader(writer, header);
  EXPECT_THROW(backend.restoreBytes(bytes), VeloxException);
}

// A key-group block whose entries do not belong to it is rejected at the
// entry level: each restored key's key group is cross-checked against the
// block label, so a mislabeled or reordered stream cannot place entries
// into the wrong key group's StateMap.
TEST_F(StateBackendTest, restoreRejectsEntryOutsideItsKeyGroupBlock) {
  HeapKeyedStateBackend backendA(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorA(backendA.keyIndex(), {0});
  auto listState = backendA.getOrCreateListState<VoidNamespace>(
      ListStateDescriptor<int64_t>("list", int64Serializer(), pool()));

  // A key outside key group 0; its entry rides in the block labeled 0.
  std::vector<std::optional<int64_t>> values(256);
  for (int64_t v = 0; v < 256; ++v) {
    values[v] = v;
  }
  const auto probed = probeKeys(selectorA, values);
  size_t other = probed.size();
  for (size_t i = 0; i < probed.size(); ++i) {
    if (probed[i].keyGroup() != 0) {
      other = i;
      break;
    }
  }
  ASSERT_LT(other, probed.size());

  const auto keySerializer = backendA.keyIndex().keySerializer();
  auto nsSerializer = NamespaceSerializerTraits<VoidNamespace>::create();
  ValueSerializer<int64_t> elementSerializer;
  std::string payload;
  CheckpointWriter payloadWriter(payload);
  payloadWriter.writeInt32(1);
  payloadWriter.writeBytes(elementSerializer.serialize(7));

  std::string bytes;
  CheckpointWriter writer(bytes);
  CheckpointHeader header;
  header.flags = kCheckpointFlagLittleEndian | kCheckpointFlagCrcTrailer;
  header.maxParallelism = kMaxParallelism;
  header.startKeyGroup = 0;
  header.numKeyGroups = kMaxParallelism;
  writeCheckpointHeader(writer, header);
  writer.writeBytes(keySerializer->schemaId());
  writer.writeUInt32(1);
  writer.writeBytes("list");
  writer.writeBytes(
      backendA.registry().find("list")->metadata().namespaceType.schemaId);
  writer.writeBytes(backendA.registry().find("list")->metadata().valueSchemaId);
  writer.writeUInt32(0);
  writer.writeBytes("list");
  writer.writeInt32(1);
  writeEntryFrames(
      writer,
      nsSerializer->serialize(VoidNamespace::instance()),
      keySerializer->serialize(probed[other]),
      payload);
  writer.writeUInt32(checkpointCrc32(bytes));

  HeapKeyedStateBackend backendB(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  backendB.getOrCreateListState<VoidNamespace>(
      ListStateDescriptor<int64_t>("list", int64Serializer(), pool()));
  // The entry-level check fires (not a later stream check): the restored
  // key's group is not the block label.
  VELOX_ASSERT_THROW(backendB.restoreBytes(bytes), "rides in the block of");
}

// A sub-range backend picks its own key groups out of a wider checkpoint,
// the shape of a scale-up restore: the in-range entries restore, the rest
// of the stream is skipped, and a key of a foreign key group is rejected
// by the state table instead of mis-bucketing.
TEST_F(StateBackendTest, restorePicksSubRange) {
  const std::vector<std::optional<int64_t>> inputs = {
      0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15};
  HeapKeyedStateBackend backendA(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorA(backendA.keyIndex(), {0});
  auto keysA = probeKeys(selectorA, inputs);
  // Split the probed values by the half of the key-group space their keys
  // hash to, through the production grouping path.
  std::vector<size_t> low;
  std::vector<size_t> high;
  for (size_t i = 0; i < keysA.size() && (low.size() < 2 || high.size() < 2);
       ++i) {
    auto& half = keysA[i].keyGroup() < kMaxParallelism / 2 ? low : high;
    if (half.size() < 2) {
      half.push_back(i);
    }
  }
  ASSERT_EQ(2, low.size());
  ASSERT_EQ(2, high.size());

  auto valueStateA = backendA.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "value", sharedInt64Serializer(), pool()));
  const VoidNamespace ns;
  for (const auto i : low) {
    valueStateA->update(keysA[i], ns, std::make_shared<int64_t>(*inputs[i]));
  }
  for (const auto i : high) {
    valueStateA->update(keysA[i], ns, std::make_shared<int64_t>(*inputs[i]));
  }
  const auto bytes = backendA.snapshotBytes();

  // The upper half as its own backend, as a doubled parallelism would cut it.
  HeapKeyedStateBackend backendB({BIGINT()}, kMaxParallelism, 64, 64, pool());
  KeySelector selectorB(backendB.keyIndex(), {0});
  auto keysB = probeKeys(selectorB, inputs);
  auto valueStateB = backendB.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "value", sharedInt64Serializer(), pool()));
  backendB.restoreBytes(bytes);

  for (const auto i : high) {
    auto restored = valueStateB->value(keysB[i], ns);
    ASSERT_TRUE(restored.has_value());
    ASSERT_NE(nullptr, *restored);
    EXPECT_EQ(*inputs[i], **restored);
  }
  for (const auto i : low) {
    EXPECT_THROW(valueStateB->value(keysB[i], ns), VeloxException);
  }
}

// A wider backend restores two disjoint-range streams in sequence, the
// shape of a scale-down restore; the halves accumulate into one backend.
TEST_F(StateBackendTest, restoreAccumulatesStreams) {
  const std::vector<std::optional<int64_t>> inputs = {
      0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15};
  // Two backends over the two halves of the key-group space, as a halved
  // parallelism would cut it; each owns its key table.
  HeapKeyedStateBackend backendLow({BIGINT()}, kMaxParallelism, 0, 64, pool());
  KeySelector selectorLow(backendLow.keyIndex(), {0});
  auto keysLow = probeKeys(selectorLow, inputs);
  HeapKeyedStateBackend backendHigh(
      {BIGINT()}, kMaxParallelism, 64, 64, pool());
  KeySelector selectorHigh(backendHigh.keyIndex(), {0});
  auto keysHigh = probeKeys(selectorHigh, inputs);
  // Split the probed values by the half of the key-group space their keys
  // hash to, through the production grouping path.
  std::vector<size_t> low;
  std::vector<size_t> high;
  for (size_t i = 0; i < keysLow.size() && (low.size() < 2 || high.size() < 2);
       ++i) {
    auto& half = keysLow[i].keyGroup() < kMaxParallelism / 2 ? low : high;
    if (half.size() < 2) {
      half.push_back(i);
    }
  }
  ASSERT_EQ(2, low.size());
  ASSERT_EQ(2, high.size());

  auto valueStateLow = backendLow.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "value", sharedInt64Serializer(), pool()));
  auto valueStateHigh = backendHigh.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "value", sharedInt64Serializer(), pool()));
  const VoidNamespace ns;
  for (const auto i : low) {
    valueStateLow->update(
        keysLow[i], ns, std::make_shared<int64_t>(*inputs[i]));
  }
  for (const auto i : high) {
    valueStateHigh->update(
        keysHigh[i], ns, std::make_shared<int64_t>(*inputs[i]));
  }
  const auto bytesLow = backendLow.snapshotBytes();
  const auto bytesHigh = backendHigh.snapshotBytes();

  HeapKeyedStateBackend backendB(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorB(backendB.keyIndex(), {0});
  auto keysB = probeKeys(selectorB, inputs);
  auto valueStateB = backendB.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "value", sharedInt64Serializer(), pool()));
  // Two streams inside one begin / complete pair, as the walk restores
  // them.
  backendB.beginRestore();
  {
    BufferCheckpointSource source(bytesLow);
    backendB.restore(source);
  }
  {
    BufferCheckpointSource source(bytesHigh);
    backendB.restore(source);
  }
  backendB.completeRestore();

  for (const auto i : low) {
    auto restored = valueStateB->value(keysB[i], ns);
    ASSERT_TRUE(restored.has_value());
    ASSERT_NE(nullptr, *restored);
    EXPECT_EQ(*inputs[i], **restored);
  }
  for (const auto i : high) {
    auto restored = valueStateB->value(keysB[i], ns);
    ASSERT_TRUE(restored.has_value());
    ASSERT_NE(nullptr, *restored);
    EXPECT_EQ(*inputs[i], **restored);
  }
}

// Restore probes the backend's key table through its private door: a
// selector bound to the same table keeps its cached probe results and its
// cached results clean, and a restored key resolves to the very row a
// runtime probe resolves to.
TEST_F(StateBackendTest, restoreDoesNotDisturbBoundSelectors) {
  const VoidNamespace ns;

  HeapKeyedStateBackend backendX(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorX(backendX.keyIndex(), {0});
  auto keysX = probeKeys(selectorX, {42});
  auto listX = backendX.getOrCreateListState<VoidNamespace>(
      ListStateDescriptor<int64_t>("list", int64Serializer(), pool()));
  listX->add(keysX[0], ns, 7);
  const auto bytes = backendX.snapshotBytes();

  HeapKeyedStateBackend backendY(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorY(backendY.keyIndex(), {0});
  auto keysY = probeKeys(selectorY, {7});
  ASSERT_EQ(1, liveKeyRows(backendY));
  auto listY = backendY.getOrCreateListState<VoidNamespace>(
      ListStateDescriptor<int64_t>("list", int64Serializer(), pool()));

  // Restore lands key 42 in backendY's own table; selectorY's cached
  // results of its last probe were not touched by it.
  backendY.restoreBytes(bytes);
  EXPECT_EQ(1, selectorY.keys().size());
  EXPECT_EQ(1, selectorY.distinctKeys().size());
  EXPECT_EQ(1, selectorY.distinctOf().size());
  EXPECT_EQ(keysY[0].handle(), selectorY.keys()[0].handle());
  EXPECT_EQ(2, liveKeyRows(backendY));

  // A later probe sees the restored key as an existing row (no row is
  // created), and the restored entry is reachable through it.
  auto rekeys = probeKeys(selectorY, {42, 7});
  EXPECT_EQ(2, liveKeyRows(backendY));
  EXPECT_EQ((std::vector<int64_t>{7}), listY->get(rekeys[0], ns));
}

// The handler's checkpoint plane tolerates a backend that is not created
// (the factory returns null until the operators own typed backends).
TEST_F(StateBackendTest, handlerToleratesNullBackend) {
  StreamOperatorStateHandler handler(1, nullptr);
  handler.snapshotState(1);
  handler.notifyCheckpointComplete(1);
  handler.notifyCheckpointAborted(1);
}

// Backend parameters round-trip; plans written before the key-group fields
// existed deserialize with the defaults.
TEST_F(StateBackendTest, backendParametersRoundTrip) {
  auto parameters = std::make_shared<const KeyedStateBackendParameters>(
      StateBackendType::HEAP, "job", "op", 256, 10, 20);
  auto restored =
      KeyedStateBackendParameters::create(parameters->serialize(), nullptr);
  ASSERT_NE(nullptr, restored);
  EXPECT_EQ(StateBackendType::HEAP, restored->getBackendType());
  EXPECT_EQ("job", restored->getJobId());
  EXPECT_EQ("op", restored->getOperatorIdentifier());
  EXPECT_EQ(256, restored->getMaxParallelism());
  EXPECT_EQ(10, restored->getStartKeyGroup());
  EXPECT_EQ(20, restored->getNumKeyGroups());

  folly::dynamic legacy = folly::dynamic::object;
  legacy["jobId"] = "job";
  legacy["operatorId"] = "op";
  legacy["stateBackendType"] = static_cast<int32_t>(StateBackendType::HEAP);
  auto legacyRestored = KeyedStateBackendParameters::create(legacy, nullptr);
  ASSERT_NE(nullptr, legacyRestored);
  EXPECT_EQ(128, legacyRestored->getMaxParallelism());
  EXPECT_EQ(0, legacyRestored->getStartKeyGroup());
  EXPECT_EQ(128, legacyRestored->getNumKeyGroups());
}

// The keyed-state construction path an operator's initializeStateBackend
// runs: the plan contributes pure configuration (the StateKeySpec - key
// channels and key types), the task's state backend contributes the
// key-group numbers, and the keyed backend and its KeySelector are built
// at initialize time, in that order, from those two sources. The nine V1
// operators keep their plan-time partition() selectors until they migrate.
TEST_F(StateBackendTest, keyedStateBuiltAtInitializeFromSpecAndParameters) {
  const auto spec = std::make_shared<const StateKeySpec>(
      std::vector<column_index_t>{0}, std::vector<TypePtr>{BIGINT()});

  // The task-level backend, as StatefulTask::initStateBackend builds it.
  // The key-group configuration lives here and nowhere else.
  HashMapStateBackend taskBackend(
      std::make_shared<const KeyedStateBackendParameters>(
          StateBackendType::HEAP,
          "job",
          "op",
          kMaxParallelism,
          0,
          kMaxParallelism));
  const auto& parameters = taskBackend.parameters();

  // The operator side, in construction order: the keyed backend first
  // (the spec's key types, the parameters' key-group range), then a
  // selector bound to the backend's key table over the spec's channels.
  HeapKeyedStateBackend backend(
      spec->keyTypes(),
      parameters->getMaxParallelism(),
      parameters->getStartKeyGroup(),
      parameters->getNumKeyGroups(),
      pool());
  KeySelector selector(backend.keyIndex(), spec->keyChannels());

  // One source: maxParallelism exists only in the parameters; the
  // backend and its key table carry that number, and the selector keeps
  // no copy of its own - every key it hands out is built from the bound
  // table's value.
  EXPECT_EQ(parameters->getMaxParallelism(), backend.maxParallelism());
  EXPECT_EQ(
      parameters->getMaxParallelism(), backend.keyIndex().maxParallelism());
  // The selector probes the backend's own key table.
  EXPECT_EQ(backend.keyIndex().keyTypes(), selector.keyTypes());

  auto keys =
      probeKeys(selector, {kCollisionKeyA, kCollisionKeyB, kCollisionKeyA});
  ASSERT_EQ(3, keys.size());
  EXPECT_EQ(keys[0].handle(), keys[2].handle());
  EXPECT_NE(keys[0].handle(), keys[1].handle());
}

// The unified entry the keyed operators' initializeStateBackend calls:
// the plan's StateKeySpec and the task backend's parameters in, the
// operator's typed backend out. The key-group numbers on the built
// backend are exactly the parameters'; the key table is built from the
// spec's key types, so probing through it keeps the collision pair apart.
TEST_F(StateBackendTest, createKeyedStateBackendBuildsHeapBackend) {
  const StateKeySpec spec(
      std::vector<column_index_t>{0}, std::vector<TypePtr>{BIGINT()});
  HashMapStateBackend taskBackend(
      std::make_shared<const KeyedStateBackendParameters>(
          StateBackendType::HEAP, "job", "op", 256, 10, 20));

  auto backend = taskBackend.createKeyedStateBackend(spec, pool());

  EXPECT_EQ(256, backend->maxParallelism());
  EXPECT_EQ(10, backend->startKeyGroup());
  EXPECT_EQ(20, backend->numKeyGroups());
  EXPECT_EQ(256, backend->keyIndex().maxParallelism());

  KeySelector selector(backend->keyIndex(), spec.keyChannels());
  auto keys =
      probeKeys(selector, {kCollisionKeyA, kCollisionKeyB, kCollisionKeyA});
  ASSERT_EQ(3, keys.size());
  EXPECT_EQ(keys[0].handle(), keys[2].handle());
  EXPECT_NE(keys[0].handle(), keys[1].handle());
}

// A backendType with no engine behind it fails at the entry, at operator
// initialization, instead of silently producing a heap backend.
TEST_F(StateBackendTest, createKeyedStateBackendRejectsRocksdb) {
  const StateKeySpec spec(
      std::vector<column_index_t>{0}, std::vector<TypePtr>{BIGINT()});
  RocksDBStateBackend taskBackend(
      std::make_shared<const RocksDBKeyedStateBackendParameters>(
          StateBackendType::ROCKSDB,
          "job",
          "op",
          0 /* dbHandle */,
          0 /* readOptionHandle */,
          0 /* writeOptionHandle */,
          std::set<std::string>{},
          std::unordered_map<std::string, int64_t>{},
          std::unordered_map<std::string, std::string>{},
          std::unordered_map<std::string, TypePtr>{},
          std::unordered_map<std::string, TypePtr>{},
          std::unordered_map<std::string, TypePtr>{}));

  EXPECT_THROW(
      taskBackend.createKeyedStateBackend(spec, pool()), VeloxUserError);
}

// Global state (an empty key set) lives on key group 0: a subtask whose
// range does not start there fails at creation, where the cause is in
// view, instead of at the first state access.
TEST_F(
    StateBackendTest,
    createKeyedStateBackendRejectsGlobalStateOffKeyGroupZero) {
  const StateKeySpec spec({}, {});
  HashMapStateBackend taskBackendOff(
      std::make_shared<const KeyedStateBackendParameters>(
          StateBackendType::HEAP, "job", "op", 256, 10, 20));
  VELOX_ASSERT_THROW(
      taskBackendOff.createKeyedStateBackend(spec, pool()),
      "must run on the subtask owning key group 0");

  // The subtask that owns key group 0 builds it, and every probe lands
  // there.
  HashMapStateBackend taskBackendOn(
      std::make_shared<const KeyedStateBackendParameters>(
          StateBackendType::HEAP, "job", "op", 256, 0, 1));
  auto backend = taskBackendOn.createKeyedStateBackend(spec, pool());
  KeySelector selector(backend->keyIndex(), {});
  const auto keys = probeKeys(selector, {7});
  ASSERT_EQ(1, keys.size());
  EXPECT_EQ(0, keys[0].keyGroup());
}

// The keyed-state spec is plan data: it round-trips through the serde
// with its key channels and key column types intact.
TEST_F(StateBackendTest, stateKeySpecRoundTrip) {
  const StateKeySpec spec(
      std::vector<column_index_t>{0, 2},
      std::vector<TypePtr>{BIGINT(), VARCHAR()});
  const auto restored = StateKeySpec::create(spec.serialize(), nullptr);
  ASSERT_EQ(2, restored->keyChannels().size());
  EXPECT_EQ(0, restored->keyChannels()[0]);
  EXPECT_EQ(2, restored->keyChannels()[1]);
  ASSERT_EQ(2, restored->keyTypes().size());
  EXPECT_TRUE(spec.keyTypes()[0]->equivalent(*restored->keyTypes()[0]));
  EXPECT_TRUE(spec.keyTypes()[1]->equivalent(*restored->keyTypes()[1]));

  // A spec whose channels and types disagree is rejected at construction,
  // not midway through a probe.
  EXPECT_THROW(
      (StateKeySpec(
          std::vector<column_index_t>{0, 1}, std::vector<TypePtr>{BIGINT()})),
      VeloxException);
}

// Removing the last user entry of a map drops the stored map itself: the
// checkpoint bytes equal those of a backend that never stored a map for
// that key, so empty maps never reach a checkpoint.
TEST_F(StateBackendTest, mapRemoveLastUserEntryDropsStoredMap) {
  const VoidNamespace ns;

  HeapKeyedStateBackend backendX(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorX(backendX.keyIndex(), {0});
  auto keysX = probeKeys(selectorX, {kCollisionKeyA, kCollisionKeyB});
  auto mapX = backendX.getOrCreateMapState<VoidNamespace>(
      MapStateDescriptor<int64_t, int64_t>(
          "map", int64Serializer(), int64Serializer(), pool()));
  mapX->put(keysX[0], ns, 10, 100);
  mapX->put(keysX[1], ns, 30, 300);
  mapX->remove(keysX[0], ns, 10);

  HeapKeyedStateBackend backendY(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorY(backendY.keyIndex(), {0});
  auto keysY = probeKeys(selectorY, {kCollisionKeyA, kCollisionKeyB});
  auto mapY = backendY.getOrCreateMapState<VoidNamespace>(
      MapStateDescriptor<int64_t, int64_t>(
          "map", int64Serializer(), int64Serializer(), pool()));
  mapY->put(keysY[1], ns, 30, 300);

  EXPECT_EQ(backendY.snapshotBytes(), backendX.snapshotBytes());
}

// A key whose entries are all removed is physically reclaimed at the batch
// boundary and the next probe creates its row again, while a key that still
// holds an entry survives the boundary. (RowContainer never shrinks its
// allocated row count; the observables are the live-row count and the address
// reuse in the probeBorn test below.)
TEST_F(StateBackendTest, advanceReclaimsRemovedKeyRows) {
  HeapKeyedStateBackend backend(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selector(backend.keyIndex(), {0});
  auto keys = probeKeys(selector, {kCollisionKeyA, kCollisionKeyB});
  const VoidNamespace ns;
  auto valueState = backend.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "value", sharedInt64Serializer(), pool()));
  auto stored = std::make_shared<int64_t>(7);
  valueState->update(keys[0], ns, stored);
  valueState->update(keys[1], ns, stored);
  valueState->remove(keys[0], ns);

  backend.reclaim();
  ASSERT_EQ(1, liveKeyRows(backend));

  // Key A (input row 0) lost its only entry and was erased, and the probe
  // creates its row again; key B kept its entry and its row. The state of B
  // survives, A reads back empty over its fresh row.
  auto rekeys = probeKeys(selector, {kCollisionKeyA, kCollisionKeyB});
  EXPECT_EQ(2, liveKeyRows(backend));
  EXPECT_EQ(stored, *valueState->value(rekeys[1], ns));
  EXPECT_FALSE(valueState->value(rekeys[0], ns).has_value());
}

// A key row born at a probe but never written to any state is reclaimable at
// the next boundary, exactly like a key whose entries were all removed. The
// freed row is recycled through the container free list: the next distinct
// key lands at the same address and the allocated row count does not grow.
TEST_F(StateBackendTest, probeBornKeyNeverWrittenIsReclaimed) {
  HeapKeyedStateBackend backend(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selector(backend.keyIndex(), {0});
  auto keys = probeKeys(selector, {kCollisionKeyA});
  const auto* erasedRow = keys[0].handle();
  const auto numRowsBefore = keyRows(backend)->numRows();

  backend.reclaim();
  ASSERT_EQ(0, liveKeyRows(backend));

  auto rekeys = probeKeys(selector, {kCollisionKeyA});
  EXPECT_EQ(1, liveKeyRows(backend));
  EXPECT_EQ(erasedRow, rekeys[0].handle());
  EXPECT_EQ(numRowsBefore, keyRows(backend)->numRows());
}

// A key that goes to zero and back within one batch (entry removed, then
// re-added before the boundary) survives reclaim(): the dirty list is
// re-verified, not blindly erased.
TEST_F(StateBackendTest, removeAndReAddWithinBatchKeepsKey) {
  HeapKeyedStateBackend backend(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selector(backend.keyIndex(), {0});
  auto keys = probeKeys(selector, {kCollisionKeyA});
  const VoidNamespace ns;
  auto valueState = backend.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "value", sharedInt64Serializer(), pool()));
  valueState->update(keys[0], ns, std::make_shared<int64_t>(7));
  valueState->remove(keys[0], ns);
  auto rewritten = std::make_shared<int64_t>(9);
  valueState->update(keys[0], ns, rewritten);

  backend.reclaim();

  auto rekeys = probeKeys(selector, {kCollisionKeyA});
  EXPECT_EQ(1, liveKeyRows(backend));
  EXPECT_EQ(rewritten, *valueState->value(rekeys[0], ns));
}

// A key removed in one batch and re-added in the next gets a fresh row with
// a fresh refcount: after the re-add the row again survives boundaries.
TEST_F(StateBackendTest, removedKeyReAddedNextBatchRebuildsRow) {
  HeapKeyedStateBackend backend(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selector(backend.keyIndex(), {0});
  auto keys = probeKeys(selector, {kCollisionKeyA});
  const VoidNamespace ns;
  auto valueState = backend.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "value", sharedInt64Serializer(), pool()));
  valueState->update(keys[0], ns, std::make_shared<int64_t>(7));
  valueState->remove(keys[0], ns);
  backend.reclaim();
  ASSERT_EQ(0, liveKeyRows(backend));

  auto rekeys = probeKeys(selector, {kCollisionKeyA});
  EXPECT_EQ(1, liveKeyRows(backend));
  auto rewritten = std::make_shared<int64_t>(9);
  valueState->update(rekeys[0], ns, rewritten);
  backend.reclaim();

  auto rekeys2 = probeKeys(selector, {kCollisionKeyA});
  EXPECT_EQ(1, liveKeyRows(backend));
  EXPECT_EQ(rewritten, *valueState->value(rekeys2[0], ns));
}

// The refcount spans all states of the backend: a key with entries in two
// states is reclaimed only after both are gone.
TEST_F(StateBackendTest, keyWithEntriesInTwoStatesReclaimsWhenAllRemoved) {
  HeapKeyedStateBackend backend(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selector(backend.keyIndex(), {0});
  auto keys = probeKeys(selector, {kCollisionKeyA});
  const VoidNamespace ns;
  auto valueState = backend.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "value", sharedInt64Serializer(), pool()));
  auto mapState = backend.getOrCreateMapState<VoidNamespace>(
      MapStateDescriptor<int64_t, int64_t>(
          "map", int64Serializer(), int64Serializer(), pool()));
  valueState->update(keys[0], ns, std::make_shared<int64_t>(7));
  mapState->put(keys[0], ns, 10, 100);

  valueState->remove(keys[0], ns);
  backend.reclaim();
  auto rekeys = probeKeys(selector, {kCollisionKeyA});
  EXPECT_EQ(1, liveKeyRows(backend));

  // Removing the last user entry drops the map's table entry (the commit-2
  // behavior); that was the key's last reference.
  mapState->remove(rekeys[0], ns, 10);
  backend.reclaim();
  ASSERT_EQ(0, liveKeyRows(backend));
  auto rekeys2 = probeKeys(selector, {kCollisionKeyA});
  EXPECT_EQ(1, liveKeyRows(backend));
}

// snapshotBytes() runs the reclamation first: dead key rows never sit across a
// checkpoint barrier. The key whose entry survives the snapshot keeps its
// row; the key whose entry was removed before the snapshot is gone.
TEST_F(StateBackendTest, snapshotReclaimsDeadKeyRowsFirst) {
  HeapKeyedStateBackend backend(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selector(backend.keyIndex(), {0});
  auto keys = probeKeys(selector, {kCollisionKeyA, kCollisionKeyB});
  const VoidNamespace ns;
  auto valueState = backend.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "value", sharedInt64Serializer(), pool()));
  auto stored = std::make_shared<int64_t>(7);
  valueState->update(keys[0], ns, stored);
  valueState->update(keys[1], ns, stored);
  valueState->remove(keys[0], ns);

  backend.snapshotBytes();
  ASSERT_EQ(1, liveKeyRows(backend));

  auto rekeys = probeKeys(selector, {kCollisionKeyA, kCollisionKeyB});
  EXPECT_EQ(2, liveKeyRows(backend));
  EXPECT_EQ(stored, *valueState->value(rekeys[1], ns));
}

// Entries restored from a checkpoint count toward the key refcount like any
// other entry: the restore-born row survives reclaim() with its entry, and
// only removing the restored entry retires the row.
TEST_F(StateBackendTest, restoredEntriesCountTowardKeyRefcount) {
  HeapKeyedStateBackend backendX(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorX(backendX.keyIndex(), {0});
  auto keysX = probeKeys(selectorX, {kCollisionKeyA});
  const VoidNamespace ns;
  auto valueStateX = backendX.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "value", sharedInt64Serializer(), pool()));
  auto stored = std::make_shared<int64_t>(7);
  valueStateX->update(keysX[0], ns, stored);
  const auto bytes = backendX.snapshotBytes();

  // Side B never probes before restore; the restored key row is born through
  // the restore door and its refcount comes from the restored entry alone.
  HeapKeyedStateBackend backendY(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  auto valueStateY = backendY.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "value", sharedInt64Serializer(), pool()));
  backendY.restoreBytes(bytes);
  backendY.reclaim();
  ASSERT_EQ(1, liveKeyRows(backendY));

  KeySelector selectorY(backendY.keyIndex(), {0});
  auto keysY = probeKeys(selectorY, {kCollisionKeyA});
  EXPECT_EQ(1, liveKeyRows(backendY));
  auto restored = valueStateY->value(keysY[0], ns);
  ASSERT_TRUE(restored.has_value());
  ASSERT_NE(nullptr, *restored);
  EXPECT_EQ(*stored, **restored);

  valueStateY->remove(keysY[0], ns);
  backendY.reclaim();
  ASSERT_EQ(0, liveKeyRows(backendY));
  auto rekeysY = probeKeys(selectorY, {kCollisionKeyA});
  EXPECT_EQ(1, liveKeyRows(backendY));
}

// Many add/remove cycles pile the same row up in the dirty list (its birth
// plus every zero transition); one reclaim() must deduplicate before
// erasing - erasing twice would be a double free - and a second reclaim()
// over the emptied list is a no-op.
TEST_F(StateBackendTest, repeatedRemoveAddCyclesAdvanceOnceSafely) {
  HeapKeyedStateBackend backend(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selector(backend.keyIndex(), {0});
  auto keys = probeKeys(selector, {kCollisionKeyA});
  const VoidNamespace ns;
  auto valueState = backend.getOrCreateValueState<VoidNamespace>(
      ValueStateDescriptor<std::shared_ptr<int64_t>>(
          "value", sharedInt64Serializer(), pool()));
  for (int i = 0; i < 5; ++i) {
    valueState->update(keys[0], ns, std::make_shared<int64_t>(i));
    valueState->remove(keys[0], ns);
  }

  backend.reclaim();
  ASSERT_EQ(0, liveKeyRows(backend));
  auto rekeys = probeKeys(selector, {kCollisionKeyA});
  EXPECT_EQ(1, liveKeyRows(backend));

  // The re-probed row was never written, so the second reclaim retires it
  // again (no double free on the way) and the next probe creates it again.
  backend.reclaim();
  ASSERT_EQ(0, liveKeyRows(backend));
  auto rekeys2 = probeKeys(selector, {kCollisionKeyA});
  EXPECT_EQ(1, liveKeyRows(backend));
}

// The refcount is guarded: removing an entry that was never added underflows
// and fails loudly instead of silently corrupting the count.
TEST_F(StateBackendTest, keyRefcountUnderflowFailsLoud) {
  KeyTable table({BIGINT()}, kMaxParallelism, pool());
  auto key = table.probeKey({makeNullableFlatVector<int64_t>({5})});
  EXPECT_THROW(table.onEntryRemoved(key), VeloxException);
}

// The key serializer rejects unsupported key column types at construction
// instead of midway through a serialization.
TEST_F(StateBackendTest, serializerRejectsUnsupportedKeyType) {
  // The key table builds the key ops and codec at construction: an
  // unsupported key column type fails there, before any probe or
  // serialization could touch it.
  EXPECT_THROW(
      (KeyTable({ARRAY(BIGINT())}, kMaxParallelism, pool())), VeloxException);
}

// A corrupted shared-value null flag fails loudly instead of silently
// deserializing to null.
TEST_F(StateBackendTest, sharedValueCorruptNullFlagFailsLoud) {
  SharedPtrSerializer<int64_t> serializer(
      std::make_shared<ValueSerializer<int64_t>>());

  EXPECT_EQ(nullptr, serializer.deserialize(std::string(1, '\x00')));

  std::string payload(1, '\x01');
  const int64_t value = 7;
  payload.append(reinterpret_cast<const char*>(&value), sizeof(value));
  auto restored = serializer.deserialize(payload);
  ASSERT_NE(nullptr, restored);
  EXPECT_EQ(7, *restored);

  EXPECT_THROW(serializer.deserialize(std::string(1, '\x02')), VeloxException);
}

// Global state: a backend over an empty key set holds one key row that
// every probe maps to. An aggregating state under it accumulates across the
// whole input, survives a checkpoint round trip, and reclaim() never
// retires the key row - Flink's keyless aggregation shape.
TEST_F(StateBackendTest, globalAggregatingStateWithoutKeys) {
  SumAggregate sumA;
  HeapKeyedStateBackend backendA(
      {}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorA(backendA.keyIndex(), {});
  auto stateA = backendA.getOrCreateAggregatingState<VoidNamespace>(
      sumA.descriptor(pool()));

  const auto keysA = probeKeys(selectorA, {10, 20, std::nullopt});
  ASSERT_EQ(3, keysA.size());
  // One distinct key for the batch, carried by the first row; every row
  // maps to it.
  ASSERT_EQ(1, selectorA.distinctKeys().size());
  EXPECT_EQ(0, selectorA.distinctOf()[0]);
  EXPECT_EQ(0, selectorA.distinctOf()[1]);
  EXPECT_EQ(0, selectorA.distinctOf()[2]);
  // The entries are created by the first rows(): the operator's "new" for
  // the global key is the state's answer, as for any other key.
  bool created[3] = {false, false, false};
  std::vector<char*> rows(keysA.size(), nullptr);
  stateA->rows(
      folly::Range<const StateKeyHandle*>(keysA.data(), keysA.size()),
      VoidNamespace::instance(),
      rows.data(),
      created);
  EXPECT_TRUE(created[0]);
  EXPECT_FALSE(created[1]);
  EXPECT_FALSE(created[2]);
  ASSERT_EQ(1, sumA.initCount);
  EXPECT_EQ(rows[0], rows[1]);
  sumA.add(rows[0], makeNullableFlatVector<int64_t>({10}));
  sumA.add(rows[1], makeNullableFlatVector<int64_t>({20}));
  EXPECT_EQ(30, sumA.valueOf(rows[0], pool()));

  // The key row outlives the batch boundary: every probe maps to it, and
  // with the entries still there the next rows() finds them.
  backendA.reclaim();
  EXPECT_EQ(1, keyRows(backendA)->numRows());
  ASSERT_EQ(1, liveKeyRows(backendA));
  const auto keysAgain = probeKeys(selectorA, {30});
  bool createdAgain[1] = {true};
  stateA->rows(
      folly::Range<const StateKeyHandle*>(keysAgain.data(), 1),
      VoidNamespace::instance(),
      rows.data(),
      createdAgain);
  EXPECT_FALSE(createdAgain[0]);
  const auto bytes = backendA.snapshotBytes();

  SumAggregate sumB;
  HeapKeyedStateBackend backendB(
      {}, kMaxParallelism, 0, kMaxParallelism, pool());
  KeySelector selectorB(backendB.keyIndex(), {});
  auto stateB = backendB.getOrCreateAggregatingState<VoidNamespace>(
      sumB.descriptor(pool()));
  backendB.restoreBytes(bytes);

  const auto keysB = probeKeys(selectorB, {1});
  ASSERT_EQ(1, keysB.size());
  // Restored entries exist: the next rows() does not create them.
  bool createdB[1] = {true};
  char* rowB = nullptr;
  stateB->rows(
      folly::Range<const StateKeyHandle*>(keysB.data(), 1),
      VoidNamespace::instance(),
      &rowB,
      createdB);
  EXPECT_FALSE(createdB[0]);
  EXPECT_EQ(30, sumB.valueOf(rowB, pool()));
  EXPECT_EQ(1, keyRows(backendB)->numRows());
}

// The lifecycle entry points and their phase checks, through the base
// class: a snapshot while registering or running, a restore only between
// beginRestore and completeRestore, the idempotent repeats the walk relies
// on (a repeated beginRestore while restoring, a repeated completeRestore
// while running), and close() valid from every phase and once.
TEST_F(StateBackendTest, lifecyclePhaseMatrix) {
  HeapKeyedStateBackend backend(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  // A well-formed stream from a sibling backend, for the restore probes.
  HeapKeyedStateBackend sibling(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  const auto bytes = sibling.snapshotBytes();
  auto restore = [&] {
    BufferCheckpointSource source(bytes);
    backend.restore(source);
  };

  // Registering: snapshot allowed; restore refused (no restore begun);
  // completeRestore refused (nothing to complete).
  EXPECT_EQ(BackendPhase::kRegistering, backend.phase());
  EXPECT_FALSE(backend.snapshotBytes().empty());
  VELOX_ASSERT_THROW(restore(), "can only restore between");
  VELOX_ASSERT_THROW(backend.completeRestore(), "cannot complete a restore");

  // Restoring: beginRestore repeats as a no-op, snapshot refused, restore
  // allowed, and stays there until completeRestore.
  backend.beginRestore();
  backend.beginRestore();
  EXPECT_EQ(BackendPhase::kRestoring, backend.phase());
  VELOX_ASSERT_THROW(backend.snapshotBytes(), "cannot snapshot while");
  restore();
  restore();
  EXPECT_EQ(BackendPhase::kRestoring, backend.phase());

  // Running: completeRestore repeats as a no-op, snapshot allowed, a
  // second restore round refused.
  backend.completeRestore();
  backend.completeRestore();
  EXPECT_EQ(BackendPhase::kRunning, backend.phase());
  EXPECT_FALSE(backend.snapshotBytes().empty());
  VELOX_ASSERT_THROW(restore(), "can only restore between");
  VELOX_ASSERT_THROW(backend.beginRestore(), "cannot begin a restore while");

  // Closed: close repeats as a no-op, every other entry point refused.
  backend.close();
  backend.close();
  EXPECT_EQ(BackendPhase::kClosed, backend.phase());
  VELOX_ASSERT_THROW(backend.snapshotBytes(), "cannot snapshot while");
  VELOX_ASSERT_THROW(backend.beginRestore(), "cannot begin a restore while");
  VELOX_ASSERT_THROW(restore(), "can only restore between");
  VELOX_ASSERT_THROW(backend.completeRestore(), "cannot complete a restore");
}

// close() is valid from every phase: an operator's close() and its
// destructor both reach it, whatever the task got to.
TEST_F(StateBackendTest, closeIsValidFromEveryPhase) {
  HeapKeyedStateBackend registering(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  registering.close();
  EXPECT_EQ(BackendPhase::kClosed, registering.phase());

  HeapKeyedStateBackend restoring(
      {BIGINT()}, kMaxParallelism, 0, kMaxParallelism, pool());
  restoring.beginRestore();
  restoring.close();
  EXPECT_EQ(BackendPhase::kClosed, restoring.phase());
}

// A list storage the registry tests build: carries the meta it was given,
// stores nothing.
class FakeListStorage : public ListStateStorage {
 public:
  FakeListStorage(
      StateMeta meta,
      std::shared_ptr<NamespaceSerializer> nsSerializer)
      : ListStateStorage(std::move(nsSerializer)) {
    setMeta(std::move(meta));
  }

  std::vector<std::shared_ptr<const void>> get(
      const StateKeyHandle& /* key */,
      const Namespace& /* ns */) override {
    return {};
  }
  void add(
      const StateKeyHandle& /* key */,
      const Namespace& /* ns */,
      std::shared_ptr<const void> /* value */) override {}
  void remove(const StateKeyHandle& /* key */, const Namespace& /* ns */)
      override {}
  void clear() override {}
  void snapshotKeyGroup(int32_t /* keyGroupId */, CheckpointWriter&) override {}
  void restoreEntry(int32_t /* keyGroupId */, CheckpointReader&) override {}
};

// A value storage the registry tests build: carries the meta it was given,
// stores nothing.
class FakeValueStorage : public ValueStateStorage {
 public:
  FakeValueStorage(
      StateMeta meta,
      std::shared_ptr<NamespaceSerializer> nsSerializer)
      : ValueStateStorage(std::move(nsSerializer)) {
    setMeta(std::move(meta));
  }

  std::shared_ptr<const void> value(
      const StateKeyHandle& /* key */,
      const Namespace& /* ns */) override {
    return nullptr;
  }
  void update(
      const StateKeyHandle& /* key */,
      const Namespace& /* ns */,
      std::shared_ptr<const void> /* value */) override {}
  void remove(const StateKeyHandle& /* key */, const Namespace& /* ns */)
      override {}
  void clear() override {}
  void snapshotKeyGroup(int32_t /* keyGroupId */, CheckpointWriter&) override {}
  void restoreEntry(int32_t /* keyGroupId */, CheckpointReader&) override {}
};

// The registry registers what the factory built and nothing else: the
// factory runs only for a new name, a factory that throws or returns
// nothing leaves no registration behind, and a storage that does not carry
// the meta it was created under is refused before it is registered.
TEST_F(StateBackendTest, registryRegistersOnlyWhatTheFactoryBuilt) {
  StateRegistry registry;
  const auto nsSerializer = NamespaceSerializerTraits<VoidNamespace>::create();
  const ValueStateDescriptor<std::shared_ptr<int64_t>> descriptor(
      "v", sharedInt64Serializer(), pool());
  const auto meta =
      StateMeta::value(descriptor, *nsSerializer, sharedInt64Serializer());
  int factoryRuns = 0;

  // A factory that throws: the exception propagates, nothing is registered.
  EXPECT_THROW(
      registry.getOrCreate<ValueStateStorage>(
          meta,
          [&](const StateMeta&) -> std::shared_ptr<ValueStateStorage> {
            ++factoryRuns;
            VELOX_FAIL("the factory failed");
          }),
      VeloxException);
  EXPECT_EQ(1, factoryRuns);
  EXPECT_EQ(0, registry.size());
  EXPECT_EQ(nullptr, registry.find("v"));

  // A factory that returns no storage: refused, nothing registered.
  VELOX_ASSERT_THROW(
      registry.getOrCreate<ValueStateStorage>(
          meta,
          [](const StateMeta&) -> std::shared_ptr<ValueStateStorage> {
            return nullptr;
          }),
      "factory returned no storage");
  EXPECT_EQ(nullptr, registry.find("v"));

  // A storage under another meta than it was created with: refused before
  // registration, so no later caller can be served a mistyped state.
  const auto otherMeta =
      StateMeta::value(descriptor, *nsSerializer, int64Serializer());
  VELOX_ASSERT_THROW(
      registry.getOrCreate<ValueStateStorage>(
          meta,
          [&](const StateMeta&) -> std::shared_ptr<ValueStateStorage> {
            return std::make_shared<FakeValueStorage>(otherMeta, nsSerializer);
          }),
      "did not take the meta it was created with");
  EXPECT_EQ(nullptr, registry.find("v"));

  // The real thing: registered once, served twice under the same meta, the
  // factory not consulted again.
  const auto first = registry.getOrCreate<ValueStateStorage>(
      meta, [&](const StateMeta& m) -> std::shared_ptr<ValueStateStorage> {
        ++factoryRuns;
        return std::make_shared<FakeValueStorage>(m, nsSerializer);
      });
  ASSERT_NE(nullptr, first);
  EXPECT_EQ(2, factoryRuns);
  EXPECT_EQ(1, registry.size());
  EXPECT_EQ(first, registry.find("v"));
  EXPECT_EQ(
      first,
      registry.getOrCreate<ValueStateStorage>(
          meta, [&](const StateMeta&) -> std::shared_ptr<ValueStateStorage> {
            ++factoryRuns;
            return nullptr;
          }));
  EXPECT_EQ(2, factoryRuns);

  // The same name asked for as another storage family of the same kind:
  // refused, the factory not consulted.
  VELOX_ASSERT_THROW(
      registry.getOrCreate<HeapValueStateStorage>(
          meta,
          [](const StateMeta&) -> std::shared_ptr<HeapValueStateStorage> {
            return nullptr;
          }),
      "registered as another storage family");

  // The names come out in name order whatever the registration order.
  const auto listMeta = StateMeta::list(
      ListStateDescriptor<int64_t>("a", int64Serializer(), pool()),
      *nsSerializer,
      int64Serializer());
  registry.getOrCreate<ListStateStorage>(
      listMeta, [&](const StateMeta& m) -> std::shared_ptr<ListStateStorage> {
        return std::make_shared<FakeListStorage>(m, nsSerializer);
      });
  ASSERT_EQ(2, registry.statesByName().size());
  EXPECT_EQ("a", registry.statesByName()[0]->metadata().name);
  EXPECT_EQ("v", registry.statesByName()[1]->metadata().name);
  registry.clear();
  EXPECT_EQ(0, registry.size());
}

} // namespace
} // namespace facebook::velox::stateful
