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
#include "velox/experimental/stateful/rank/AppendOnlyTopNRanker.h"

#include <folly/Conv.h>
#include <folly/init/Init.h>
#include <gtest/gtest.h>

#include <map>
#include <optional>
#include <tuple>

#include "velox/buffer/Buffer.h"
#include "velox/common/base/Exceptions.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/memory/ByteStream.h"
#include "velox/common/memory/Scratch.h"
#include "velox/core/Expressions.h"
#include "velox/core/ITypedExpr.h"
#include "velox/core/PlanFragment.h"
#include "velox/core/PlanNode.h"
#include "velox/exec/Driver.h"
#include "velox/exec/HashPartitionFunction.h"
#include "velox/exec/PartitionFunction.h"
#include "velox/exec/TopN.h"
#include "velox/exec/TopNRowNumber.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/experimental/stateful/EmptyOperator.h"
#include "velox/experimental/stateful/RowKind.h"
#include "velox/experimental/stateful/StateKeySpec.h"
#include "velox/experimental/stateful/StatefulCalcOperator.h"
#include "velox/experimental/stateful/StatefulPlanNode.h"
#include "velox/experimental/stateful/StatefulPlanner.h"
#include "velox/experimental/stateful/StatefulTask.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/experimental/stateful/rank/CompactRowValue.h"
#include "velox/experimental/stateful/rank/TopNBuffer.h"
#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/KeyedStateBackend.h"
#include "velox/experimental/stateful/state/heap/HashMapStateBackend.h"
#include "velox/row/CompactRow.h"
#include "velox/serializers/PrestoSerializer.h"
#include "velox/type/Type.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/LazyVector.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::stateful::test {
namespace {

// Minimal exec::Operator stub for the collecting downstream operator (every
// downstream of a stateful operator chain is a collecting operator).
class CollectingExecOperator : public exec::Operator {
 public:
  explicit CollectingExecOperator(
      exec::DriverCtx* driverCtx,
      const std::string& planNodeId)
      : Operator(
            driverCtx,
            ROW({"c"}, {BIGINT()}),
            0,
            planNodeId,
            "CollectingExecOperator") {}

  bool needsInput() const override {
    return true;
  }

  void addInput(RowVectorPtr /*input*/) override {}

  RowVectorPtr getOutput() override {
    return nullptr;
  }

  exec::BlockingReason isBlocked(ContinueFuture* /*future*/) override {
    return exec::BlockingReason::kNotBlocked;
  }

  bool isFinished() override {
    return false;
  }
};

class CollectingOperator : public StatefulOperator {
 public:
  explicit CollectingOperator(
      exec::DriverCtx* driverCtx,
      const std::string& planNodeId)
      : StatefulOperator(
            std::make_unique<CollectingExecOperator>(driverCtx, planNodeId),
            std::vector<StatefulOperatorPtr>()) {}

  void addInput(StreamElementPtr input) override {
    collected_.push_back(std::static_pointer_cast<StreamRecord>(input));
  }

  void advance() override {}

  const std::vector<StreamRecordPtr>& collected() const {
    return collected_;
  }

 private:
  std::vector<StreamRecordPtr> collected_;
};

// A downstream operator owning a keyed state backend in the base class
// slot - the checkpoint walk's own door - the way the keyed operators do.
// Its phase shows whether the rank operator's lifecycle hooks forwarded
// the walk downstream (the rank backend itself stays outside the slot).
// It sits on the data path only to pass it on: its collector is its target.
class KeyedPhaseObserver : public StatefulOperator {
 public:
  KeyedPhaseObserver(
      exec::DriverCtx* driverCtx,
      const std::string& planNodeId,
      std::vector<StatefulOperatorPtr> targets,
      memory::MemoryPool* pool)
      : StatefulOperator(
            std::make_unique<CollectingExecOperator>(driverCtx, planNodeId),
            std::move(targets)),
        pool_(pool) {}

  void initializeStateBackend(StateBackend* stateBackend) override {
    keyedBackend_ = stateBackend->createKeyedStateBackend(
        StateKeySpec({0}, {BIGINT()}), pool_);
    StatefulOperator::initializeStateBackend(stateBackend);
  }

  // Rank emissions pass through to the collector behind.
  void addInput(StreamElementPtr input) override {
    for (auto& target : targets()) {
      target->addInput(input);
    }
  }

  void advance() override {}

  BackendPhase backendPhase() const {
    return keyedBackend_->phase();
  }

 private:
  memory::MemoryPool* pool_;
};

// One decoded changelog row of a test output: the Flink row kind, the k and
// v columns and the rank column when the plan outputs it. The v column type
// V is int64_t for the BIGINT/short-decimal fixtures, int32_t for DATE and
// int128_t for long decimal.
template <typename V>
struct TypedOutRow {
  int8_t kind = 0;
  int64_t k = 0;
  V v{};
  bool vNull = false;
  std::optional<int64_t> rank;
};

using OutRow = TypedOutRow<int64_t>;

template <typename V>
using TypedOutRows = std::vector<TypedOutRow<V>>;

using OutRows = TypedOutRows<int64_t>;

struct RankTestSpec {
  int64_t rankStart = 1;
  int64_t rankEnd = 2;
  std::vector<column_index_t> keyChannels = {0};
  std::vector<column_index_t> sortChannels = {1};
  std::vector<bool> ascending = {true};
  std::vector<bool> nullsFirst = {true};
  bool outputRankNumber = true;
  bool generateUpdateBefore = true;
  // The TopN cache bound crossing the plan: the
  // table.exec.rank.topn-cache-size row equivalent, default 10000
  // (ExecutionConfigOptions.java:501-505).
  int64_t cacheSize = 10000;
  // Null for the default (k, v) BIGINT fixture; the DECIMAL/DATE sort-key
  // tests supply their own (k, typed-column) row types.
  RowTypePtr inputTypeOverride;
};

} // namespace

// At named scope (not the anonymous namespace) so the friend declaration in
// AppendOnlyTopNRanker.h names this exact class.
class AppendOnlyTopNRankerTest : public exec::test::OperatorTestBase {
 protected:
  static constexpr uint32_t kMaxParallelism = 128;

  void SetUp() override {
    OperatorTestBase::SetUp();

    core::PlanFragment planFragment;
    planFragment.planNode = std::make_shared<core::ValuesNode>(
        core::PlanNodeId{"values"},
        std::vector<RowVectorPtr>{
            makeRowVector({makeFlatVector<int64_t>({1})})});
    executor_ = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    task_ = StatefulTask::create(
        "AppendOnlyTopNRankerTest_task",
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
    OperatorTestBase::TearDown();
  }

  RowTypePtr inputType() const {
    return ROW({"k", "v"}, {BIGINT(), BIGINT()});
  }

  RowTypePtr inputTypeOf(const RankTestSpec& spec) const {
    return spec.inputTypeOverride ? spec.inputTypeOverride : inputType();
  }

  static RowTypePtr outputTypeOf(
      const RowTypePtr& inputType,
      bool outputRankNumber) {
    if (outputRankNumber) {
      auto names = inputType->names();
      auto types = inputType->children();
      names.emplace_back("rn");
      types.emplace_back(BIGINT());
      return ROW(std::move(names), std::move(types));
    }
    return inputType;
  }

  // The sort specification of the spec as the core TopN child carries it:
  // FieldAccessTypedExpr keys named by the input column names and one
  // SortOrder (ascending, nullsFirst) per key - the planner's shape.
  static std::pair<
      std::vector<core::FieldAccessTypedExprPtr>,
      std::vector<core::SortOrder>>
  sortSpecOf(const RankTestSpec& spec, const RowTypePtr& inType) {
    std::vector<core::FieldAccessTypedExprPtr> sortKeys;
    std::vector<core::SortOrder> sortOrders;
    for (size_t i = 0; i < spec.sortChannels.size(); ++i) {
      sortKeys.push_back(std::make_shared<core::FieldAccessTypedExpr>(
          inType->childAt(spec.sortChannels[i]),
          inType->nameOf(spec.sortChannels[i])));
      sortOrders.emplace_back(spec.ascending[i], spec.nullsFirst[i]);
    }
    return {std::move(sortKeys), std::move(sortOrders)};
  }

  // Builds the upstream three-piece ranker plan of one spec: the core TopN
  // child (TopNRowNumberNode or TopNNode - the sort specification and the
  // rankEnd carrier) under a StreamTopNNode carrying the rank start, the
  // StateKeySpec (the partition key channels) and the input type.
  // 'rowNumberChild' picks the child shape; it pairs with outputRankNumber
  // unless a construction-check test breaks the pairing on purpose.
  std::shared_ptr<const StreamTopNNode> makeNodeWithChild(
      const RankTestSpec& spec,
      const std::string& planNodeId,
      bool rowNumberChild) const {
    const auto inType = inputTypeOf(spec);
    std::vector<column_index_t> keyChannels;
    std::vector<TypePtr> keyTypes;
    for (const auto channel : spec.keyChannels) {
      keyChannels.push_back(channel);
      keyTypes.push_back(inType->childAt(channel));
    }
    auto [sortKeys, sortOrders] = sortSpecOf(spec, inType);
    auto empty = std::make_shared<EmptyNode>(inType);
    core::PlanNodePtr topN;
    if (rowNumberChild) {
      topN = std::make_shared<core::TopNRowNumberNode>(
          core::PlanNodeId{planNodeId + "-topn"},
          // partitionKeys: the partition lives in the StateKeySpec
          std::vector<core::FieldAccessTypedExprPtr>{},
          std::move(sortKeys),
          std::move(sortOrders),
          std::nullopt,
          static_cast<int32_t>(spec.rankEnd),
          std::move(empty));
    } else {
      topN = std::make_shared<core::TopNNode>(
          core::PlanNodeId{planNodeId + "-topn"},
          std::move(sortKeys),
          std::move(sortOrders),
          static_cast<int32_t>(spec.rankEnd),
          false,
          std::move(empty));
    }
    return std::make_shared<const StreamTopNNode>(
        core::PlanNodeId{planNodeId},
        std::move(topN),
        // The upstream sortKeySelectorSpec field: carried as the hash spec
        // over the sort channels, zero consumption on this path.
        std::make_shared<exec::HashPartitionFunctionSpec>(
            inType, spec.sortChannels),
        outputTypeOf(inType, spec.outputRankNumber),
        spec.generateUpdateBefore,
        spec.outputRankNumber,
        spec.cacheSize,
        spec.rankStart,
        std::make_shared<const StateKeySpec>(
            std::move(keyChannels), std::move(keyTypes)),
        inType);
  }

  std::shared_ptr<const StreamTopNNode> makeNode(
      const RankTestSpec& spec,
      const std::string& planNodeId) const {
    return makeNodeWithChild(spec, planNodeId, spec.outputRankNumber);
  }

  // Unique plan node id per chain: several chains share one task in the
  // LRU comparison tests, and operators name their memory pools after the
  // plan node id + operator id.
  static int nextChainId() {
    static std::atomic<int> nextChain{0};
    return nextChain.fetch_add(1);
  }

  std::unique_ptr<HashMapStateBackend> makeStateBackend(
      uint32_t startKeyGroup,
      uint32_t numKeyGroups) {
    return std::make_unique<HashMapStateBackend>(
        std::make_shared<const KeyedStateBackendParameters>(
            StateBackendType::HEAP,
            "job",
            "rank",
            kMaxParallelism,
            startKeyGroup,
            numKeyGroups));
  }

  // Builds a full rank chain: AppendOnlyTopNRanker with one collecting
  // downstream operator, initialized the production way (initialize then
  // initializeStateBackend, as StatefulPlanner does). The wrapped
  // operator is the EmptyOperator placeholder the constructor builds - the
  // production shape of StatefulPlanner::transformStreamRankOperator (no
  // checkpoint plane). With 'keyedTarget' the rank operator's target is a
  // KeyedPhaseObserver owning a keyed backend in the base class slot, and
  // the collector sits behind it.
  struct RankChain {
    std::unique_ptr<AppendOnlyTopNRanker> rank;
    CollectingOperator* collector;
    std::unique_ptr<HashMapStateBackend> backend;
    // Null unless the chain was built with a keyed target.
    KeyedPhaseObserver* keyedTarget = nullptr;
  };

  // The rank operator of 'spec' over 'targets', stopped right after
  // initialize() - the point StatefulPlanner hands the state backend over.
  std::unique_ptr<AppendOnlyTopNRanker> makeInitializedRank(
      const RankTestSpec& spec,
      const std::string& planNodeId,
      std::vector<StatefulOperatorPtr> targets) {
    auto rank = std::make_unique<AppendOnlyTopNRanker>(
        0, driverCtx_.get(), makeNode(spec, planNodeId), std::move(targets));
    rank->initialize();
    return rank;
  }

  RankChain makeChain(
      const RankTestSpec& spec,
      uint32_t startKeyGroup = 0,
      uint32_t numKeyGroups = kMaxParallelism,
      bool keyedTarget = false) {
    const auto planNodeId = fmt::format("rank-{}", nextChainId());
    auto backend = makeStateBackend(startKeyGroup, numKeyGroups);
    auto collector = std::make_unique<CollectingOperator>(
        driverCtx_.get(), planNodeId + "-collector");
    auto* collectorPtr = collector.get();
    std::vector<StatefulOperatorPtr> targets;
    KeyedPhaseObserver* keyedTargetPtr = nullptr;
    if (keyedTarget) {
      std::vector<StatefulOperatorPtr> observerTargets;
      observerTargets.push_back(std::move(collector));
      auto observer = std::make_unique<KeyedPhaseObserver>(
          driverCtx_.get(),
          planNodeId + "-keyed-target",
          std::move(observerTargets),
          pool());
      keyedTargetPtr = observer.get();
      targets.push_back(std::move(observer));
    } else {
      targets.push_back(std::move(collector));
    }
    auto rank = makeInitializedRank(spec, planNodeId, std::move(targets));
    rank->initializeStateBackend(backend.get());
    return RankChain{
        std::move(rank), collectorPtr, std::move(backend), keyedTargetPtr};
  }

  // A rank chain stopped right after initialize():
  // initializeStateBackend() has not run, so the operator owns no keyed
  // backend, no key selector and no state handle yet - what a failed
  // state backend initialization leaves behind for close().
  RankChain makeChainWithoutStateBackend(const RankTestSpec& spec) {
    const auto planNodeId = fmt::format("rank-{}", nextChainId());
    auto collector = std::make_unique<CollectingOperator>(
        driverCtx_.get(), planNodeId + "-collector");
    auto* collectorPtr = collector.get();
    std::vector<StatefulOperatorPtr> targets;
    targets.push_back(std::move(collector));
    auto rank = makeInitializedRank(spec, planNodeId, std::move(targets));
    return RankChain{std::move(rank), collectorPtr, nullptr, nullptr};
  }

  RowVectorPtr batch(const std::vector<std::pair<int64_t, int64_t>>& rows) {
    std::vector<int64_t> k;
    std::vector<int64_t> v;
    for (const auto& [key, value] : rows) {
      k.push_back(key);
      v.push_back(value);
    }
    return makeRowVector(
        {makeFlatVector<int64_t>(k), makeFlatVector<int64_t>(v)});
  }

  RowVectorPtr batchWithNullV(const std::vector<std::optional<int64_t>>& rows) {
    std::vector<int64_t> k;
    std::vector<std::optional<int64_t>> v;
    for (size_t i = 0; i < rows.size(); ++i) {
      k.push_back(1);
      v.push_back(rows[i]);
    }
    return makeRowVector(
        {makeFlatVector<int64_t>(k), makeNullableFlatVector<int64_t>(v)});
  }

  // A (k, v) batch with a nullable key column: the null partition key
  // rows (a null optional is a null key).
  RowVectorPtr nullableKeyBatch(
      const std::vector<std::pair<std::optional<int64_t>, int64_t>>& rows) {
    std::vector<std::optional<int64_t>> k;
    std::vector<int64_t> v;
    for (const auto& [key, value] : rows) {
      k.push_back(key);
      v.push_back(value);
    }
    return makeRowVector(
        {makeNullableFlatVector<int64_t>(k), makeFlatVector<int64_t>(v)});
  }

  // A (k1, k2, v) batch with two nullable key columns.
  RowVectorPtr nullableKey2Batch(
      const std::vector<
          std::tuple<std::optional<int64_t>, std::optional<int64_t>, int64_t>>&
          rows) {
    std::vector<std::optional<int64_t>> k1;
    std::vector<std::optional<int64_t>> k2;
    std::vector<int64_t> v;
    for (const auto& [a, b, value] : rows) {
      k1.push_back(a);
      k2.push_back(b);
      v.push_back(value);
    }
    return makeRowVector(
        {makeNullableFlatVector<int64_t>(k1),
         makeNullableFlatVector<int64_t>(k2),
         makeFlatVector<int64_t>(v)});
  }

  // A (k, v) batch whose v column is ROW(x BIGINT): one row per entry of
  // 'xs' (a null optional is a null field x), all under 'key'; the rows of
  // 'nullRows' carry a null ROW instead.
  RowVectorPtr rowKeyBatch(
      int64_t key,
      const std::vector<std::optional<int64_t>>& xs,
      const std::vector<vector_size_t>& nullRows = {}) {
    auto rows = std::make_shared<RowVector>(
        pool(),
        ROW({"x"}, {BIGINT()}),
        BufferPtr(nullptr),
        xs.size(),
        std::vector<VectorPtr>{makeNullableFlatVector<int64_t>(xs)});
    for (const auto row : nullRows) {
      rows->setNull(row, true);
    }
    return makeRowVector(std::vector<VectorPtr>{
        makeFlatVector<int64_t>(std::vector<int64_t>(xs.size(), key)), rows});
  }

  SimpleVectorPtr<int8_t> kinds(const std::vector<int8_t>& values) {
    auto buffer = AlignedBuffer::allocate<int8_t>(values.size(), pool());
    auto* raw = buffer->asMutable<int8_t>();
    for (size_t i = 0; i < values.size(); ++i) {
      raw[i] = values[i];
    }
    return std::make_shared<FlatVector<int8_t>>(
        pool(),
        TINYINT(),
        nullptr,
        values.size(),
        std::move(buffer),
        std::vector<BufferPtr>{});
  }

  // Every batch leaves zero pins behind (the pin/release pairing is the
  // RAII scope guard of one row's processing).
  void expectNoPins(const AppendOnlyTopNRanker& rank, const char* context) {
    const auto stats = rank.cache_->stats();
    EXPECT_EQ(0, stats.pinnedSize) << context;
    EXPECT_LE(stats.curSize, rank.lruCapacity_) << context;
  }

  void feed(AppendOnlyTopNRanker& rank, const RowVectorPtr& input) {
    rank.addInput(std::make_shared<StreamRecord>("rank", input));
    expectNoPins(rank, "after the batch");
  }

  // TIMESTAMP sort-key fixture: feeds the 018 data shape through the
  // optional presto round-trip and asserts the ts-ordered TopN changelog.
  void feedTsRowsAndAssertTopN(
      AppendOnlyTopNRanker& rank,
      CollectingOperator* collector,
      bool roundTrip);

  void feedWithKinds(
      AppendOnlyTopNRanker& rank,
      const RowVectorPtr& input,
      const std::vector<int8_t>& kindValues) {
    rank.addInput(
        std::make_shared<StreamRecord>("rank", input, kinds(kindValues)));
    expectNoPins(rank, "after the batch");
  }

  // Decodes records [fromRecord, end) of the collector; the collector keeps
  // its full history, so callers drain in slices as batches are fed. The v
  // column decodes as V (int64_t BIGINT/short-decimal, int32_t DATE,
  // int128_t long decimal).
  template <typename V>
  TypedOutRows<V> drainTyped(
      const CollectingOperator& collector,
      bool withRank,
      size_t fromRecord = 0) {
    TypedOutRows<V> rows;
    const auto& collected = collector.collected();
    for (size_t r = fromRecord; r < collected.size(); ++r) {
      const auto& record = collected[r];
      if (record->rowKind() == nullptr) {
        ADD_FAILURE() << "rank output record carries no row kinds";
        continue;
      }
      const auto& vector = record->record();
      auto kVector = vector->childAt(0)->as<SimpleVector<int64_t>>();
      auto vVector = vector->childAt(1)->as<SimpleVector<V>>();
      SimpleVector<int64_t>* rankVector = nullptr;
      if (withRank) {
        rankVector = vector->childAt(2)->as<SimpleVector<int64_t>>();
      }
      for (auto i = 0; i < vector->size(); ++i) {
        TypedOutRow<V> row;
        row.kind = record->rowKind()->valueAt(i);
        row.k = kVector->valueAt(i);
        row.vNull = vVector->isNullAt(i);
        if (!row.vNull) {
          row.v = vVector->valueAt(i);
        }
        if (rankVector != nullptr) {
          row.rank = rankVector->valueAt(i);
        }
        rows.push_back(row);
      }
    }
    return rows;
  }

  OutRows drain(
      const CollectingOperator& collector,
      bool withRank,
      size_t fromRecord = 0) {
    return drainTyped<int64_t>(collector, withRank, fromRecord);
  }

  template <typename V>
  std::string formatValue(const TypedOutRow<V>& row) const {
    if (row.vNull) {
      return "null";
    }
    if constexpr (std::is_same_v<V, int128_t>) {
      return folly::to<std::string>(row.v);
    } else {
      return std::to_string(row.v);
    }
  }

  template <typename V>
  std::string outRowsToString(const TypedOutRows<V>& rows) {
    std::string out;
    for (const auto& row : rows) {
      out += fmt::format(
          "[{} k={} v={} rn={}]",
          static_cast<int>(row.kind),
          row.k,
          formatValue(row),
          row.rank.has_value() ? std::to_string(*row.rank) : std::string("-"));
    }
    return out;
  }

  template <typename V>
  void expectTypedRows(
      const TypedOutRows<V>& actual,
      const TypedOutRows<V>& expected,
      const std::string& context) {
    if (testing::Test::HasFailure()) {
      return;
    }
    EXPECT_EQ(expected.size(), actual.size())
        << context << ": " << outRowsToString(actual);
    for (size_t i = 0; i < expected.size() && i < actual.size(); ++i) {
      EXPECT_EQ(expected[i].kind, actual[i].kind)
          << context << " row " << i << ": " << outRowsToString(actual);
      EXPECT_EQ(expected[i].k, actual[i].k)
          << context << " row " << i << ": " << outRowsToString(actual);
      EXPECT_EQ(expected[i].vNull, actual[i].vNull)
          << context << " row " << i << ": " << outRowsToString(actual);
      EXPECT_EQ(expected[i].v, actual[i].v)
          << context << " row " << i << ": " << outRowsToString(actual);
      EXPECT_EQ(expected[i].rank, actual[i].rank)
          << context << " row " << i << ": " << outRowsToString(actual);
    }
  }

  void expectOutRows(
      const OutRows& actual,
      const OutRows& expected,
      const std::string& context) {
    expectTypedRows<int64_t>(actual, expected, context);
  }

  // State introspection (friend access): the number of row values stored
  // under each key of 'keys' (one fresh probe per key), read back through
  // the list state handle the backend holds the values for.
  std::map<int64_t, size_t> storedRowCounts(
      AppendOnlyTopNRanker& rank,
      const std::vector<int64_t>& keys) {
    std::map<int64_t, size_t> counts;
    for (const auto key : keys) {
      rank.keySelector_->probe(batch({{key, 0}}));
      const auto values =
          rank.listState_->get(rank.keySelector_->keys()[0], rank.ns_);
      counts[key] = values.size();
    }
    return counts;
  }

  // The key group of 'key' (one fresh probe).
  uint32_t keyGroupOf(AppendOnlyTopNRanker& rank, int64_t key) {
    rank.keySelector_->probe(batch({{key, 0}}));
    return rank.keySelector_->keys()[0].keyGroup();
  }

  // The stored v values of 'key' in state order (one fresh probe) - the
  // full-prefix assertion of the offset-window tests reads the actual rows
  // through the row value decode.
  std::vector<int64_t> storedSortValues(
      AppendOnlyTopNRanker& rank,
      const std::vector<int64_t>& keys) {
    return storedSortValuesAs<int64_t>(rank, keys);
  }

  // The stored v values of 'keys' as V (the v column's type) through the
  // row value decode.
  template <typename V>
  std::vector<V> storedSortValuesAs(
      AppendOnlyTopNRanker& rank,
      const std::vector<int64_t>& keys) {
    std::vector<V> values;
    for (const auto key : keys) {
      rank.keySelector_->probe(batch({{key, 0}}));
      const auto stored = storedRowValuesOf(rank, key);
      if (stored.empty()) {
        continue;
      }
      const auto rows =
          decodeCompactRows(stored, rank.node_->inputType(), pool());
      auto vVector = rows->childAt(1)->as<SimpleVector<V>>();
      for (auto i = 0; i < rows->size(); ++i) {
        values.push_back(vVector->valueAt(i));
      }
    }
    return values;
  }

  // The stored row values of 'key' in state order (one fresh probe).
  std::vector<CompactRowValuePtr> storedRowValuesOf(
      AppendOnlyTopNRanker& rank,
      int64_t key) {
    rank.keySelector_->probe(batch({{key, 0}}));
    return rank.listState_->get(rank.keySelector_->keys()[0], rank.ns_);
  }

  // The number of row values stored under the key of the one-row probe
  // batch 'probeRow' (one fresh probe) - the key may carry null columns.
  size_t storedCountOf(
      AppendOnlyTopNRanker& rank,
      const RowVectorPtr& probeRow) {
    rank.keySelector_->probe(probeRow);
    return rank.listState_->get(rank.keySelector_->keys()[0], rank.ns_).size();
  }

  // The serialized cache keys of the keys of the one-row probe batches
  // 'probes' (friend access): one serialization per distinct key, the
  // cache entry identity of each key.
  std::vector<std::string> cacheKeysOf(
      AppendOnlyTopNRanker& rank,
      const std::vector<RowVectorPtr>& probes) {
    std::vector<std::string> keys;
    for (const auto& probe : probes) {
      rank.keySelector_->probe(probe);
      keys.push_back(rank.keyBytesFor(rank.keySelector_->keys()[0]));
    }
    rank.keyBytes_.clear();
    return keys;
  }

  // The text of a string-keyed output row: "[kind] <key text> v=<v> rn=<rank>",
  // the key quoted with every NUL byte written as \0 ("null" for a null key).
  std::vector<std::string> stringKeyRows(const CollectingOperator& collector) {
    std::vector<std::string> rows;
    for (const auto& record : collector.collected()) {
      const auto& vector = record->record();
      auto keyVector = vector->childAt(0)->as<SimpleVector<StringView>>();
      auto vVector = vector->childAt(1)->as<SimpleVector<int64_t>>();
      auto rankVector = vector->childAt(2)->as<SimpleVector<int64_t>>();
      for (auto i = 0; i < vector->size(); ++i) {
        std::string key = "null";
        if (!keyVector->isNullAt(i)) {
          const auto value = keyVector->valueAt(i);
          key = "\"";
          for (size_t b = 0; b < value.size(); ++b) {
            key += value.data()[b] == '\0' ? "\\0"
                                           : std::string(1, value.data()[b]);
          }
          key += "\"";
        }
        rows.push_back(fmt::format(
            "[{}] {} v={} rn={}",
            static_cast<int>(record->rowKind()->valueAt(i)),
            key,
            vVector->valueAt(i),
            rankVector->valueAt(i)));
      }
    }
    return rows;
  }

  // Weak references to the stored row values of 'key' in state order (one
  // fresh probe): the release assertions of the eviction test observe a
  // value's lifetime through them without keeping it alive.
  std::vector<std::weak_ptr<const CompactRowValue>> storedRowRefs(
      AppendOnlyTopNRanker& rank,
      int64_t key) {
    const auto stored = storedRowValuesOf(rank, key);
    return std::vector<std::weak_ptr<const CompactRowValue>>(
        stored.begin(), stored.end());
  }

  // The rank backend's checkpoint stream (friend access): the state-level
  // snapshot of the rank state, outside the operator-level walk.
  static std::string snapshotBytesOf(AppendOnlyTopNRanker& rank) {
    return rank.rankBackend_->snapshotBytes();
  }

  // Restores a checkpoint stream into the rank backend of a chain that
  // registered its state and has not run yet (friend access).
  static void restoreInto(
      AppendOnlyTopNRanker& rank,
      const std::string& bytes) {
    rank.rankBackend_->restoreBytes(bytes);
  }

  // Every row of the records [fromRecord, end) as "[kind] (column values)"
  // - the record-granular changelog comparison of the rescale-free
  // snapshot round trips.
  std::vector<std::string> recordRows(
      const CollectingOperator& collector,
      size_t fromRecord = 0) {
    std::vector<std::string> rows;
    const auto& collected = collector.collected();
    for (size_t r = fromRecord; r < collected.size(); ++r) {
      const auto& record = collected[r];
      for (auto i = 0; i < record->record()->size(); ++i) {
        rows.push_back(fmt::format(
            "[{}] {}",
            static_cast<int>(record->rowKind()->valueAt(i)),
            record->record()->toString(i)));
      }
    }
    return rows;
  }

  // The TopN cache entry count (friend access): every entry occupies one
  // slot, so the cache's current size is its entry count.
  size_t cacheEntriesOf(AppendOnlyTopNRanker& rank) {
    return rank.cache_->stats().curSize;
  }

  // The cache statistics snapshot (friend access): the hit/lookup and
  // pin/release assertions of the cache protocol test.
  SimpleLRUCacheStats cacheStatsOf(const AppendOnlyTopNRanker& rank) {
    return rank.cache_->stats();
  }

  size_t cacheMaxSizeOf(const AppendOnlyTopNRanker& rank) {
    return rank.cache_->maxSize();
  }

  // The lifecycle phase of the operator's own keyed backend (friend
  // access): the walk assertions of the checkpoint-boundary tests.
  static BackendPhase backendPhaseOf(const AppendOnlyTopNRanker& rank) {
    return rank.rankBackend_->phase();
  }

  // Whether the operator still holds its own keyed backend (friend
  // access): the precondition of the close-before-backend test.
  static bool holdsBackend(const AppendOnlyTopNRanker& rank) {
    return rank.rankBackend_ != nullptr;
  }

  // Whether the operator's own facilities are all released (friend
  // access): the backend, the key selector, the list state handle, the
  // batch row encoder and the cache - the release assertions of the
  // close() tests.
  static bool facilitiesReleased(const AppendOnlyTopNRanker& rank) {
    return rank.rankBackend_ == nullptr && rank.keySelector_ == nullptr &&
        rank.listState_ == nullptr && rank.encoder_ == nullptr &&
        rank.cache_ == nullptr;
  }

  // The StreamTopNNode the operator was built from (friend access): the
  // plan object the ranker holds, with its TopN child.
  static const std::shared_ptr<const StreamTopNNode>& topNNodeOf(
      const AppendOnlyTopNRanker& rank) {
    return rank.node_;
  }

  // The plan-derived operator spec snapshot (friend access): what the
  // operator read off the StreamTopNNode and its TopN child.
  struct SpecSnapshot {
    int64_t rankStart;
    int64_t rankEnd;
    bool hasOffset;
    bool outputRankNumber;
    size_t lruCapacity;
    std::vector<column_index_t> sortKeyChannels;
    std::vector<CompareFlags> sortFlags;
  };

  SpecSnapshot specOf(const AppendOnlyTopNRanker& rank) {
    return SpecSnapshot{
        rank.rankStart_,
        rank.rankEnd_,
        rank.hasOffset_,
        rank.outputRankNumber_,
        rank.lruCapacity_,
        rank.sortKeyChannels_,
        rank.sortFlags_};
  }

  std::shared_ptr<folly::CPUThreadPoolExecutor> executor_;
  std::shared_ptr<StatefulTask> task_;
  std::shared_ptr<exec::Driver> driver_;
  std::unique_ptr<exec::DriverCtx> driverCtx_;
};

// appendOnly input (no rowKind column): grouped TopN with the rank number,
// two batches, displacement chain + insert of the open rank. The expected
// changelog is carried over unchanged from the earlier implementation: the
// tree buffer and the row-container storage are drop-in replacements and
// must not change the emitted rows.
TEST_F(AppendOnlyTopNRankerTest, groupedTopNWithRankNumberAppendOnly) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  auto chain = makeChain(spec);

  feed(*chain.rank, batch({{1, 30}, {1, 20}}));
  OutRows expectedBatch1{
      {0, 1, 30, false, 1},
      {1, 1, 30, false, 1},
      {2, 1, 20, false, 1},
      {0, 1, 30, false, 2}};
  expectOutRows(drain(*chain.collector, true, 0), expectedBatch1, "batch1");

  feed(*chain.rank, batch({{1, 10}}));
  OutRows expectedBatch2{
      {1, 1, 20, false, 1},
      {2, 1, 10, false, 1},
      {1, 1, 30, false, 2},
      {2, 1, 20, false, 2}};
  expectOutRows(drain(*chain.collector, true, 1), expectedBatch2, "batch2");
}

// Explicit INSERT row kinds behave exactly like appendOnly.
TEST_F(AppendOnlyTopNRankerTest, explicitInsertKindsBehaveLikeAppendOnly) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  auto chain = makeChain(spec);

  auto input = batch({{1, 30}, {1, 20}});
  feedWithKinds(*chain.rank, input, {0, 0});
  OutRows expected{
      {0, 1, 30, false, 1},
      {1, 1, 30, false, 1},
      {2, 1, 20, false, 1},
      {0, 1, 30, false, 2}};
  expectOutRows(drain(*chain.collector, true), expected, "insert kinds");
}

// Mixed row kinds fail loud (the input must be insert-only).
TEST_F(AppendOnlyTopNRankerTest, mixedRowKindsFailLoud) {
  RankTestSpec spec;
  auto chain = makeChain(spec);
  auto input = batch({{1, 30}, {1, 20}, {1, 10}});
  EXPECT_THROW(feedWithKinds(*chain.rank, input, {0, 1, 2}), VeloxUserError);
}

// Grouped TopN with the rank number across multiple keys and batches with
// eviction (the displacement chain, every rank-bearing emission gated).
TEST_F(AppendOnlyTopNRankerTest, groupedTopNMultiKeyWithEviction) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  auto chain = makeChain(spec);

  feed(*chain.rank, batch({{1, 30}, {2, 50}, {1, 20}, {2, 40}}));
  feed(*chain.rank, batch({{1, 10}, {2, 60}}));

  OutRows expected{
      // batch1, row (1,30)
      {0, 1, 30, false, 1},
      // batch1, row (2,50)
      {0, 2, 50, false, 1},
      // batch1, row (1,20)
      {1, 1, 30, false, 1},
      {2, 1, 20, false, 1},
      {0, 1, 30, false, 2},
      // batch1, row (2,40)
      {1, 2, 50, false, 1},
      {2, 2, 40, false, 1},
      {0, 2, 50, false, 2},
      // batch2, row (1,10): displaces both, no +I (rank 3 out of range)
      {1, 1, 20, false, 1},
      {2, 1, 10, false, 1},
      {1, 1, 30, false, 2},
      {2, 1, 20, false, 2},
      // batch2, row (2,60): worse than the worst - rejected, no output
  };
  expectOutRows(drain(*chain.collector, true), expected, "multi key");
}

// Grouped TopN without the rank number: eviction emits -D of the retired
// row and +I of the new row.
TEST_F(AppendOnlyTopNRankerTest, groupedTopNWithoutRankNumberEvicts) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = false;
  spec.generateUpdateBefore = true;
  auto chain = makeChain(spec);

  feed(*chain.rank, batch({{1, 30}, {1, 20}}));
  feed(*chain.rank, batch({{1, 10}}));

  OutRows expected{
      {0, 1, 30, false, std::nullopt},
      {0, 1, 20, false, std::nullopt},
      {3, 1, 30, false, std::nullopt},
      {0, 1, 10, false, std::nullopt}};
  expectOutRows(drain(*chain.collector, false), expected, "no rank number");
}

// The offset window with the rank number: displacement pairs below
// rankStart are swallowed, in-window pairs survive, the tail insert enters
// the window as +I.
TEST_F(AppendOnlyTopNRankerTest, offsetWindowWithRowNumber) {
  RankTestSpec spec;
  spec.rankStart = 2;
  spec.rankEnd = 3;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  auto chain = makeChain(spec);

  feed(*chain.rank, batch({{1, 30}}));
  // The rank-1 tail insert lands below the window: the collector holds no
  // output record at all for this batch.
  EXPECT_TRUE(drain(*chain.collector, true).empty()) << "rank 1 is below";

  feed(*chain.rank, batch({{1, 20}}));
  OutRows expectedB2{{0, 1, 30, false, 2}};
  expectOutRows(drain(*chain.collector, true, 0), expectedB2, "tail enters");

  feed(*chain.rank, batch({{1, 10}}));
  OutRows expectedB3{
      {1, 1, 30, false, 2}, {2, 1, 20, false, 2}, {0, 1, 30, false, 3}};
  expectOutRows(drain(*chain.collector, true, 1), expectedB3, "displacement");

  feed(*chain.rank, batch({{1, 5}}));
  OutRows expectedB4{
      {1, 1, 20, false, 2},
      {2, 1, 10, false, 2},
      {1, 1, 30, false, 3},
      {2, 1, 20, false, 3}};
  expectOutRows(drain(*chain.collector, true, 2), expectedB4, "eviction");
}

// The offset window without the rank number still runs the with-row-number
// algorithm (the without-number eviction cannot filter inner ranks), emits
// no rank column and never -D.
TEST_F(AppendOnlyTopNRankerTest, offsetWindowWithoutRowNumber) {
  RankTestSpec spec;
  spec.rankStart = 2;
  spec.rankEnd = 3;
  spec.outputRankNumber = false;
  spec.generateUpdateBefore = true;
  auto chain = makeChain(spec);

  feed(*chain.rank, batch({{1, 30}}));
  EXPECT_TRUE(drain(*chain.collector, false).empty()) << "rank 1 is below";
  feed(*chain.rank, batch({{1, 20}}));
  OutRows expectedB2{{0, 1, 30, false, std::nullopt}};
  expectOutRows(drain(*chain.collector, false, 0), expectedB2, "tail enters");

  feed(*chain.rank, batch({{1, 10}}));
  OutRows expectedB3{
      {1, 1, 30, false, std::nullopt},
      {2, 1, 20, false, std::nullopt},
      {0, 1, 30, false, std::nullopt}};
  expectOutRows(drain(*chain.collector, false, 1), expectedB3, "displacement");

  feed(*chain.rank, batch({{1, 5}}));
  OutRows expectedB4{
      {1, 1, 20, false, std::nullopt},
      {2, 1, 10, false, std::nullopt},
      {1, 1, 30, false, std::nullopt},
      {2, 1, 20, false, std::nullopt}};
  expectOutRows(drain(*chain.collector, false, 2), expectedB4, "eviction");

  for (const auto& row : drain(*chain.collector, false)) {
    EXPECT_NE(3, row.kind) << "the offset window never emits -D";
  }
}

// The unpaired -U taxonomy of the offset window - in-window displacement
// emits (-U, +U) pairs, insufficient rows emit a bare +I,
// generateUpdateBefore=false emits +U only, and a row rejected by the
// full buffer emits nothing at all.
TEST_F(AppendOnlyTopNRankerTest, offsetWindowUpdateBeforeTaxonomy) {
  RankTestSpec spec;
  spec.rankStart = 2;
  spec.rankEnd = 3;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;

  // (1) In-window displacement: fill the window, then insert at rank 2 -
  // only (-U, +U) pairs, no tail +I, the rank-4 victim leaves silently.
  {
    auto chain = makeChain(spec);
    feed(*chain.rank, batch({{1, 40}, {1, 30}, {1, 10}}));
    feed(*chain.rank, batch({{1, 20}}));
    OutRows expected{// batch 1: the window fills up (rank-1 emissions gated)
                     {0, 1, 40, false, 2},
                     {1, 1, 40, false, 2},
                     {2, 1, 30, false, 2},
                     {0, 1, 40, false, 3},
                     // batch 2: pure in-window displacement pairs
                     {1, 1, 30, false, 2},
                     {2, 1, 20, false, 2},
                     {1, 1, 40, false, 3},
                     {2, 1, 30, false, 3}};
    expectOutRows(drain(*chain.collector, true), expected, "pairs");
  }

  // (2) Insufficient rows: the row entering the open window rank from
  // below emits +I without -U.
  {
    auto chain = makeChain(spec);
    feed(*chain.rank, batch({{1, 40}}));
    feed(*chain.rank, batch({{1, 30}}));
    OutRows expected{{0, 1, 40, false, 2}};
    expectOutRows(drain(*chain.collector, true), expected, "insufficient");
  }

  // (3) generateUpdateBefore=false: displacement emits +U only.
  {
    RankTestSpec noUbSpec = spec;
    noUbSpec.generateUpdateBefore = false;
    auto chain = makeChain(noUbSpec);
    feed(*chain.rank, batch({{1, 40}, {1, 30}}));
    feed(*chain.rank, batch({{1, 20}}));
    OutRows expected{
        {0, 1, 40, false, 2}, {2, 1, 30, false, 2}, {0, 1, 40, false, 3}};
    expectOutRows(drain(*chain.collector, true), expected, "no -U");
  }

  // (4) A row worse than the full buffer's worst is rejected: zero
  // emission - no -D, no -U, nothing.
  {
    auto chain = makeChain(spec);
    feed(*chain.rank, batch({{1, 40}, {1, 30}, {1, 10}}));
    const auto before = chain.collector->collected().size();
    feed(*chain.rank, batch({{1, 50}}));
    EXPECT_EQ(before, chain.collector->collected().size())
        << "the rejected row emitted nothing";
  }
}

// State boundary: the offset window keeps the full 1..rankEnd prefix in
// the state, not just the window width - rows below rankStart stay stored,
// rows beyond rankEnd are trimmed away.
TEST_F(AppendOnlyTopNRankerTest, offsetWindowStateKeepsFullPrefixUpToRankEnd) {
  RankTestSpec spec;
  spec.rankStart = 2;
  spec.rankEnd = 3;
  spec.outputRankNumber = true;
  auto chain = makeChain(spec);

  feed(*chain.rank, batch({{1, 40}, {1, 30}, {1, 10}, {1, 5}, {2, 7}}));

  auto counts = storedRowCounts(*chain.rank, {1, 2});
  EXPECT_EQ((std::map<int64_t, size_t>{{1, 3}, {2, 1}}), counts);
  for (const auto& [key, count] : counts) {
    EXPECT_LE(count, static_cast<size_t>(spec.rankEnd)) << "key " << key;
  }
  EXPECT_EQ(
      (std::vector<int64_t>{5, 10, 30}), storedSortValues(*chain.rank, {1}));
  EXPECT_EQ((std::vector<int64_t>{7}), storedSortValues(*chain.rank, {2}));
}

// Rows with the same sort key keep arrival order and get consecutive ranks
// (the multiset upper_bound tail insert).
TEST_F(AppendOnlyTopNRankerTest, sameSortKeyRowsKeepArrivalOrder) {
  RankTestSpec spec;
  spec.rankEnd = 3;
  spec.outputRankNumber = true;
  auto chain = makeChain(spec);

  feed(*chain.rank, batch({{1, 5}, {1, 5}, {1, 5}}));

  OutRows expected{
      {0, 1, 5, false, 1}, {0, 1, 5, false, 2}, {0, 1, 5, false, 3}};
  expectOutRows(drain(*chain.collector, true), expected, "ties");
}

// Null sort keys participate through the nullsFirst / nullsLast flag (the
// null rule of Flink's generateRowCompare).
TEST_F(AppendOnlyTopNRankerTest, nullSortKeyWithNullsFirst) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  spec.nullsFirst = {true};
  auto chain = makeChain(spec);

  feed(*chain.rank, batchWithNullV({std::nullopt, 5, std::nullopt}));

  // The third row (null) ties the first row's sort key, so it enters AFTER
  // the tie at rank 2 and displaces only the (1,5) row out of the range.
  OutRows expected{
      {0, 1, 0, true, 1},
      {0, 1, 5, false, 2},
      {1, 1, 5, false, 2},
      {2, 1, 0, true, 2}};
  expectOutRows(drain(*chain.collector, true, 0), expected, "nulls first");
}

TEST_F(AppendOnlyTopNRankerTest, nullSortKeyWithNullsLast) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.nullsFirst = {false};
  auto chain = makeChain(spec);

  feed(*chain.rank, batchWithNullV({5, std::nullopt, 3}));

  OutRows expected{
      {0, 1, 5, false, 1},
      {0, 1, 0, true, 2},
      // (1,3): better than 5 -> displaces both; the null falls out of range
      {1, 1, 5, false, 1},
      {2, 1, 3, false, 1},
      {1, 1, 0, true, 2},
      {2, 1, 5, false, 2}};
  expectOutRows(drain(*chain.collector, true), expected, "nulls last");
}

// A descending sort key does not flip the null terminal value - ORDER BY v
// DESC NULLS LAST keeps the nulls last (Flink generateRowCompare: the null
// ordering result is final).
TEST_F(AppendOnlyTopNRankerTest, descNullsTerminalNotFlippedByDescending) {
  RankTestSpec spec;
  spec.rankEnd = 3;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = false;
  spec.ascending = {false};
  spec.nullsFirst = {false};
  auto chain = makeChain(spec);

  feed(*chain.rank, batchWithNullV({5, std::nullopt, 3}));

  // v DESC NULLS LAST: 5, 3, null - the null sorts after every value
  // despite the descending direction.
  OutRows expected{
      {0, 1, 5, false, 1},
      {0, 1, 0, true, 2},
      {2, 1, 3, false, 2},
      {0, 1, 0, true, 3}};
  expectOutRows(drain(*chain.collector, true), expected, "desc nulls last");
}

// -U is gated by generateUpdateBefore.
TEST_F(AppendOnlyTopNRankerTest, updateBeforeGated) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = false;
  auto chain = makeChain(spec);

  feed(*chain.rank, batch({{1, 30}, {1, 20}}));

  OutRows expected{
      {0, 1, 30, false, 1}, {2, 1, 20, false, 1}, {0, 1, 30, false, 2}};
  expectOutRows(drain(*chain.collector, true), expected, "no -U");
}

// Flink TopNBuffer#checkSortKeyInBufferRange: a full buffer rejects a row
// that ties its worst sort key - only a strictly better row enters; the tie
// itself emits nothing.
TEST_F(AppendOnlyTopNRankerTest, fullBufferTieRejectedByRangeCheck) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = false;
  spec.generateUpdateBefore = true;
  auto chain = makeChain(spec);

  feed(*chain.rank, batch({{1, 30}, {1, 20}}));
  const auto recordsAfterFill = chain.collector->collected().size();
  // (1,30) ties the worst sort key of the full buffer (the buffer holds
  // 20 and 30): rejected, no output.
  feed(*chain.rank, batch({{1, 30}}));
  EXPECT_EQ(recordsAfterFill, chain.collector->collected().size())
      << "the tie on the full buffer emitted nothing";
  // A strictly better row enters: -D of the retired worst, +I of the new.
  feed(*chain.rank, batch({{1, 10}}));
  OutRows expectedTail{
      {3, 1, 30, false, std::nullopt}, {0, 1, 10, false, std::nullopt}};
  expectOutRows(
      drain(*chain.collector, false, 1), expectedTail, "strictly better");
}

// One batch whose later rows truncate rows that earlier rows of the same
// batch already emitted - the emission materialization must happen before
// the deferred eraseRows of the batch boundary, otherwise the emitted rows
// dangle. The 13-row sequence mirrors the e2e 017 changelog shape.
TEST_F(AppendOnlyTopNRankerTest, singleBatchEmitThenTruncate) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  auto chain = makeChain(spec);

  feed(*chain.rank, batch({{1, 40}, {1, 30}, {1, 20}, {1, 10}}));
  OutRows expected{
      // (1,40): open rank 1
      {0, 1, 40, false, 1},
      // (1,30): displaces to rank 2, tail +I
      {1, 1, 40, false, 1},
      {2, 1, 30, false, 1},
      {0, 1, 40, false, 2},
      // (1,20): in-window pairs, the rank-3 victim truncates silently
      {1, 1, 30, false, 1},
      {2, 1, 20, false, 1},
      {1, 1, 40, false, 2},
      {2, 1, 30, false, 2},
      // (1,10): in-window pairs, the rank-3 victim truncates silently
      {1, 1, 20, false, 1},
      {2, 1, 10, false, 1},
      {1, 1, 30, false, 2},
      {2, 1, 20, false, 2}};
  expectOutRows(drain(*chain.collector, true), expected, "emit then truncate");

  // The state holds exactly the in-window rows; the truncated rows left
  // both the tree and the list.
  EXPECT_EQ(
      (std::map<int64_t, size_t>{{1, 2}}), storedRowCounts(*chain.rank, {1}));
  EXPECT_EQ((std::vector<int64_t>{10, 20}), storedSortValues(*chain.rank, {1}));
}

// A row value is released with its last reference: the row evicted out of
// one batch leaves the tree and the state list, its -D emission is the last
// holder, and once that emission is materialized the value is gone - while
// the row still in the window stays alive. No row storage is reused: the
// next store is a fresh value.
TEST_F(AppendOnlyTopNRankerTest, evictedRowsReclaimedThroughFreeList) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = false;
  auto chain = makeChain(spec);

  feed(*chain.rank, batch({{1, 30}, {1, 20}}));
  const auto afterB1 = storedRowRefs(*chain.rank, 1);
  // The state list keeps the arrival order: (1,30) first, (1,20) second.
  ASSERT_EQ(2, afterB1.size());

  // (1,10) evicts (1,30): once the batch's -D emission is materialized,
  // nothing holds the evicted value - the stored (1,20) is unaffected.
  feed(*chain.rank, batch({{1, 10}}));
  EXPECT_TRUE(afterB1[0].expired()) << "the evicted (1,30) value";
  EXPECT_FALSE(afterB1[1].expired()) << "the stored (1,20) value";
  ASSERT_EQ(2, storedRowRefs(*chain.rank, 1).size());

  // (1,5) evicts (1,20): the same release once the batch is materialized.
  feed(*chain.rank, batch({{1, 5}}));
  EXPECT_TRUE(afterB1[0].expired());
  EXPECT_TRUE(afterB1[1].expired()) << "the evicted (1,20) value";
  ASSERT_EQ(2, storedRowRefs(*chain.rank, 1).size());

  // The changelog of the three batches (eviction path, no rank column).
  OutRows expected{
      {0, 1, 30, false, std::nullopt},
      {0, 1, 20, false, std::nullopt},
      {3, 1, 30, false, std::nullopt},
      {0, 1, 10, false, std::nullopt},
      {3, 1, 20, false, std::nullopt},
      {0, 1, 5, false, std::nullopt}};
  expectOutRows(drain(*chain.collector, false), expected, "evict then reuse");
}

// StreamTopNNode serde round trip: the upstream fields, the three new
// fields (rankStart, the nested StateKeySpec, inputType) and the core
// TopN child (the sort specification and the rankEnd carrier).
TEST_F(AppendOnlyTopNRankerTest, streamTopNNodeSerdeRoundTrip) {
  StatefulPlanNode::registerSerDe();
  core::PlanNode::registerSerDe();
  core::ITypedExpr::registerSerDe();
  exec::registerPartitionFunctionSerDe();
  Type::registerSerDe();

  RankTestSpec spec;
  spec.rankStart = 2;
  spec.rankEnd = 3;
  spec.keyChannels = {0};
  spec.sortChannels = {1, 0};
  spec.ascending = {true, false};
  spec.nullsFirst = {true, false};
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = false;
  spec.cacheSize = 777;
  auto node = makeNode(spec, "rank-serde");

  auto restored = std::dynamic_pointer_cast<const StreamTopNNode>(
      StreamTopNNode::create(node->serialize(), nullptr));
  ASSERT_NE(restored, nullptr);
  EXPECT_EQ(node->rankStart(), restored->rankStart());
  EXPECT_EQ(node->cacheSize(), restored->cacheSize());
  EXPECT_EQ(node->outputRankNumber(), restored->outputRankNumber());
  EXPECT_EQ(node->generateUpdateBefore(), restored->generateUpdateBefore());
  EXPECT_EQ(node->inputType()->toString(), restored->inputType()->toString());
  EXPECT_EQ(node->outputType()->toString(), restored->outputType()->toString());
  EXPECT_EQ(
      node->keyedStateSpec()->keyChannels(),
      restored->keyedStateSpec()->keyChannels());
  ASSERT_EQ(1, restored->keyedStateSpec()->keyTypes().size());
  EXPECT_EQ(
      node->inputType()->childAt(0)->toString(),
      restored->keyedStateSpec()->keyTypes()[0]->toString());

  // The TopN child survives the round trip as the same core node type with
  // the same sort specification and the same rankEnd (limit / count).
  const auto& topN = restored->topN();
  auto rowNumber =
      std::dynamic_pointer_cast<const core::TopNRowNumberNode>(topN);
  ASSERT_NE(rowNumber, nullptr);
  EXPECT_EQ(3, rowNumber->limit());
  EXPECT_TRUE(rowNumber->partitionKeys().empty());
  ASSERT_EQ(2, rowNumber->sortingKeys().size());
  EXPECT_EQ("v", rowNumber->sortingKeys()[0]->name());
  EXPECT_EQ("k", rowNumber->sortingKeys()[1]->name());
  EXPECT_TRUE(rowNumber->sortingOrders()[0].isAscending());
  EXPECT_TRUE(rowNumber->sortingOrders()[0].isNullsFirst());
  EXPECT_FALSE(rowNumber->sortingOrders()[1].isAscending());
  EXPECT_FALSE(rowNumber->sortingOrders()[1].isNullsFirst());
  // The child's source is the EmptyNode placeholder over the input type.
  ASSERT_EQ(1, rowNumber->sources().size());
  EXPECT_EQ(
      node->inputType()->toString(),
      rowNumber->sources()[0]->outputType()->toString());

  // The serialized plan carries the three new keys and stamps the nested
  // spec with the registry name (the Java mirror dispatches on it).
  auto obj = node->serialize();
  EXPECT_TRUE(obj.count("rankStart"));
  EXPECT_TRUE(obj.count("keyedStateSpec"));
  EXPECT_TRUE(obj.count("inputType"));
  EXPECT_EQ("StateKeySpec", obj["keyedStateSpec"]["name"].asString());
}

// The cacheSize plan field round-trips exactly, and a plan JSON without
// the key fails loud (the JSON is regenerated per task over JNI, there is
// no persisted format, so a missing key is a real field mismatch).
TEST_F(AppendOnlyTopNRankerTest, streamTopNNodeSerdeCacheSizeRequired) {
  StatefulPlanNode::registerSerDe();
  core::PlanNode::registerSerDe();
  core::ITypedExpr::registerSerDe();
  exec::registerPartitionFunctionSerDe();
  Type::registerSerDe();

  RankTestSpec spec;
  spec.rankEnd = 3;
  spec.cacheSize = 777;
  auto node = makeNode(spec, "rank-serde-cachesize");

  auto restored = std::dynamic_pointer_cast<const StreamTopNNode>(
      StreamTopNNode::create(node->serialize(), nullptr));
  ASSERT_NE(restored, nullptr);
  EXPECT_EQ(777, restored->cacheSize());

  // serialize() always writes the key; the read side is unconditional.
  auto obj = node->serialize();
  ASSERT_TRUE(obj.count("cacheSize"));

  // A plan JSON without the "cacheSize" key fails loud instead of
  // deserializing as the 10000 default.
  obj.erase("cacheSize");
  EXPECT_ANY_THROW(StreamTopNNode::create(obj, nullptr));

  // The three new keys are required the same way.
  for (const auto& key : {"rankStart", "keyedStateSpec", "inputType"}) {
    auto missing = node->serialize();
    missing.erase(key);
    EXPECT_ANY_THROW(StreamTopNNode::create(missing, nullptr)) << key;
  }
}

// Empty batch produces no output (addInput returns before any state work).
TEST_F(AppendOnlyTopNRankerTest, emptyBatchProducesNoOutput) {
  RankTestSpec spec;
  auto chain = makeChain(spec);
  feed(
      *chain.rank,
      makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{}),
           makeFlatVector<int64_t>(std::vector<int64_t>{})}));
  EXPECT_TRUE(chain.collector->collected().empty());
}

// Defense in depth: the Top1 rank range (ConstantRankRange(1,1)) is
// rejected at operator construction - the native Top1 branch is out of
// this version's boundary and the gluten translation rejects it first.
TEST_F(AppendOnlyTopNRankerTest, top1RejectedAtConstruction) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  spec.outputRankNumber = true;
  EXPECT_THROW(makeChain(spec), VeloxRuntimeError);
}

// The keyed-state spec and the plan contract are checked at operator
// construction instead of inside the first probe - every key channel must
// be a real input column, the TopN child shape must pair with
// outputRankNumber, and the output schema must match the rank column.
TEST_F(AppendOnlyTopNRankerTest, keyedStateSpecChecksAtConstruction) {
  auto makeOperator = [&](std::shared_ptr<const StreamTopNNode> node) {
    return std::make_unique<AppendOnlyTopNRanker>(
        0, driverCtx_.get(), node, std::vector<StatefulOperatorPtr>());
  };
  auto makeNodeWithKeyChannels = [&](std::vector<column_index_t> keyChannels,
                                     std::vector<TypePtr> keyTypes,
                                     const std::string& planNodeId) {
    RankTestSpec spec;
    spec.rankEnd = 2;
    spec.outputRankNumber = true;
    auto inType = inputType();
    return std::make_shared<const StreamTopNNode>(
        core::PlanNodeId{planNodeId},
        makeNode(spec, planNodeId + "-base")->topN(),
        std::make_shared<exec::HashPartitionFunctionSpec>(
            inType, spec.sortChannels),
        outputTypeOf(inType, true),
        true,
        true,
        10000,
        spec.rankStart,
        std::make_shared<const StateKeySpec>(
            std::move(keyChannels), std::move(keyTypes)),
        inType);
  };

  // A key channel past the last input column: outside the schema.
  EXPECT_THROW(
      makeOperator(makeNodeWithKeyChannels({3}, {BIGINT()}, "rank-bad-key-1")),
      VeloxRuntimeError);
  // A multi-channel spec with one out-of-schema channel: every channel
  // must be a real input column.
  EXPECT_THROW(
      makeOperator(makeNodeWithKeyChannels(
          {0, 2}, {BIGINT(), BIGINT()}, "rank-bad-key-2")),
      VeloxRuntimeError);
  // The real partition column constructs.
  EXPECT_NO_THROW(
      makeOperator(makeNodeWithKeyChannels({0}, {BIGINT()}, "rank-key-ok")));

  // The TopN child shape pairs with outputRankNumber: a TopNRowNumberNode
  // child under a no-rank-number plan, and a TopNNode child under a
  // rank-number plan, both fail loud.
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = false;
  EXPECT_THROW(
      makeOperator(makeNodeWithChild(spec, "rank-bad-child-1", true)),
      VeloxRuntimeError);
  spec.outputRankNumber = true;
  EXPECT_THROW(
      makeOperator(makeNodeWithChild(spec, "rank-bad-child-2", false)),
      VeloxRuntimeError);

  // The output schema must carry exactly one trailing rank column under
  // outputRankNumber, and equal the input otherwise.
  RankTestSpec noRank = spec;
  noRank.outputRankNumber = false;
  auto noRankNode = makeNode(noRank, "rank-bad-output-1");
  auto badOutput = std::make_shared<const StreamTopNNode>(
      core::PlanNodeId{"rank-bad-output-1-node"},
      noRankNode->topN(),
      noRankNode->sortKeySelectorSpec(),
      outputTypeOf(inputType(), true),
      true,
      false,
      10000,
      1,
      noRankNode->keyedStateSpec(),
      inputType());
  EXPECT_THROW(makeOperator(badOutput), VeloxRuntimeError);
}
// A null partition key is a key like any other: Flink's keyBy groups the
// rows of a null key into one group (a RowData key compares its null bits
// and bytes, so two null key columns are the same key - BinaryRowData
// equals/hashCode), the same grouping the keyed backend's probe gives a
// null key. The rows (NULL, 30) and (NULL, 20) share one TopN group - the
// second displaces the first - and a row of another key is another group.
TEST_F(AppendOnlyTopNRankerTest, nullPartitionKeyRowsShareOneGroup) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  auto chain = makeChain(spec);

  feed(*chain.rank, nullableKeyBatch({{std::nullopt, 30}, {std::nullopt, 20}}));
  EXPECT_EQ(
      (std::vector<std::string>{
          "[0] {null, 30, 1}",
          "[1] {null, 30, 1}",
          "[2] {null, 20, 1}",
          "[0] {null, 30, 2}"}),
      recordRows(*chain.collector))
      << "the two null-key rows share one group";

  // A row of key 1 is another group: it opens its own window, and the
  // null key's state keeps both of its rows.
  feed(*chain.rank, batch({{1, 10}}));
  EXPECT_EQ(
      (std::vector<std::string>{"[0] {1, 10, 1}"}),
      recordRows(*chain.collector, 1));
  EXPECT_EQ(
      2, storedCountOf(*chain.rank, nullableKeyBatch({{std::nullopt, 0}})));
  EXPECT_EQ(1, storedCountOf(*chain.rank, batch({{1, 0}})));

  // A third null-key row better than both displaces the group again: the
  // group kept running on its own state, not on key 1's.
  feed(*chain.rank, nullableKeyBatch({{std::nullopt, 5}}));
  EXPECT_EQ(
      (std::vector<std::string>{
          "[1] {null, 20, 1}",
          "[2] {null, 5, 1}",
          "[1] {null, 30, 2}",
          "[2] {null, 20, 2}"}),
      recordRows(*chain.collector, 2));
}

// A composite partition key groups column by column - a null column
// equals a null column and never equals a value - so (1, NULL), (NULL, 1),
// (NULL, NULL) and (1, 1) are four distinct groups and (1, NULL) seen
// twice is one group. The key is (k1, k2); v sorts.
TEST_F(AppendOnlyTopNRankerTest, nullPartitionKeyCompositeGroupsColumnwise) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  spec.keyChannels = {0, 1};
  spec.sortChannels = {2};
  spec.inputTypeOverride =
      ROW({"k1", "k2", "v"}, {BIGINT(), BIGINT(), BIGINT()});
  auto chain = makeChain(spec);

  feed(
      *chain.rank,
      nullableKey2Batch(
          {{1, std::nullopt, 30},
           {std::nullopt, 1, 40},
           {std::nullopt, std::nullopt, 50},
           {1, 1, 60},
           {1, std::nullopt, 20}}));
  EXPECT_EQ(
      (std::vector<std::string>{
          // (1, NULL): opens its group
          "[0] {1, null, 30, 1}",
          // (NULL, 1): another group
          "[0] {null, 1, 40, 1}",
          // (NULL, NULL): a third group - null equals null
          "[0] {null, null, 50, 1}",
          // (1, 1): a fourth group
          "[0] {1, 1, 60, 1}",
          // (1, NULL) again: the same group as the first row
          "[1] {1, null, 30, 1}",
          "[2] {1, null, 20, 1}",
          "[0] {1, null, 30, 2}"}),
      recordRows(*chain.collector));

  EXPECT_EQ(
      2, storedCountOf(*chain.rank, nullableKey2Batch({{1, std::nullopt, 0}})));
  EXPECT_EQ(
      1, storedCountOf(*chain.rank, nullableKey2Batch({{std::nullopt, 1, 0}})));
  EXPECT_EQ(
      1,
      storedCountOf(
          *chain.rank, nullableKey2Batch({{std::nullopt, std::nullopt, 0}})));
  EXPECT_EQ(1, storedCountOf(*chain.rank, nullableKey2Batch({{1, 1, 0}})));
}

// LRU replay of a null partition key: with a one-key cache every touch of
// another key evicts the null key's buffer, so each of its later rows
// replays the buffer from the state list - a chain that evicts on every
// touch emits the same changelog as a chain that never evicts, and the
// state keeps every row of the null key.
TEST_F(AppendOnlyTopNRankerTest, nullPartitionKeyLruReplayEquivariant) {
  const std::vector<RowVectorPtr> batches{
      nullableKeyBatch({{std::nullopt, 30}}),
      batch({{2, 100}}),
      nullableKeyBatch({{std::nullopt, 20}}),
      batch({{2, 101}}),
      nullableKeyBatch({{std::nullopt, 40}}),
      batch({{2, 102}}),
      nullableKeyBatch({{std::nullopt, 10}}),
      batch({{2, 99}}),
  };
  RankTestSpec evictingSpec;
  evictingSpec.rankEnd = 2;
  evictingSpec.outputRankNumber = true;
  evictingSpec.generateUpdateBefore = true;
  // Capacity 1: every touch of the other key evicts the previous one.
  evictingSpec.cacheSize = evictingSpec.rankEnd;
  auto evicting = makeChain(evictingSpec);
  RankTestSpec residentSpec = evictingSpec;
  residentSpec.cacheSize = 100000;
  auto resident = makeChain(residentSpec);
  for (const auto& rows : batches) {
    feed(*evicting.rank, rows);
    feed(*resident.rank, rows);
  }
  const auto evictingRows = recordRows(*evicting.collector);
  EXPECT_EQ(recordRows(*resident.collector), evictingRows)
      << "eviction replay equivalence over a null key";
  EXPECT_EQ(
      (std::vector<std::string>{
          "[0] {null, 30, 1}",
          "[0] {2, 100, 1}",
          "[1] {null, 30, 1}",
          "[2] {null, 20, 1}",
          "[0] {null, 30, 2}",
          "[0] {2, 101, 2}",
          // 40 is worse than the replayed worst row (30): rejected, as is
          // 102 for key 2.
          "[1] {null, 20, 1}",
          "[2] {null, 10, 1}",
          "[1] {null, 30, 2}",
          "[2] {null, 20, 2}",
          "[1] {2, 100, 1}",
          "[2] {2, 99, 1}",
          "[1] {2, 101, 2}",
          "[2] {2, 100, 2}"}),
      evictingRows);
  // Every null-key touch after the first was a miss (the other key evicted
  // it), i.e. every one replays the state list.
  EXPECT_EQ(0, cacheStatsOf(*evicting.rank).numHits);
  EXPECT_EQ(8, cacheStatsOf(*evicting.rank).numLookups);
  EXPECT_EQ(
      2, storedCountOf(*evicting.rank, nullableKeyBatch({{std::nullopt, 0}})));
  EXPECT_EQ(2, storedCountOf(*evicting.rank, batch({{2, 0}})));
}

// DECIMAL sort keys: ShortDecimal compares through the BIGINT kind, nulls
// follow the nullsFirst flag.
TEST_F(AppendOnlyTopNRankerTest, decimalSortKeys) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  spec.inputTypeOverride = ROW({"k", "d"}, {BIGINT(), DECIMAL(10, 2)});
  auto chain = makeChain(spec);

  // Unscaled int64 values: 10.50 -> 1050, 20.25 -> 2025, 5.75 -> 575.
  feed(*chain.rank, batch({{1, 1050}, {1, 2025}}));
  feed(*chain.rank, batch({{1, 575}}));
  OutRows expected{
      {0, 1, 1050, false, 1},
      {0, 1, 2025, false, 2},
      {1, 1, 1050, false, 1},
      {2, 1, 575, false, 1},
      {1, 1, 2025, false, 2},
      {2, 1, 1050, false, 2}};
  expectOutRows(drain(*chain.collector, true), expected, "short decimal");

  auto nullBatch = makeRowVector(
      {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
       makeNullableFlatVector<int64_t>(
           std::vector<std::optional<int64_t>>{std::nullopt}, DECIMAL(10, 2))});
  feed(*chain.rank, nullBatch);
  OutRows expectedNull{
      {1, 1, 575, false, 1},
      {2, 1, 0, true, 1},
      {1, 1, 1050, false, 2},
      {2, 1, 575, false, 2}};
  expectOutRows(
      drain(*chain.collector, true, 2), expectedNull, "short decimal null");
}

// LongDecimal compares through the HUGEINT kind with true int128
// magnitudes.
TEST_F(AppendOnlyTopNRankerTest, longDecimalSortKeys) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  spec.inputTypeOverride = ROW({"k", "d"}, {BIGINT(), DECIMAL(30, 2)});
  auto chain = makeChain(spec);

  const int128_t base = ((int128_t)1) << 70;
  auto row = [&](int64_t k, int128_t d) {
    return makeRowVector(
        {makeFlatVector<int64_t>(std::vector<int64_t>{k}),
         makeNullableFlatVector<int128_t>(
             std::vector<std::optional<int128_t>>{d}, DECIMAL(30, 2))});
  };

  feed(*chain.rank, row(1, base + 5));
  feed(*chain.rank, row(1, base + 10));
  feed(*chain.rank, row(1, base + 2));
  TypedOutRows<int128_t> expected{
      {0, 1, base + 5, false, 1},
      {0, 1, base + 10, false, 2},
      {1, 1, base + 5, false, 1},
      {2, 1, base + 2, false, 1},
      {1, 1, base + 10, false, 2},
      {2, 1, base + 5, false, 2}};
  expectTypedRows<int128_t>(
      drainTyped<int128_t>(*chain.collector, true), expected, "long decimal");

  // A magnitude below the high half still compares correctly.
  const int128_t lower = ((int128_t)1) << 69;
  feed(*chain.rank, row(1, lower + 100));
  TypedOutRows<int128_t> expectedLower{
      {1, 1, base + 2, false, 1},
      {2, 1, lower + 100, false, 1},
      {1, 1, base + 5, false, 2},
      {2, 1, base + 2, false, 2}};
  expectTypedRows<int128_t>(
      drainTyped<int128_t>(*chain.collector, true, 3),
      expectedLower,
      "long decimal high half");
}

// DATE sort keys compare through the INTEGER kind, nulls follow the
// nullsFirst flag.
TEST_F(AppendOnlyTopNRankerTest, dateSortKeys) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  spec.nullsFirst = {true};
  spec.inputTypeOverride = ROW({"k", "dt"}, {BIGINT(), DATE()});
  auto chain = makeChain(spec);

  feed(
      *chain.rank,
      makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeNullableFlatVector<int32_t>(
               std::vector<std::optional<int32_t>>{19450}, DATE())}));
  feed(
      *chain.rank,
      makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeNullableFlatVector<int32_t>(
               std::vector<std::optional<int32_t>>{19000}, DATE())}));
  TypedOutRows<int32_t> expected{
      {0, 1, 19450, false, 1},
      {1, 1, 19450, false, 1},
      {2, 1, 19000, false, 1},
      {0, 1, 19450, false, 2}};
  expectTypedRows<int32_t>(
      drainTyped<int32_t>(*chain.collector, true), expected, "date");

  feed(
      *chain.rank,
      makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeNullableFlatVector<int32_t>(
               std::vector<std::optional<int32_t>>{std::nullopt}, DATE())}));
  TypedOutRows<int32_t> expectedNull{
      {1, 1, 19000, false, 1},
      {2, 1, 0, true, 1},
      {1, 1, 19450, false, 2},
      {2, 1, 19000, false, 2}};
  expectTypedRows<int32_t>(
      drainTyped<int32_t>(*chain.collector, true, 2),
      expectedNull,
      "date null");
}

// A DOUBLE sort key follows Flink's generated comparator: a NaN compares
// equal to every value (neither > nor < holds), so with values 1.0, NaN,
// 2.0 and rankEnd 2 without the row number the NaN ties the stored 1.0,
// takes the open rank 2, and the 2.0 then ties the worst row (the NaN) and
// is rejected by the full buffer - no -D NaN / +I 2.0, the changelog holds
// exactly the two inserts (the eviction a NaN-above-numbers order would
// produce is the misalignment the review flagged).
TEST_F(AppendOnlyTopNRankerTest, nanSortKeyTiesEveryValueWithoutRowNumber) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = false;
  spec.generateUpdateBefore = true;
  spec.inputTypeOverride = ROW({"k", "v"}, {BIGINT(), DOUBLE()});
  auto chain = makeChain(spec);
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const auto doubleBatch = [&](int64_t key, std::vector<double> values) {
    std::vector<int64_t> k(values.size(), key);
    return makeRowVector(
        {makeFlatVector<int64_t>(k), makeFlatVector<double>(values)});
  };

  feed(*chain.rank, doubleBatch(1, {1.0}));
  feed(*chain.rank, doubleBatch(1, {nan}));
  feed(*chain.rank, doubleBatch(1, {2.0}));

  const auto out = drainTyped<double>(*chain.collector, false);
  ASSERT_EQ(2, out.size()) << "no third change for the 2.0";
  EXPECT_EQ(0, out[0].kind);
  EXPECT_EQ(1.0, out[0].v);
  EXPECT_EQ(0, out[1].kind);
  EXPECT_TRUE(std::isnan(out[1].v));
  EXPECT_EQ(2, chain.collector->collected().size())
      << "the rejected 2.0 produced no output record";
  const auto stored = storedSortValuesAs<double>(*chain.rank, {1});
  ASSERT_EQ(2, stored.size());
  EXPECT_EQ(1.0, stored[0]);
  EXPECT_TRUE(std::isnan(stored[1]));
}

// The same values with the row number, on a chain whose one-key cache
// makes every row of the key replay its buffer: the NaN ties the rank-1
// row and takes rank 2 as an insert (it does not displace the rank-1 row),
// and the 2.0 ties the replayed worst row (the NaN) and is rejected - the
// stored-side sort key of a NaN behaves like the input-side one.
TEST_F(AppendOnlyTopNRankerTest, nanSortKeyTiesEveryValueWithRowNumber) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  spec.inputTypeOverride = ROW({"k", "v"}, {BIGINT(), DOUBLE()});
  // Capacity 1: every touch of key 2 evicts key 1's buffer.
  spec.cacheSize = spec.rankEnd;
  auto chain = makeChain(spec);
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const auto doubleBatch = [&](int64_t key, std::vector<double> values) {
    std::vector<int64_t> k(values.size(), key);
    return makeRowVector(
        {makeFlatVector<int64_t>(k), makeFlatVector<double>(values)});
  };

  feed(*chain.rank, doubleBatch(1, {1.0}));
  feed(*chain.rank, doubleBatch(2, {7.0}));
  feed(*chain.rank, doubleBatch(1, {nan}));
  feed(*chain.rank, doubleBatch(2, {7.0}));
  feed(*chain.rank, doubleBatch(1, {2.0}));

  const auto out = drainTyped<double>(*chain.collector, true);
  // Key 2's second 7.0 ties its stored row and takes rank 2 as well.
  TypedOutRows<double> expected{
      {0, 1, 1.0, false, 1},
      {0, 2, 7.0, false, 1},
      {0, 1, 0.0, false, 2},
      {0, 2, 7.0, false, 2}};
  ASSERT_EQ(expected.size(), out.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    EXPECT_EQ(expected[i].kind, out[i].kind) << "row " << i;
    EXPECT_EQ(expected[i].k, out[i].k) << "row " << i;
    EXPECT_EQ(expected[i].rank, out[i].rank) << "row " << i;
  }
  EXPECT_EQ(1.0, out[0].v);
  EXPECT_TRUE(std::isnan(out[2].v)) << "the NaN row is the rank-2 insert";
  EXPECT_EQ(7.0, out[3].v);
  EXPECT_EQ(0, cacheStatsOf(*chain.rank).numHits);
}

// A ROW sort key compares its fields with Flink's nested convention -
// every nested level ascending with nulls first - whatever the channel's
// own flags: under ASC NULLS LAST, ROW(NULL) then ROW(1) appends the second
// row with +I rank 2 (the nested null sorts first, so ROW(1) is the worse
// row) instead of displacing the first row. A null ROW at the top level
// follows the channel's flags. The second half replays the key's buffer
// from the state (a one-key cache), so the stored-side extraction of a
// nested key runs on every comparison too.
TEST_F(AppendOnlyTopNRankerTest, rowSortKeyUsesFlinkNestedConvention) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  spec.nullsFirst = {false};
  spec.inputTypeOverride = ROW({"k", "v"}, {BIGINT(), ROW({"x"}, {BIGINT()})});
  auto chain = makeChain(spec);

  feed(*chain.rank, rowKeyBatch(1, {std::nullopt, 1}));
  EXPECT_EQ(
      (std::vector<std::string>{"[0] {1, {null}, 1}", "[0] {1, {1}, 2}"}),
      recordRows(*chain.collector))
      << "ROW(1) is appended with +I rank 2 under ASC NULLS LAST";

  // A null ROW is the worst row under NULLS LAST: the buffer is full, so
  // it is rejected and nothing is emitted.
  feed(*chain.rank, rowKeyBatch(1, {std::nullopt}, /*nullRows=*/{0}));
  EXPECT_EQ(2, recordRows(*chain.collector).size());

  // Replay: evict the key, then feed ROW(0). On the replayed buffer ROW(0)
  // lands between the two stored rows - the null field sorts first, so
  // ROW(NULL) < ROW(0) < ROW(1) - and takes rank 2, pushing ROW(1) out.
  RankTestSpec replaySpec = spec;
  replaySpec.cacheSize = spec.rankEnd;
  auto replay = makeChain(replaySpec);
  feed(*replay.rank, rowKeyBatch(1, {std::nullopt, 1}));
  feed(*replay.rank, rowKeyBatch(2, {5}));
  feed(*replay.rank, rowKeyBatch(1, {0}));
  EXPECT_EQ(
      (std::vector<std::string>{
          "[0] {1, {null}, 1}",
          "[0] {1, {1}, 2}",
          "[0] {2, {5}, 1}",
          "[1] {1, {1}, 2}",
          "[2] {1, {0}, 2}"}),
      recordRows(*replay.collector));
  // Only the second row of the first batch hit (the entry of the row
  // before it, same batch); every later touch of key 1 replayed.
  EXPECT_EQ(1, cacheStatsOf(*replay.rank).numHits);
}

// An ARRAY sort key compares through the same nested convention: the
// elements in index order with a null element first, then the length (the
// shorter array first); a null ARRAY at the top level follows the channel's
// flags. Every row of key 1 replays (a one-key cache and key 2 between the
// rows), so the stored-side extraction of a nested key runs on every
// comparison.
TEST_F(AppendOnlyTopNRankerTest, arraySortKeyUsesFlinkNestedConvention) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  spec.inputTypeOverride = ROW({"k", "v"}, {BIGINT(), ARRAY(BIGINT())});
  // Capacity 1: every touch of key 2 evicts key 1's buffer.
  spec.cacheSize = spec.rankEnd;
  auto chain = makeChain(spec);
  using Elem = std::optional<int64_t>;
  const auto arrayBatch = [&](int64_t key,
                              const std::vector<Elem>& array,
                              bool nullArray = false) {
    VectorPtr arrays =
        makeNullableArrayVector<int64_t>(std::vector<std::vector<Elem>>{array});
    if (nullArray) {
      arrays = makeArrayVector(
          std::vector<vector_size_t>{0},
          makeArrayVector<int64_t>({{}})->elements(),
          /*nulls=*/{0});
    }
    return makeRowVector(std::vector<VectorPtr>{
        makeFlatVector<int64_t>(std::vector<int64_t>{key}), arrays});
  };
  const auto arrayText = [&](const ArrayVector& arrays, vector_size_t row) {
    const auto* elements = arrays.elements()->as<SimpleVector<int64_t>>();
    const auto begin = arrays.offsetAt(row);
    const auto end = begin + arrays.sizeAt(row);
    if (arrays.isNullAt(row)) {
      return std::string("null");
    }
    std::string out = "[";
    for (auto i = begin; i < end; ++i) {
      if (i != begin) {
        out += ", ";
      }
      out +=
          elements->isNullAt(i) ? "null" : std::to_string(elements->valueAt(i));
    }
    return out + "]";
  };
  // Every output row of the collector as "[kind] [elements] rn=<rank>".
  const auto arrayRows = [&](const CollectingOperator& collector) {
    std::vector<std::string> rows;
    for (const auto& record : collector.collected()) {
      const auto* arrays = record->record()->childAt(1)->as<ArrayVector>();
      auto ranks = record->record()->childAt(2)->as<SimpleVector<int64_t>>();
      for (auto i = 0; i < record->record()->size(); ++i) {
        rows.push_back(fmt::format(
            "[{}] {} rn={}",
            static_cast<int>(record->rowKind()->valueAt(i)),
            arrayText(*arrays, i),
            ranks->valueAt(i)));
      }
    }
    return rows;
  };

  // [1, NULL] opens the window of key 1; [0] opens key 2's.
  feed(*chain.rank, arrayBatch(1, {Elem(1), std::nullopt}));
  feed(*chain.rank, arrayBatch(2, {Elem(0)}));
  // [1, 2] is worse than [1, NULL] (a null element sorts first): rank 2.
  feed(*chain.rank, arrayBatch(1, {Elem(1), Elem(2)}));
  // A second [0] for key 2 ties the stored row: rank 2.
  feed(*chain.rank, arrayBatch(2, {Elem(0)}));
  // [1] is better than both stored rows of key 1 (equal prefix, shorter):
  // it takes rank 1 and pushes both rows down; [1, 2] leaves the window.
  feed(*chain.rank, arrayBatch(1, {Elem(1)}));
  // [2] is worse than the worst stored row: rejected, and so is a third
  // [0] for the full key 2.
  feed(*chain.rank, arrayBatch(2, {Elem(0)}));
  feed(*chain.rank, arrayBatch(1, {Elem(2)}));
  // A null ARRAY is the best row under the channel's NULLS FIRST: rank 1.
  feed(*chain.rank, arrayBatch(2, {Elem(0)}));
  feed(*chain.rank, arrayBatch(1, {}, /*nullArray=*/true));

  EXPECT_EQ(
      (std::vector<std::string>{
          "[0] [1, null] rn=1",
          "[0] [0] rn=1",
          "[0] [1, 2] rn=2",
          "[0] [0] rn=2",
          "[1] [1, null] rn=1",
          "[2] [1] rn=1",
          "[1] [1, 2] rn=2",
          "[2] [1, null] rn=2",
          "[1] [1] rn=1",
          "[2] null rn=1",
          "[1] [1, null] rn=2",
          "[2] [1] rn=2"}),
      arrayRows(*chain.collector));
  EXPECT_EQ(0, cacheStatsOf(*chain.rank).numHits);
  EXPECT_EQ(2, storedCountOf(*chain.rank, arrayBatch(1, {Elem(0)})));
}

// Row value encode/decode round trip: one row per key over the full
// supported type set - fixed scalars, DECIMAL/DATE fixture kinds,
// TIMESTAMP, VARCHAR in the null / empty / short-inline / long-heap forms
// - encode->decode equivalence over the emission path (three keys, one row
// each, so the +I emissions read every column back with no displacement
// noise) and over the state list itself, then a displacement batch whose
// emissions re-read heap strings byte-exact. The timestamps come back at
// the micros the row value stores.
TEST_F(AppendOnlyTopNRankerTest, rowContainerRoundTripAllTypes) {
  RankTestSpec spec;
  spec.rankEnd = 3;
  spec.keyChannels = {0};
  spec.sortChannels = {1};
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  spec.inputTypeOverride =
      ROW({"k", "d", "dt", "s", "r", "dbl", "ts"},
          {BIGINT(),
           DECIMAL(10, 2),
           DATE(),
           VARCHAR(),
           REAL(),
           DOUBLE(),
           TIMESTAMP()});
  auto chain = makeChain(spec);

  const std::string emptyString = "";
  const std::string shortString = "short str";
  const std::string heapString =
      "a-72-byte-string-that-escapes-the-inline-window-"
      "and-lands-in-the-heap-buffer-of-the-vector";
  // The string locals outlive the feed: VectorMaker hands inline strings
  // to the vector as views into the std::string buffers, and the container
  // store copies the bytes into its own string heap during this
  // synchronous feed.
  feed(
      *chain.rank,
      makeRowVector(
          {makeFlatVector<int64_t>({1, 2, 3}),
           makeNullableFlatVector<int64_t>(
               {std::nullopt, 575, 1050}, DECIMAL(10, 2)),
           makeNullableFlatVector<int32_t>(
               {19450, std::nullopt, 19000}, DATE()),
           makeNullableFlatVector<std::string>(
               {std::optional<std::string>{emptyString},
                std::optional<std::string>{shortString},
                std::optional<std::string>{heapString}}),
           makeNullableFlatVector<float>({1.5f, std::nullopt, -2.25f}),
           makeNullableFlatVector<double>({std::nullopt, 3.25, -7.5}),
           makeFlatVector<Timestamp>(
               {Timestamp(1765000000, 123456789),
                Timestamp(0, 0),
                Timestamp(1765000003, 999999999)})}));

  // One +I per key with rank 1: the decode rebuilt every column - null
  // bits, empty string, short inline string, long heap string - value for
  // value; a timestamp comes back at the micros the row value stores (the
  // sub-microsecond part of the input is dropped).
  {
    const auto& collected = chain.collector->collected();
    ASSERT_EQ(1, collected.size());
    const auto& record = collected[0];
    ASSERT_NE(record->rowKind(), nullptr);
    ASSERT_EQ(3, record->rowKind()->size());
    auto kVector = record->record()->childAt(0)->as<SimpleVector<int64_t>>();
    auto dVector = record->record()->childAt(1)->as<SimpleVector<int64_t>>();
    auto dtVector = record->record()->childAt(2)->as<SimpleVector<int32_t>>();
    auto sVector = record->record()->childAt(3)->as<SimpleVector<StringView>>();
    auto rVector = record->record()->childAt(4)->as<SimpleVector<float>>();
    auto dblVector = record->record()->childAt(5)->as<SimpleVector<double>>();
    auto tsVector = record->record()->childAt(6)->as<SimpleVector<Timestamp>>();
    auto rankVector = record->record()->childAt(7)->as<SimpleVector<int64_t>>();
    for (vector_size_t i = 0; i < 3; ++i) {
      EXPECT_EQ(
          static_cast<int8_t>(RowKind::INSERT), record->rowKind()->valueAt(i));
      EXPECT_EQ(i + 1, kVector->valueAt(i));
      EXPECT_EQ(1, rankVector->valueAt(i));
    }
    EXPECT_TRUE(dVector->isNullAt(0));
    EXPECT_FALSE(dVector->isNullAt(1));
    EXPECT_EQ(575, dVector->valueAt(1));
    EXPECT_EQ(1050, dVector->valueAt(2));
    EXPECT_EQ(19450, dtVector->valueAt(0));
    EXPECT_TRUE(dtVector->isNullAt(1));
    EXPECT_EQ(19000, dtVector->valueAt(2));
    EXPECT_FALSE(sVector->isNullAt(0));
    EXPECT_EQ("", sVector->valueAt(0).str());
    EXPECT_EQ("short str", sVector->valueAt(1).str());
    EXPECT_EQ(heapString, sVector->valueAt(2).str());
    EXPECT_EQ(1.5f, rVector->valueAt(0));
    EXPECT_TRUE(rVector->isNullAt(1));
    EXPECT_EQ(-2.25f, rVector->valueAt(2));
    EXPECT_TRUE(dblVector->isNullAt(0));
    EXPECT_EQ(3.25, dblVector->valueAt(1));
    EXPECT_EQ(-7.5, dblVector->valueAt(2));
    EXPECT_EQ(Timestamp(1765000000, 123456000), tsVector->valueAt(0));
    EXPECT_EQ(Timestamp(0, 0), tsVector->valueAt(1));
    EXPECT_EQ(Timestamp(1765000003, 999999000), tsVector->valueAt(2));
  }

  // The stored rows are the state's own values: one row value per key in
  // the list state, decoding to the input batch column for column (the
  // timestamps at their stored micros).
  {
    std::vector<CompactRowValuePtr> values;
    for (const auto key : {1, 2, 3}) {
      const auto stored = storedRowValuesOf(*chain.rank, key);
      ASSERT_EQ(1, stored.size());
      values.push_back(stored[0]);
    }
    const auto decoded =
        decodeCompactRows(values, spec.inputTypeOverride, pool());
    auto expected = makeRowVector(
        {makeFlatVector<int64_t>({1, 2, 3}),
         makeNullableFlatVector<int64_t>(
             {std::nullopt, 575, 1050}, DECIMAL(10, 2)),
         makeNullableFlatVector<int32_t>({19450, std::nullopt, 19000}, DATE()),
         makeNullableFlatVector<std::string>(
             {std::optional<std::string>{emptyString},
              std::optional<std::string>{shortString},
              std::optional<std::string>{heapString}}),
         makeNullableFlatVector<float>({1.5f, std::nullopt, -2.25f}),
         makeNullableFlatVector<double>({std::nullopt, 3.25, -7.5}),
         makeFlatVector<Timestamp>(
             {Timestamp(1765000000, 123456000),
              Timestamp(0, 0),
              Timestamp(1765000003, 999999000)})});
    ::facebook::velox::test::assertEqualVectors(expected, decoded);
  }

  // A displacement batch for key 2 re-reads the stored heap string
  // byte-exact through the (-U, +U, +I) emissions.
  const std::string tailString = "tail string for the displacement";
  feed(
      *chain.rank,
      makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{2}),
           makeNullableFlatVector<int64_t>({100}, DECIMAL(10, 2)),
           makeNullableFlatVector<int32_t>({19450}, DATE()),
           makeFlatVector<std::string>(std::vector<std::string>{tailString}),
           makeNullableFlatVector<float>(
               std::vector<std::optional<float>>{0.5f}),
           makeNullableFlatVector<double>(
               std::vector<std::optional<double>>{1.0}),
           makeFlatVector<Timestamp>(
               std::vector<Timestamp>{Timestamp(1765000009, 1)})}));
  {
    const auto& collected = chain.collector->collected();
    ASSERT_EQ(2, collected.size());
    const auto& record = collected[1];
    ASSERT_EQ(3, record->rowKind()->size());
    auto sVector = record->record()->childAt(3)->as<SimpleVector<StringView>>();
    auto dVector = record->record()->childAt(1)->as<SimpleVector<int64_t>>();
    auto rankVector = record->record()->childAt(7)->as<SimpleVector<int64_t>>();
    // -U of the stored (575, "short str") at rank 1, +U of the new row,
    // +I of the displaced stored row at rank 2.
    EXPECT_EQ(
        static_cast<int8_t>(RowKind::UPDATE_BEFORE),
        record->rowKind()->valueAt(0));
    EXPECT_EQ("short str", sVector->valueAt(0).str());
    EXPECT_EQ(575, dVector->valueAt(0));
    EXPECT_EQ(
        static_cast<int8_t>(RowKind::UPDATE_AFTER),
        record->rowKind()->valueAt(1));
    EXPECT_EQ(tailString, sVector->valueAt(1).str());
    EXPECT_EQ(100, dVector->valueAt(1));
    EXPECT_EQ(
        static_cast<int8_t>(RowKind::INSERT), record->rowKind()->valueAt(2));
    EXPECT_EQ("short str", sVector->valueAt(2).str());
    EXPECT_EQ(575, dVector->valueAt(2));
    EXPECT_EQ(1, rankVector->valueAt(0));
    EXPECT_EQ(1, rankVector->valueAt(1));
    EXPECT_EQ(2, rankVector->valueAt(2));
  }
}

// VARCHAR compare + emission: the emission decoder rebuilds VARCHAR
// columns byte-exact across the displacement chain - long heap strings
// included.
TEST_F(AppendOnlyTopNRankerTest, varcharEmissionDecodeContent) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.keyChannels = {0};
  spec.sortChannels = {2};
  spec.inputTypeOverride =
      ROW({"k", "s", "price"}, {BIGINT(), VARCHAR(), BIGINT()});
  auto chain = makeChain(spec);

  const std::string s30 = "thirty-bytes-of-string-content-aaa";
  const std::string s20 = "twenty-bytes-str-bbbb";
  const std::string s10 = "ten-bytes-cc";
  const std::string s5 = "tiny-dd";
  feed(
      *chain.rank,
      makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<std::string>({s30}),
           makeFlatVector<int64_t>(std::vector<int64_t>{30})}));
  feed(
      *chain.rank,
      makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<std::string>({s20}),
           makeFlatVector<int64_t>(std::vector<int64_t>{20})}));
  feed(
      *chain.rank,
      makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<std::string>({s10}),
           makeFlatVector<int64_t>(std::vector<int64_t>{10})}));
  feed(
      *chain.rank,
      makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<std::string>({s5}),
           makeFlatVector<int64_t>(std::vector<int64_t>{5})}));

  const auto& collected = chain.collector->collected();
  std::vector<std::pair<int8_t, std::string>> emitted;
  std::vector<int64_t> emittedRanks;
  for (const auto& record : collected) {
    auto sVector = record->record()->childAt(1)->as<SimpleVector<StringView>>();
    auto rankVector = record->record()->childAt(3)->as<SimpleVector<int64_t>>();
    for (auto i = 0; i < record->record()->size(); ++i) {
      emitted.emplace_back(
          record->rowKind()->valueAt(i),
          sVector->isNullAt(i) ? std::string() : sVector->valueAt(i).str());
      emittedRanks.push_back(rankVector->valueAt(i));
    }
  }
  // Displacement chains per batch (rankEnd 2, price ascending):
  // b1: +I s30@1.
  // b2: -U s30@1, +U s20@1, tail +I s30@2 (buffer not yet full).
  // b3: -U s20@1, +U s10@1, -U s30@2, +U s20@2 (full, the rank-3 row
  //     purges silently).
  // b4: -U s10@1, +U s5@1, -U s20@2, +U s10@2.
  const std::vector<std::pair<int8_t, std::string>> expected{
      {0, s30},
      {1, s30},
      {2, s20},
      {0, s30},
      {1, s20},
      {2, s10},
      {1, s30},
      {2, s20},
      {1, s10},
      {2, s5},
      {1, s20},
      {2, s10}};
  ASSERT_EQ(expected.size(), emitted.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    EXPECT_EQ(expected[i].first, emitted[i].first) << "row " << i;
    EXPECT_EQ(expected[i].second, emitted[i].second) << "row " << i;
  }
  const std::vector<int64_t> expectedRanks{1, 1, 1, 2, 1, 1, 2, 2, 1, 1, 2, 2};
  EXPECT_EQ(expectedRanks, emittedRanks);
}

// State boundary: the per-key state stays bounded by rankEnd after
// evictions and truncations.
TEST_F(AppendOnlyTopNRankerTest, stateUpperBoundPerKey) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  auto chain = makeChain(spec);

  feed(*chain.rank, batch({{1, 40}, {2, 5}, {3, 7}}));
  feed(*chain.rank, batch({{1, 30}, {1, 20}, {1, 10}, {3, 6}}));

  auto counts = storedRowCounts(*chain.rank, {1, 2, 3});
  EXPECT_EQ((std::map<int64_t, size_t>{{1, 2}, {2, 1}, {3, 2}}), counts);
  for (const auto& [key, count] : counts) {
    EXPECT_LE(count, static_cast<size_t>(spec.rankEnd)) << "key " << key;
  }
}

// The LRU residency is a hard key bound: cacheSize=20, rankEnd=4 fold to
// capacity 5, eight keys under pressure keep the cache at or under 5
// entries.
TEST_F(AppendOnlyTopNRankerTest, lruBoundHoldsUnderKeyPressure) {
  RankTestSpec spec;
  spec.rankEnd = 4;
  spec.cacheSize = 20;
  auto chain = makeChain(spec);
  for (int round = 0; round < 4; ++round) {
    std::vector<std::pair<int64_t, int64_t>> rows;
    for (int64_t key = 1; key <= 8; ++key) {
      rows.push_back({key, 100 - 10 * round - key});
    }
    feed(*chain.rank, batch(rows));
  }
  EXPECT_LE(cacheEntriesOf(*chain.rank), 5);
  // The state kept every key's rows (write-through).
  auto counts = storedRowCounts(*chain.rank, {1, 2, 3, 4, 5, 6, 7, 8});
  for (const auto& [key, count] : counts) {
    EXPECT_EQ(4, count) << "key " << key;
  }
}

// The native miss-replay precedent AppendOnlyTopNFunction#initHeapStates:
// a chain whose cache evicts and a chain that never evicts emit identical
// changelogs for the same input - eviction only loses a derived buffer,
// the replay rebuilds it from the state list through upper_bound insertion
// (tie order preserved).
TEST_F(AppendOnlyTopNRankerTest, lruEvictionReplayEquivalence) {
  const std::vector<std::vector<std::pair<int64_t, int64_t>>> batches = {
      {{1, 40}, {2, 31}, {3, 22}, {4, 13}, {5, 44}, {6, 35}, {7, 26}, {8, 17}},
      {{1, 30}, {2, 21}, {3, 12}, {4, 43}, {5, 34}, {6, 25}, {7, 16}, {8, 47}},
      {{1, 20}, {2, 11}, {3, 42}, {4, 33}, {5, 24}, {6, 15}, {7, 46}, {8, 37}},
      {{1, 10}, {2, 51}, {3, 32}, {4, 23}, {5, 14}, {6, 45}, {7, 36}, {8, 27}},
  };
  RankTestSpec evictingSpec;
  evictingSpec.rankEnd = 2;
  // capacity 4: eight keys force eviction cycles on every batch.
  evictingSpec.cacheSize = 8;
  auto evicting = makeChain(evictingSpec);
  RankTestSpec residentSpec;
  residentSpec.rankEnd = 2;
  residentSpec.cacheSize = 100000;
  auto resident = makeChain(residentSpec);
  for (const auto& rows : batches) {
    feed(*evicting.rank, batch(rows));
    feed(*resident.rank, batch(rows));
  }
  const auto evictingOut = drain(*evicting.collector, true);
  const auto residentOut = drain(*resident.collector, true);
  expectOutRows(evictingOut, residentOut, "eviction replay equivalence");
  ASSERT_FALSE(evictingOut.empty());
  EXPECT_LE(cacheEntriesOf(*evicting.rank), 4);
}

// After eviction pressure the state lists hold exactly what the
// never-evicting chain holds.
TEST_F(AppendOnlyTopNRankerTest, lruEvictionKeepsStateComplete) {
  RankTestSpec evictingSpec;
  evictingSpec.rankEnd = 3;
  evictingSpec.cacheSize = 8; // capacity 4 for 8 keys
  auto evicting = makeChain(evictingSpec);
  RankTestSpec residentSpec;
  residentSpec.rankEnd = 3;
  residentSpec.cacheSize = 100000;
  auto resident = makeChain(residentSpec);
  for (int round = 0; round < 3; ++round) {
    std::vector<std::pair<int64_t, int64_t>> rows;
    for (int64_t key = 1; key <= 8; ++key) {
      rows.push_back({key, 100 - 10 * round - key});
    }
    feed(*evicting.rank, batch(rows));
    feed(*resident.rank, batch(rows));
  }
  const auto evictingCounts =
      storedRowCounts(*evicting.rank, {1, 2, 3, 4, 5, 6, 7, 8});
  const auto residentCounts =
      storedRowCounts(*resident.rank, {1, 2, 3, 4, 5, 6, 7, 8});
  EXPECT_EQ(residentCounts, evictingCounts);
  for (const auto& [key, count] : evictingCounts) {
    EXPECT_EQ(3, count) << "key " << key;
  }
}

// An evicted key replayed after a batch boundary (the backend reclaimed
// dead rows in advance) rebuilds its buffer and continues correctly - the
// cache key pointer stays a live key row because a non-empty state list
// pins it.
TEST_F(AppendOnlyTopNRankerTest, lruEvictedKeyRowNotDangling) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.cacheSize = 8; // capacity 4
  auto chain = makeChain(spec);
  // Batch 1: five keys, two rows each - key 1's entry evicts when the
  // fifth key first touches the cache; the batch boundary advances and
  // key 1's row stays alive (pinned by its non-empty list).
  std::vector<std::pair<int64_t, int64_t>> rows1;
  for (int64_t key = 1; key <= 5; ++key) {
    rows1.push_back({key, 50 - key});
    rows1.push_back({key, 60 - key});
  }
  feed(*chain.rank, batch(rows1));
  // Batch 2: key 1 again - a cache miss replay through the sort-key
  // comparator while the previous boundary already ran reclaim(). Batch 1
  // stored 49 and 59 for key 1 (rows 50-key and 60-key): the replay walks
  // [-U 49, +U 10, -U 59, +U 49] over ranks 1 and 2.
  feed(*chain.rank, batch({{1, 10}}));
  OutRows expectedBatch2{
      {1, 1, 49, false, 1},
      {2, 1, 10, false, 1},
      {1, 1, 59, false, 2},
      {2, 1, 49, false, 2}};
  expectOutRows(
      drain(*chain.collector, true, 1),
      expectedBatch2,
      "replay after eviction");
  EXPECT_EQ(2, storedRowCounts(*chain.rank, {1}).at(1));
}

// LRU replay equivalence over composite partition keys: the cache key is
// the serialized key value - one length-prefixed component per key column -
// so composite keys whose flat byte runs would collide ((1, 23) and
// (12, 3)) are distinct keys of the backend and distinct cache entries. A
// chain that evicts (capacity 2) emits the changelog of a chain that never
// evicts, and its hit count shows that two resident composite keys hit
// their own entries while an evicted one misses.
TEST_F(AppendOnlyTopNRankerTest, lruEvictionReplayCompositeKeys) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  spec.keyChannels = {0, 1};
  spec.sortChannels = {2};
  spec.inputTypeOverride =
      ROW({"k1", "k2", "v"}, {BIGINT(), BIGINT(), BIGINT()});
  const auto rows = [&](const std::vector<std::vector<int64_t>>& tuples) {
    std::vector<int64_t> k1, k2, v;
    for (const auto& tuple : tuples) {
      k1.push_back(tuple[0]);
      k2.push_back(tuple[1]);
      v.push_back(tuple[2]);
    }
    return makeRowVector(
        {makeFlatVector<int64_t>(k1),
         makeFlatVector<int64_t>(k2),
         makeFlatVector<int64_t>(v)});
  };
  const std::vector<RowVectorPtr> batches{
      rows({{1, 23, 30}, {12, 3, 40}, {1, 23, 20}, {12, 3, 50}, {1, 2, 10}}),
      rows({{1, 23, 25}}),
      rows({{3, 41, 5}}),
      rows({{12, 3, 45}}),
      rows({{1, 2, 15}}),
  };
  RankTestSpec evictingSpec = spec;
  // Capacity 2 for four keys: eviction cycles across the batches.
  evictingSpec.cacheSize = 2 * spec.rankEnd;
  auto evicting = makeChain(evictingSpec);
  RankTestSpec residentSpec = spec;
  residentSpec.cacheSize = 100000;
  auto resident = makeChain(residentSpec);
  for (const auto& rows : batches) {
    feed(*evicting.rank, rows);
    feed(*resident.rank, rows);
  }
  const auto evictingRows = recordRows(*evicting.collector);
  EXPECT_EQ(recordRows(*resident.collector), evictingRows)
      << "eviction replay equivalence over composite keys";
  EXPECT_EQ(
      (std::vector<std::string>{
          "[0] {1, 23, 30, 1}",
          "[0] {12, 3, 40, 1}",
          "[1] {1, 23, 30, 1}",
          "[2] {1, 23, 20, 1}",
          "[0] {1, 23, 30, 2}",
          "[0] {12, 3, 50, 2}",
          "[0] {1, 2, 10, 1}",
          // (1, 23) replayed after its eviction
          "[1] {1, 23, 30, 2}",
          "[2] {1, 23, 25, 2}",
          "[0] {3, 41, 5, 1}",
          // (12, 3) replayed after its eviction
          "[1] {12, 3, 50, 2}",
          "[2] {12, 3, 45, 2}",
          // (1, 2) replayed after its eviction
          "[0] {1, 2, 15, 2}"}),
      evictingRows);
  // The second touches of the two resident keys hit; every later touch of
  // an evicted key missed.
  EXPECT_EQ(2, cacheStatsOf(*evicting.rank).numHits);
  EXPECT_EQ(9, cacheStatsOf(*evicting.rank).numLookups);
  // The state of every composite key is complete after the evictions.
  EXPECT_EQ(2, storedCountOf(*evicting.rank, rows({{1, 23, 0}})));
  EXPECT_EQ(2, storedCountOf(*evicting.rank, rows({{12, 3, 0}})));
  EXPECT_EQ(2, storedCountOf(*evicting.rank, rows({{1, 2, 0}})));
  EXPECT_EQ(1, storedCountOf(*evicting.rank, rows({{3, 41, 0}})));
  // The cache keys of the four composite keys are pairwise distinct - in
  // particular (1, 23) and (12, 3), whose flat digit runs would collide.
  const auto cacheKeys = cacheKeysOf(
      *evicting.rank,
      {rows({{1, 23, 0}}),
       rows({{12, 3, 0}}),
       rows({{1, 2, 0}}),
       rows({{3, 41, 0}})});
  ASSERT_EQ(4, cacheKeys.size());
  for (size_t i = 0; i < cacheKeys.size(); ++i) {
    for (size_t j = i + 1; j < cacheKeys.size(); ++j) {
      EXPECT_NE(cacheKeys[i], cacheKeys[j])
          << "cache keys " << i << " and " << j;
    }
  }
}

// LRU replay equivalence over string partition keys with embedded NUL
// bytes (VARCHAR and VARBINARY alike): the key codec frames every column
// with a length prefix and a null flag byte, so a NUL inside a value is
// data, not a terminator - "a\0b" and "a\0c" are two keys with two cache
// entries (both resident, both hit on their second touch), the empty
// string and a null key are two more, and an evicted key replays its own
// rows across the batches.
TEST_F(AppendOnlyTopNRankerTest, lruEvictionReplayStringKeysWithEmbeddedNul) {
  const std::string aNulB("a\0b", 3);
  const std::string aNulC("a\0c", 3);
  const std::string nulOnly("\0", 1);
  const std::vector<TypePtr> keyTypes{VARCHAR(), VARBINARY()};
  for (const auto& keyType : keyTypes) {
    RankTestSpec spec;
    spec.rankEnd = 2;
    spec.outputRankNumber = true;
    spec.generateUpdateBefore = true;
    spec.inputTypeOverride = ROW({"k", "v"}, {keyType, BIGINT()});
    // Capacity 2: the third key evicts the LRU one.
    spec.cacheSize = 2 * spec.rankEnd;
    auto evicting = makeChain(spec);
    RankTestSpec residentSpec = spec;
    residentSpec.cacheSize = 100000;
    auto resident = makeChain(residentSpec);
    const std::string label = keyType->toString();
    // A (k, v) batch over a byte-string key column: the key bytes are
    // copied into the flat vector, NUL bytes included.
    const auto rows =
        [&](const std::vector<std::pair<std::optional<std::string>, int64_t>>&
                tuples) {
          std::vector<std::string> bytes;
          std::vector<std::optional<StringView>> k;
          for (const auto& [key, value] : tuples) {
            if (key.has_value()) {
              bytes.push_back(*key);
            }
          }
          size_t next = 0;
          std::vector<int64_t> v;
          for (const auto& [key, value] : tuples) {
            // Every key here is short enough for the inline StringView form.
            k.push_back(
                key.has_value() ? std::optional<StringView>(StringView(
                                      bytes[next++].data(), key->size()))
                                : std::nullopt);
            v.push_back(value);
          }
          return makeRowVector(std::vector<VectorPtr>{
              makeNullableFlatVector<StringView>(k, keyType),
              makeFlatVector<int64_t>(v)});
        };
    const std::vector<RowVectorPtr> batches{
        rows({{aNulB, 30}, {aNulC, 40}, {aNulB, 20}, {aNulC, 50}}),
        // "a\0b" is still resident: a hit across the batch boundary; the
        // row is worse than the stored ones and is rejected.
        rows({{aNulB, 35}}),
        rows({{std::string("ab"), 10}}),
        rows({{aNulC, 45}}),
        rows({{aNulB, 25}}),
        rows({{std::string(""), 7}}),
        rows({{std::nullopt, 1}}),
        rows({{aNulB, 5}}),
        rows({{std::string(""), 6}}),
        rows({{nulOnly, 9}}),
    };
    for (const auto& rows : batches) {
      feed(*evicting.rank, rows);
      feed(*resident.rank, rows);
    }
    const auto evictingRows = stringKeyRows(*evicting.collector);
    EXPECT_EQ(stringKeyRows(*resident.collector), evictingRows)
        << label << ": eviction replay equivalence";
    const std::vector<std::string> expectedRows{
        "[0] \"a\\0b\" v=30 rn=1",
        "[0] \"a\\0c\" v=40 rn=1",
        "[1] \"a\\0b\" v=30 rn=1",
        "[2] \"a\\0b\" v=20 rn=1",
        "[0] \"a\\0b\" v=30 rn=2",
        "[0] \"a\\0c\" v=50 rn=2",
        "[0] \"ab\" v=10 rn=1",
        // "a\0c" replayed after "ab" evicted it
        "[1] \"a\\0c\" v=50 rn=2",
        "[2] \"a\\0c\" v=45 rn=2",
        // "a\0b" replayed after "a\0c" evicted it
        "[1] \"a\\0b\" v=30 rn=2",
        "[2] \"a\\0b\" v=25 rn=2",
        "[0] \"\" v=7 rn=1",
        "[0] null v=1 rn=1",
        // "a\0b" replayed again after the null key evicted it
        "[1] \"a\\0b\" v=20 rn=1",
        "[2] \"a\\0b\" v=5 rn=1",
        "[1] \"a\\0b\" v=25 rn=2",
        "[2] \"a\\0b\" v=20 rn=2",
        // the empty-string key replayed: 6 is better than the stored 7
        "[1] \"\" v=7 rn=1",
        "[2] \"\" v=6 rn=1",
        "[0] \"\" v=7 rn=2",
        "[0] \"\\0\" v=9 rn=1"};
    EXPECT_EQ(folly::join("\n", expectedRows), folly::join("\n", evictingRows))
        << label;
    // Hits: the second touches of the two resident keys of batch 1 and
    // the first row of batch 2 (the same resident "a\0b" entry, found
    // again across the batch boundary); every touch of an evicted key
    // missed.
    EXPECT_EQ(3, cacheStatsOf(*evicting.rank).numHits) << label;
    EXPECT_EQ(13, cacheStatsOf(*evicting.rank).numLookups) << label;
    // Every distinct byte string is its own key: the six non-null values
    // and the null key have pairwise distinct cache keys.
    const auto cacheKeys = cacheKeysOf(
        *evicting.rank,
        {rows({{aNulB, 0}}),
         rows({{aNulC, 0}}),
         rows({{std::string("ab"), 0}}),
         rows({{std::string(""), 0}}),
         rows({{std::nullopt, 0}}),
         rows({{nulOnly, 0}})});
    ASSERT_EQ(6, cacheKeys.size()) << label;
    for (size_t i = 0; i < cacheKeys.size(); ++i) {
      for (size_t j = i + 1; j < cacheKeys.size(); ++j) {
        EXPECT_NE(cacheKeys[i], cacheKeys[j])
            << label << ": keys " << i << ", " << j;
      }
    }
    EXPECT_EQ(2, storedCountOf(*evicting.rank, rows({{aNulB, 0}}))) << label;
    EXPECT_EQ(2, storedCountOf(*evicting.rank, rows({{std::string(""), 0}})))
        << label;
    EXPECT_EQ(1, storedCountOf(*evicting.rank, rows({{std::nullopt, 0}})))
        << label;
  }
}

// The rank state is the backend's own checkpoint stream: a chain that
// restores the snapshot another chain took after batch 1 continues with
// batch 2 exactly like a chain that never stopped - the replayed tree
// keeps the tie rows of the key in their arrival order, so the displacement
// chain names them in the same order.
TEST_F(AppendOnlyTopNRankerTest, snapshotRestoreContinuesEquivariantly) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  // (k, v, p): v sorts, p tells the rows of one sort key apart.
  spec.inputTypeOverride = ROW({"k", "v", "p"}, {BIGINT(), BIGINT(), BIGINT()});
  const auto rows = [&](const std::vector<std::vector<int64_t>>& tuples) {
    std::vector<int64_t> k, v, p;
    for (const auto& tuple : tuples) {
      k.push_back(tuple[0]);
      v.push_back(tuple[1]);
      p.push_back(tuple[2]);
    }
    return makeRowVector(
        {makeFlatVector<int64_t>(k),
         makeFlatVector<int64_t>(v),
         makeFlatVector<int64_t>(p)});
  };

  auto source = makeChain(spec);
  // Batch 1: two rows tying on v, both stored in arrival order.
  feed(*source.rank, rows({{1, 20, 1}, {1, 20, 2}}));
  const auto bytes = snapshotBytesOf(*source.rank);
  // The snapshot ran a reclaim(): the next batch probes its keys afresh.
  feed(*source.rank, rows({{1, 10, 0}}));

  auto restored = makeChain(spec);
  restoreInto(*restored.rank, bytes);
  feed(*restored.rank, rows({{1, 10, 0}}));

  // Batch 2 on the restored chain: the better row displaces the tie rows
  // in their arrival order (p=1 first), and the batch 1 rows that left
  // the window are gone.
  const std::vector<std::string> expected{
      "[1] {1, 20, 1, 1}",
      "[2] {1, 10, 0, 1}",
      "[1] {1, 20, 2, 2}",
      "[2] {1, 20, 1, 2}"};
  EXPECT_EQ(expected, recordRows(*restored.collector));
  EXPECT_EQ(expected, recordRows(*source.collector, 1));
  EXPECT_EQ(
      (std::vector<int64_t>{10, 20}), storedSortValues(*restored.rank, {1}));
  EXPECT_EQ(
      (std::map<int64_t, size_t>{{1, 2}}),
      storedRowCounts(*restored.rank, {1}));
}

// The cache miss rebuilds the tree from the state list through one decode:
// with a one-key cache every touch of another key evicts key 1, so each of
// its rows replays - the replayed sort keys drive the range check (a worse
// and a tying row are rejected, a better one runs the full displacement
// chain) and the whole run never hits the cache.
TEST_F(AppendOnlyTopNRankerTest, cacheMissRebuildsBufferFromDecodedSortKeys) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  // Capacity 1: every key touch evicts the other key.
  spec.cacheSize = spec.rankEnd;
  auto chain = makeChain(spec);
  EXPECT_EQ(1, cacheMaxSizeOf(*chain.rank));

  // Key 1 opens its window; key 2 touches the cache and evicts it.
  feed(*chain.rank, batch({{1, 20}}));
  feed(*chain.rank, batch({{2, 100}}));
  // Key 1 replays: the better row runs its displacement chain on the
  // replayed tree.
  feed(*chain.rank, batch({{1, 10}}));
  feed(*chain.rank, batch({{2, 101}}));
  // A worse row of key 1 replays the list and is rejected by the range check.
  feed(*chain.rank, batch({{1, 30}}));
  feed(*chain.rank, batch({{2, 102}}));
  // A tying row replays the list and is rejected on the full buffer.
  feed(*chain.rank, batch({{1, 20}}));
  feed(*chain.rank, batch({{2, 103}}));
  // A better row replays the list and runs the full displacement chain.
  feed(*chain.rank, batch({{1, 5}}));

  OutRows expected{
      {0, 1, 20, false, 1},
      {0, 2, 100, false, 1},
      // key 1: 10 displaces 20 to rank 2
      {1, 1, 20, false, 1},
      {2, 1, 10, false, 1},
      {0, 1, 20, false, 2},
      // key 2: 101 takes rank 2; 102 and 103 are rejected (full buffer)
      {0, 2, 101, false, 2},
      // key 1: 5 displaces 10, 10 displaces 20
      {1, 1, 10, false, 1},
      {2, 1, 5, false, 1},
      {1, 1, 20, false, 2},
      {2, 1, 10, false, 2}};
  expectOutRows(
      drain(*chain.collector, true), expected, "replay through misses");
  EXPECT_EQ(5, chain.collector->collected().size());
  EXPECT_EQ(0, cacheStatsOf(*chain.rank).numHits);
  EXPECT_EQ(9, cacheStatsOf(*chain.rank).numLookups);
  EXPECT_EQ(
      (std::map<int64_t, size_t>{{1, 2}, {2, 2}}),
      storedRowCounts(*chain.rank, {1, 2}));
  EXPECT_EQ((std::vector<int64_t>{5, 10}), storedSortValues(*chain.rank, {1}));
  EXPECT_EQ(
      (std::vector<int64_t>{100, 101}), storedSortValues(*chain.rank, {2}));
}

// A sort key cached on a hit and one rebuilt on a miss carry the same
// precision - the micros of the stored row value: a row tying the stored
// ones on the micros but not on the nanoseconds is rejected on both paths,
// and a row better on the micros replaces on both. (k, p, ts) with ts
// sorting; the decoded rows are [kind, k, p, ts, rn].
TEST_F(AppendOnlyTopNRankerTest, subMicrosecondTieOnHitAndMissPaths) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  spec.cacheSize = spec.rankEnd;
  spec.sortChannels = {2};
  spec.inputTypeOverride =
      ROW({"k", "p", "ts"}, {BIGINT(), BIGINT(), TIMESTAMP()});
  auto chain = makeChain(spec);
  const auto rows =
      [&](const std::vector<std::tuple<int64_t, int64_t, Timestamp>>& tuples) {
        std::vector<int64_t> k, p;
        std::vector<Timestamp> ts;
        for (const auto& [rk, rp, rts] : tuples) {
          k.push_back(rk);
          p.push_back(rp);
          ts.push_back(rts);
        }
        return makeRowVector(
            {makeFlatVector<int64_t>(k),
             makeFlatVector<int64_t>(p),
             makeFlatVector<Timestamp>(ts)});
      };
  using EmittedRow = std::tuple<int8_t, int64_t, int64_t, Timestamp, int64_t>;
  const auto emitted = [&](size_t fromRecord) {
    std::vector<EmittedRow> out;
    const auto& collected = chain.collector->collected();
    for (size_t r = fromRecord; r < collected.size(); ++r) {
      const auto& record = collected[r];
      auto kVector = record->record()->childAt(0)->as<SimpleVector<int64_t>>();
      auto pVector = record->record()->childAt(1)->as<SimpleVector<int64_t>>();
      auto tsVector =
          record->record()->childAt(2)->as<SimpleVector<Timestamp>>();
      auto rankVector =
          record->record()->childAt(3)->as<SimpleVector<int64_t>>();
      for (auto i = 0; i < record->record()->size(); ++i) {
        out.emplace_back(
            record->rowKind()->valueAt(i),
            kVector->valueAt(i),
            pVector->valueAt(i),
            tsVector->valueAt(i),
            rankVector->valueAt(i));
      }
    }
    return out;
  };
  const Timestamp kMicros{1765000000, 0};
  const Timestamp kBetter{1764999999, 999999999};
  const Timestamp kEvenBetter{1764999999, 0};

  // Two stored rows that differ only below the micros: one sort key.
  feed(
      *chain.rank,
      rows(
          {{1, 1, Timestamp(1765000000, 500)},
           {1, 2, Timestamp(1765000000, 700)}}));
  const std::vector<EmittedRow> batch1{
      {0, 1, 1, kMicros, 1}, {0, 1, 2, kMicros, 2}};
  EXPECT_EQ(batch1, emitted(0));

  // Hit path: a third sub-microsecond variant ties the worst stored row.
  feed(*chain.rank, rows({{1, 3, Timestamp(1765000000, 250)}}));
  EXPECT_EQ(1, chain.collector->collected().size()) << "tie on a hit";

  // Key 2 evicts key 1; its row opens the key.
  feed(*chain.rank, rows({{2, 0, Timestamp(1765000001, 0)}}));
  // Miss path: the replayed sort keys tie the new row the same way.
  feed(*chain.rank, rows({{1, 4, Timestamp(1765000000, 900)}}));
  EXPECT_EQ(2, chain.collector->collected().size()) << "tie on a miss";

  // Hit path: a row better on the micros replaces, the stored rows come
  // back at their stored micros.
  feed(*chain.rank, rows({{1, 5, kBetter}}));
  const std::vector<EmittedRow> hitReplace{
      {1, 1, 1, kMicros, 1},
      {2, 1, 5, Timestamp(1764999999, 999999000), 1},
      {1, 1, 2, kMicros, 2},
      {2, 1, 1, kMicros, 2}};
  EXPECT_EQ(hitReplace, emitted(2));

  // Key 2 evicts key 1 again.
  feed(*chain.rank, rows({{2, 6, Timestamp(1765000002, 0)}}));
  // Miss path: the replayed sort keys order the better row the same way.
  feed(*chain.rank, rows({{1, 7, kEvenBetter}}));
  const std::vector<EmittedRow> missReplace{
      {1, 1, 5, Timestamp(1764999999, 999999000), 1},
      {2, 1, 7, kEvenBetter, 1},
      {1, 1, 1, kMicros, 2},
      {2, 1, 5, Timestamp(1764999999, 999999000), 2}};
  EXPECT_EQ(missReplace, emitted(4));
  EXPECT_EQ(
      (std::map<int64_t, size_t>{{1, 2}, {2, 2}}),
      storedRowCounts(*chain.rank, {1, 2}));
}

// Cache protocol: hits go through get() and releases, misses through the
// replay and addPinned - after every batch the cache holds zero pins, its
// residency stays within the key bound, and close() (the cache destructor's
// zero-pin CHECK) runs clean. A row that fails loud with its pin held
// leaves no pin behind either: the failure is injected after the pin was
// acquired, on the miss path (addPinned) and on the hit path (get()).
TEST_F(AppendOnlyTopNRankerTest, cachePinReleaseBalanced) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  // capacity 2 for 3 keys: the third key evicts the LRU tail on its miss.
  spec.cacheSize = 4;
  auto chain = makeChain(spec);
  EXPECT_EQ(2, cacheMaxSizeOf(*chain.rank));

  // Batch 1: three misses (one addPinned each), the first key evicted.
  feed(*chain.rank, batch({{1, 10}, {2, 20}, {3, 30}}));
  EXPECT_EQ(0, cacheStatsOf(*chain.rank).numHits);
  EXPECT_EQ(3, cacheStatsOf(*chain.rank).numLookups);
  EXPECT_LE(cacheEntriesOf(*chain.rank), 2);

  // Batch 2: the two resident keys hit (get + release), nothing evicted.
  feed(*chain.rank, batch({{3, 31}, {2, 21}}));
  EXPECT_EQ(2, cacheStatsOf(*chain.rank).numHits);
  EXPECT_EQ(5, cacheStatsOf(*chain.rank).numLookups);

  // Batch 3: the evicted key misses again and replays from the state list.
  feed(*chain.rank, batch({{1, 11}}));
  EXPECT_EQ(2, cacheStatsOf(*chain.rank).numHits);
  EXPECT_EQ(6, cacheStatsOf(*chain.rank).numLookups);
  OutRows expected{
      {0, 1, 10, false, 1},
      {0, 2, 20, false, 1},
      {0, 3, 30, false, 1},
      {0, 3, 31, false, 2},
      {0, 2, 21, false, 2},
      {0, 1, 11, false, 2}};
  expectOutRows(drain(*chain.collector, true), expected, "balanced");
  // Every batch left zero pins and stayed within the key bound.
  EXPECT_EQ(0, cacheStatsOf(*chain.rank).pinnedSize);
  EXPECT_EQ(2, cacheEntriesOf(*chain.rank));

  // close() destroys the cache: the zero-pin CHECK of the destructor must
  // not trip.
  chain.rank->close();

  // The failure injection: a MAP sort key column. MAP is not an orderable
  // type (Flink's generated comparator refuses it), so the sort-key
  // extraction of the input row fails loud - a point the processing of a
  // row only reaches with its cache pin already held: on a miss after the
  // replay and addPinned(), on a hit after get(). The row value itself
  // encodes (the row format carries MAP columns), so the miss path gets as
  // far as the state write before the extraction throws.
  RankTestSpec mapSpec;
  mapSpec.rankEnd = 2;
  mapSpec.inputTypeOverride =
      ROW({"k", "v"}, {BIGINT(), MAP(BIGINT(), BIGINT())});
  auto mapChain = makeChain(mapSpec);
  const auto mapRow = makeRowVector(
      {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
       makeMapVector<int64_t, int64_t>({{{1, 10}}})});

  // Miss path: key 1 is absent, the pin comes from addPinned().
  EXPECT_EQ(0, cacheStatsOf(*mapChain.rank).pinnedSize);
  VELOX_ASSERT_UNSUPPORTED_THROW(
      mapChain.rank->addInput(std::make_shared<StreamRecord>("rank", mapRow)),
      "Unsupported sort key type kind: MAP");
  EXPECT_EQ(0, cacheStatsOf(*mapChain.rank).pinnedSize)
      << "the pin of the failed miss path was released by the unwind";
  EXPECT_EQ(1, cacheStatsOf(*mapChain.rank).numLookups);
  EXPECT_EQ(0, cacheStatsOf(*mapChain.rank).numHits)
      << "the first row was the miss";
  EXPECT_EQ(1, cacheEntriesOf(*mapChain.rank))
      << "the entry the failed row pinned is resident and unpinned";

  // Hit path: key 1's entry is resident, the pin comes from get().
  VELOX_ASSERT_UNSUPPORTED_THROW(
      mapChain.rank->addInput(std::make_shared<StreamRecord>("rank", mapRow)),
      "Unsupported sort key type kind: MAP");
  EXPECT_EQ(2, cacheStatsOf(*mapChain.rank).numLookups);
  EXPECT_EQ(1, cacheStatsOf(*mapChain.rank).numHits)
      << "the second row took its pin through get()";
  EXPECT_EQ(0, cacheStatsOf(*mapChain.rank).pinnedSize)
      << "the pin of the failed hit path was released by the unwind";

  // close() destroys the cache with zero pins: the destructor's CHECK
  // must not trip, and every facility is released.
  EXPECT_NO_THROW(mapChain.rank->close());
  EXPECT_TRUE(facilitiesReleased(*mapChain.rank));
}

// The tree buffer (Flink TopNBuffer mirror): direct multiset test over
// one-column row values - each entry carries its row value and the sort
// key read from the input column, puts keep the sorted order, full ties
// keep the arrival order (upper_bound tail insert), the worst row is the
// last entry (rbegin, the lastEntry of the Flink tree) and the erase of
// the last entry is the Flink lastEntry eviction.
TEST_F(AppendOnlyTopNRankerTest, treeBufferOrderingAndTailInsert) {
  CompareFlags flags;
  flags.ascending = true;
  flags.nullsFirst = true;
  TopNBuffer::SortKeyLess less({BIGINT()}, {flags});
  TopNBuffer::Buffer buffer(less);

  // One entry per stored row: the encoded one-column row value and its
  // sort key, the way the ranker builds them.
  const auto entryOf = [&](int64_t v) {
    const auto input =
        makeRowVector({makeFlatVector<int64_t>(std::vector<int64_t>{v})});
    row::CompactRow encoder(input);
    std::vector<DecodedVector> columns;
    columns.emplace_back().decode(*input->childAt(0));
    return std::make_shared<const TopNBuffer::Entry>(TopNBuffer::Entry{
        encodeCompactRow(
            encoder,
            row::CompactRow::fixedRowSize(asRowType(input->type())),
            0),
        extractSortKey(columns, {0}, 0)});
  };
  const auto r5a = entryOf(5);
  const auto r3 = entryOf(3);
  const auto r5b = entryOf(5);
  const auto r1 = entryOf(1);

  TopNBuffer::insert(buffer, r5a);
  TopNBuffer::insert(buffer, r3);
  TopNBuffer::insert(buffer, r5b);
  TopNBuffer::insert(buffer, r1);

  ASSERT_EQ(4, buffer.size());
  EXPECT_EQ(r1.get(), buffer.begin()->get());
  EXPECT_EQ(r3.get(), std::next(buffer.begin(), 1)->get());
  EXPECT_EQ(r5a.get(), std::next(buffer.begin(), 2)->get());
  EXPECT_EQ(r5b.get(), std::next(buffer.begin(), 3)->get())
      << "sorted order, ties in arrival order";
  EXPECT_EQ(r5b.get(), buffer.rbegin()->get())
      << "the worst row is the last entry";
  // The predecessor count of r5a is its 0-based index in the tree - two
  // rows sort before it, so its rank is 3 (the displacement chain walk
  // starts from this count).
  EXPECT_EQ(2, std::distance(buffer.begin(), buffer.find(r5a)))
      << "the predecessor count of r5a";

  // The entries' row values are the rows they were built from.
  const auto rows = decodeCompactRows(
      {r1->row, r3->row, r5a->row}, ROW({"v"}, {BIGINT()}), pool());
  auto vVector = rows->childAt(0)->as<SimpleVector<int64_t>>();
  EXPECT_EQ(1, vVector->valueAt(0));
  EXPECT_EQ(3, vVector->valueAt(1));
  EXPECT_EQ(5, vVector->valueAt(2));

  // lastEntry eviction: erase(rbegin) removes the newest tie of the worst
  // sort key.
  buffer.erase(std::prev(buffer.end()));
  EXPECT_EQ(3, buffer.size());
  EXPECT_EQ(r5a.get(), buffer.rbegin()->get());
}

// Lazy children of the input batch load before the store -
// decodeInputBatch loads every column, so a lazy vector feeds the same
// values a flat one would.
namespace {
class FixedVectorLoader : public VectorLoader {
 public:
  explicit FixedVectorLoader(VectorPtr vector) : vector_(std::move(vector)) {}

  void loadInternal(
      RowSet /*rows*/,
      ValueHook* /*hook*/,
      vector_size_t /*resultSize*/,
      VectorPtr* result) override {
    *result = vector_;
  }

 private:
  const VectorPtr vector_;
};
} // namespace

TEST_F(AppendOnlyTopNRankerTest, lazyChildrenLoadBeforeStore) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  auto chain = makeChain(spec);
  const auto kFlat = makeFlatVector<int64_t>({1, 1});
  const auto vFlat = makeFlatVector<int64_t>({30, 20});
  std::vector<VectorPtr> children = {
      std::make_shared<LazyVector>(
          pool(), BIGINT(), 2, std::make_unique<FixedVectorLoader>(kFlat)),
      std::make_shared<LazyVector>(
          pool(), BIGINT(), 2, std::make_unique<FixedVectorLoader>(vFlat))};
  feed(*chain.rank, makeRowVector(children));
  OutRows expected{
      {0, 1, 30, false, 1},
      {1, 1, 30, false, 1},
      {2, 1, 20, false, 1},
      {0, 1, 30, false, 2}};
  expectOutRows(drain(*chain.collector, true, 0), expected, "lazy children");
}

// The checkpoint plane of this version: the EmptyOperator placeholder
// walks the checkpoint plane as empty - snapshotting the rank chain
// returns zero records and does not crash, which pins the "enabling
// checkpointing does not break the job" claim of the no-checkpoint
// limitation.
TEST_F(AppendOnlyTopNRankerTest, emptySnapshotWalkNoCrash) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  auto chain = makeChain(spec);

  feed(*chain.rank, batch({{1, 30}, {1, 20}}));
  auto records = chain.rank->snapshotState(1);
  EXPECT_TRUE(records.empty());
  // The chain keeps running after the walk.
  feed(*chain.rank, batch({{1, 10}}));
  OutRows expected{
      {1, 1, 20, false, 1},
      {2, 1, 10, false, 1},
      {1, 1, 30, false, 2},
      {2, 1, 20, false, 2}};
  expectOutRows(drain(*chain.collector, true, 1), expected, "after snapshot");
}

namespace {

// Frames one checkpoint record the way the stateful-operator walk frames
// an operator's keyed-state stream (the magic "VSKR", the envelope version
// 1, the owning plan node id, the stream) - laid out here independently
// of the implementation, so a record of another node can be handed to the
// walk.
std::string framedCheckpointRecord(
    const std::string& planNodeId,
    std::string_view payload) {
  std::string record;
  CheckpointWriter writer(record);
  writer.writeBytes("VSKR");
  writer.writeUInt8(1);
  writer.writeBytes(planNodeId);
  writer.writeBytes(payload);
  return record;
}

} // namespace

// The rank state never enters a checkpoint: the rank backend stays
// outside the slot the checkpoint walk drives, so once the walk's
// restoring phase has passed, the snapshot of a fed rank chain carries
// zero records and does not throw, and the backend is left running.
TEST_F(AppendOnlyTopNRankerTest, snapshotWalkCarriesNoRankState) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  auto chain = makeChain(spec);

  // The restoring phase of the walk, as the task drives every operator
  // chain (with a checkpoint or not): the rank backend follows it.
  EXPECT_EQ(BackendPhase::kRegistering, backendPhaseOf(*chain.rank));
  chain.rank->beginRestore();
  EXPECT_EQ(BackendPhase::kRestoring, backendPhaseOf(*chain.rank));
  chain.rank->completeRestore();
  EXPECT_EQ(BackendPhase::kRunning, backendPhaseOf(*chain.rank));

  feed(*chain.rank, batch({{1, 30}, {1, 20}}));
  EXPECT_TRUE(chain.rank->snapshotState(1).empty());
  EXPECT_EQ(BackendPhase::kRunning, backendPhaseOf(*chain.rank));

  // The two hooks forward the walk to the targets as well: a downstream
  // operator owning a keyed backend in the base class slot runs through
  // the same phases, driven from the rank operator's hooks.
  auto observed = makeChain(spec, 0, kMaxParallelism, true);
  ASSERT_NE(nullptr, observed.keyedTarget);
  EXPECT_EQ(BackendPhase::kRegistering, observed.keyedTarget->backendPhase());
  observed.rank->beginRestore();
  EXPECT_EQ(BackendPhase::kRestoring, observed.keyedTarget->backendPhase());
  observed.rank->completeRestore();
  EXPECT_EQ(BackendPhase::kRunning, observed.keyedTarget->backendPhase());
}

// A restore walk carrying another node's framed keyed-state stream and a
// record of another leg passes the rank operator without a throw - both
// are foreign to it (its own backend is not in the walk) - and the rank
// state is empty afterwards: the first row of a key still opens its rank.
// The chain's target owns a keyed backend in the base class slot: the
// rank operator's two hooks take it through the restoring phase into
// running, and the foreign records stay foreign to it too.
TEST_F(AppendOnlyTopNRankerTest, restoreWalkSkipsForeignRecords) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  auto chain = makeChain(spec, 0, kMaxParallelism, true);
  ASSERT_NE(nullptr, chain.keyedTarget);

  EXPECT_EQ(BackendPhase::kRegistering, chain.keyedTarget->backendPhase());
  chain.rank->beginRestore();
  EXPECT_EQ(BackendPhase::kRestoring, backendPhaseOf(*chain.rank));
  EXPECT_EQ(BackendPhase::kRestoring, chain.keyedTarget->backendPhase());
  EXPECT_NO_THROW(chain.rank->restoreState(
      {"other-leg-record",
       framedCheckpointRecord("other-node", "other-node-stream")}));
  chain.rank->completeRestore();
  EXPECT_EQ(BackendPhase::kRunning, backendPhaseOf(*chain.rank));
  EXPECT_EQ(BackendPhase::kRunning, chain.keyedTarget->backendPhase());

  feed(*chain.rank, batch({{1, 30}}));
  OutRows expected{{0, 1, 30, false, 1}};
  expectOutRows(
      drain(*chain.collector, true), expected, "first row after the walk");
}

// The operator-level close() is idempotent - the task closes the operator
// chain again when it is destroyed, after finish() closed it once: the
// second call finds every facility already released and neither
// dereferences nor throws.
TEST_F(AppendOnlyTopNRankerTest, closeIsIdempotent) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  auto chain = makeChain(spec);
  feed(*chain.rank, batch({{1, 30}, {1, 20}}));

  chain.rank->close();
  EXPECT_TRUE(facilitiesReleased(*chain.rank));

  EXPECT_NO_THROW(chain.rank->close());
  EXPECT_TRUE(facilitiesReleased(*chain.rank));
}

// close() before initializeStateBackend() built the backend (a failed
// state backend initialization closes the chain) neither dereferences the
// missing backend nor throws. Nothing is left to release beforehand: the
// row storage belongs to the row state, which the backend builds, so the
// operator owns no facility until the backend exists.
TEST_F(AppendOnlyTopNRankerTest, closeBeforeStateBackendIsNoOp) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  auto chain = makeChainWithoutStateBackend(spec);
  EXPECT_FALSE(holdsBackend(*chain.rank));
  EXPECT_TRUE(facilitiesReleased(*chain.rank));

  EXPECT_NO_THROW(chain.rank->close());
  EXPECT_TRUE(facilitiesReleased(*chain.rank));

  // Repeated on the unbuilt backend: still nothing to close.
  EXPECT_NO_THROW(chain.rank->close());
}

// The TIMESTAMP sort key (the only 16-byte fixed-width sort kind): the
// grouped TopN shape over (k, v, ts) rows - k is the partition key, ts the
// sort key, rankEnd 2 so every group evicts by ts - through three input
// shapes: a multi-row direct feed, the same batch through the presto serde
// round-trip of the e2e wire (the Exchange hop), and the one-row-per-batch
// feed of the fromRowData input path. All three must produce the
// ts-ordered TopN changelog. The ts values are distinct, so the comparator
// outcome is observable in which row each eviction picks.
namespace {
// The batch-serializer round-trip of the e2e input wire: same shape as
// velox4j's writePrestoFrame/readPrestoFrame pair (batch serializer with
// useLosslessTimestamp, then the serde read side).
RowVectorPtr prestoRoundTrip(
    memory::MemoryPool* pool,
    const RowVectorPtr& input) {
  static const auto kSerde =
      std::make_shared<serializer::presto::PrestoVectorSerde>();
  serializer::presto::PrestoVectorSerde::PrestoOptions options;
  options.useLosslessTimestamp = true;
  auto serializer = kSerde->createBatchSerializer(pool, &options);
  std::ostringstream payloadStream;
  OStreamOutputStream outputStream(&payloadStream);
  Scratch scratch;
  IndexRange ranges[1] = {IndexRange{0, input->size()}};
  serializer->serialize(
      input,
      folly::Range<const IndexRange*>(ranges, 1),
      scratch,
      &outputStream);
  const std::string payload = payloadStream.str();
  ByteRange byteRange{
      reinterpret_cast<uint8_t*>(const_cast<char*>(payload.data())),
      static_cast<int64_t>(payload.size()),
      0};
  BufferInputStream stream(std::vector<ByteRange>{byteRange});
  RowVectorPtr out;
  kSerde->deserialize(&stream, pool, asRowType(input->type()), &out, &options);
  VELOX_CHECK_NOT_NULL(out, "presto round-trip returned null");
  return out;
} // namespace

const Timestamp kTs1{1767225601, 0};
const Timestamp kTs2{1767225602, 0};
const Timestamp kTs4{1767225604, 0};
const Timestamp kTs5{1767225605, 0};
const Timestamp kTs6{1767225606, 0};
const Timestamp kTs7{1767225607, 0};
const Timestamp kTs8{1767225608, 0};

// The seven (k, v, ts) rows of the 018 data shape: three groups, the ts
// order inside each group different from the arrival order.
const std::vector<std::tuple<int32_t, int32_t, Timestamp>> kTsRows{
    {1, 30, kTs5},
    {2, 50, kTs6},
    {1, 20, kTs7},
    {2, 40, kTs2},
    {1, 10, kTs8},
    {2, 60, kTs1},
    {3, 7, kTs4}};

// The grouped (k, v, ts) spec: k partitions, ts sorts, no rank column,
// rankEnd 2 - each group evicts its ts-worst stored row once a third row
// better than it arrives.
RankTestSpec tsGroupedSpec() {
  RankTestSpec spec;
  spec.keyChannels = {0};
  spec.sortChannels = {2};
  spec.rankEnd = 2;
  spec.outputRankNumber = false;
  spec.inputTypeOverride =
      ROW({"k", "v", "ts"}, {INTEGER(), INTEGER(), TIMESTAMP()});
  return spec;
}
} // namespace

// The changelog every input shape must produce, in emission order: the
// admitted rows in arrival order, the (ts=08) row of group 1 rejected by the
// full-buffer range check, the (ts=01) row of group 2 evicting its ts-worst
// stored row (ts=06) with -D.
struct TsOutRow {
  int8_t kind;
  int32_t k;
  int32_t v;
  Timestamp ts;
};

const std::vector<TsOutRow> kTsExpected{
    {0, 1, 30, kTs5},
    {0, 2, 50, kTs6},
    {0, 1, 20, kTs7},
    {0, 2, 40, kTs2},
    {3, 2, 50, kTs6},
    {0, 2, 60, kTs1},
    {0, 3, 7, kTs4}};

void AppendOnlyTopNRankerTest::feedTsRowsAndAssertTopN(
    AppendOnlyTopNRanker& rank,
    CollectingOperator* collector,
    bool roundTrip) {
  std::vector<int32_t> k;
  std::vector<int32_t> v;
  std::vector<Timestamp> ts;
  for (const auto& [rk, rv, rts] : kTsRows) {
    k.push_back(rk);
    v.push_back(rv);
    ts.push_back(rts);
  }
  auto input = makeRowVector(
      {makeFlatVector<int32_t>(k),
       makeFlatVector<int32_t>(v),
       makeFlatVector<Timestamp>(ts)});
  if (roundTrip) {
    input = prestoRoundTrip(pool(), input);
  }
  feed(rank, input);

  const auto& collected = collector->collected();
  ASSERT_EQ(1, collected.size()) << (roundTrip ? "serde round-trip" : "direct");
  const auto& record = collected[0];
  auto kVector = record->record()->childAt(0)->as<SimpleVector<int32_t>>();
  auto vVector = record->record()->childAt(1)->as<SimpleVector<int32_t>>();
  auto tsVector = record->record()->childAt(2)->as<SimpleVector<Timestamp>>();
  ASSERT_EQ(kTsExpected.size(), record->record()->size())
      << (roundTrip ? "serde round-trip" : "direct");
  for (auto i = 0; i < record->record()->size(); ++i) {
    const auto& expected = kTsExpected[i];
    const auto context =
        (roundTrip ? "serde round-trip " : "direct ") + std::to_string(i);
    EXPECT_EQ(expected.kind, record->rowKind()->valueAt(i)) << context;
    EXPECT_EQ(expected.k, kVector->valueAt(i)) << context;
    EXPECT_EQ(expected.v, vVector->valueAt(i)) << context;
    EXPECT_EQ(expected.ts, tsVector->valueAt(i)) << context;
  }
  // The state keeps the two ts-smallest rows of each group (the key
  // column is INTEGER here, so the probe batch is typed to match).
  rank.keySelector_->probe(
      makeRowVector({makeFlatVector<int32_t>(std::vector<int32_t>{1, 2, 3})}));
  const auto keys = rank.keySelector_->keys();
  std::map<int64_t, size_t> counts;
  for (size_t i = 0; i < keys.size(); ++i) {
    counts[static_cast<int64_t>(i + 1)] =
        rank.listState_->get(keys[i], rank.ns_).size();
  }
  EXPECT_EQ((std::map<int64_t, size_t>{{1, 2}, {2, 2}, {3, 1}}), counts);
}

TEST_F(AppendOnlyTopNRankerTest, timestampSortKeyDirectFeed) {
  auto chain = makeChain(tsGroupedSpec());
  feedTsRowsAndAssertTopN(*chain.rank, chain.collector, false);
}

TEST_F(AppendOnlyTopNRankerTest, timestampSortKeyPrestoRoundTrip) {
  auto chain = makeChain(tsGroupedSpec());
  feedTsRowsAndAssertTopN(*chain.rank, chain.collector, true);
}

// The single-row batch shape: the e2e input path feeds rank from
// fromRowData-built one-row RowVectors (one addInput per source row).
TEST_F(AppendOnlyTopNRankerTest, timestampSortKeySingleRowBatches) {
  auto chain = makeChain(tsGroupedSpec());

  for (const auto& [k, v, ts] : kTsRows) {
    feed(
        *chain.rank,
        makeRowVector(
            {makeFlatVector<int32_t>(std::vector<int32_t>{k}),
             makeFlatVector<int32_t>(std::vector<int32_t>{v}),
             makeFlatVector<Timestamp>(std::vector<Timestamp>{ts})}));
  }

  const auto& collected = chain.collector->collected();
  // Per-row batches: the four admitted singletons (batches 1-4), batch 5
  // rejected (ts 08 loses the full-buffer range check - no output record),
  // batch 6 the eviction pair (-D ts 06, +I ts 01), batch 7 the singleton.
  ASSERT_EQ(6, collected.size());
  std::vector<TsOutRow> emitted;
  for (const auto& record : collected) {
    auto kVector = record->record()->childAt(0)->as<SimpleVector<int32_t>>();
    auto vVector = record->record()->childAt(1)->as<SimpleVector<int32_t>>();
    auto tsVector = record->record()->childAt(2)->as<SimpleVector<Timestamp>>();
    for (auto i = 0; i < record->record()->size(); ++i) {
      emitted.push_back(
          {record->rowKind()->valueAt(i),
           kVector->valueAt(i),
           vVector->valueAt(i),
           tsVector->valueAt(i)});
    }
  }
  ASSERT_EQ(kTsExpected.size(), emitted.size());
  for (size_t i = 0; i < kTsExpected.size(); ++i) {
    EXPECT_EQ(kTsExpected[i].kind, emitted[i].kind) << "row " << i;
    EXPECT_EQ(kTsExpected[i].k, emitted[i].k) << "row " << i;
    EXPECT_EQ(kTsExpected[i].v, emitted[i].v) << "row " << i;
    EXPECT_EQ(kTsExpected[i].ts, emitted[i].ts) << "row " << i;
  }
  // The eviction pair is one record (one batch).
  ASSERT_EQ(2, collected[4]->record()->size());
  EXPECT_EQ(
      static_cast<int8_t>(RowKind::DELETE),
      collected[4]->rowKind()->valueAt(0));
  EXPECT_EQ(
      kTs6,
      collected[4]
          ->record()
          ->childAt(2)
          ->as<SimpleVector<Timestamp>>()
          ->valueAt(0));
  EXPECT_EQ(
      static_cast<int8_t>(RowKind::INSERT),
      collected[4]->rowKind()->valueAt(1));
  EXPECT_EQ(
      kTs1,
      collected[4]
          ->record()
          ->childAt(2)
          ->as<SimpleVector<Timestamp>>()
          ->valueAt(1));
}

// The operator reads the sort specification and the window end off the
// core TopN child - TopNRowNumberNode::limit under outputRankNumber,
// TopNNode::count without - resolving the sorting key names to input
// channels and freezing the per-key sort flags; the LRU key capacity folds
// the cacheSize over the child's window end.
TEST_F(AppendOnlyTopNRankerTest, topNChildSpecRead) {
  RankTestSpec spec;
  spec.rankStart = 2;
  spec.rankEnd = 4;
  spec.cacheSize = 9;
  spec.sortChannels = {1, 0};
  spec.ascending = {false, true};
  spec.nullsFirst = {false, true};
  spec.outputRankNumber = true;
  auto withRowNumber = specOf(*makeChain(spec).rank);
  EXPECT_EQ(2, withRowNumber.rankStart);
  EXPECT_EQ(4, withRowNumber.rankEnd);
  EXPECT_TRUE(withRowNumber.hasOffset);
  EXPECT_TRUE(withRowNumber.outputRankNumber);
  EXPECT_EQ((std::vector<column_index_t>{1, 0}), withRowNumber.sortKeyChannels);
  ASSERT_EQ(2, withRowNumber.sortFlags.size());
  EXPECT_FALSE(withRowNumber.sortFlags[0].ascending);
  EXPECT_FALSE(withRowNumber.sortFlags[0].nullsFirst);
  EXPECT_TRUE(withRowNumber.sortFlags[1].ascending);
  EXPECT_TRUE(withRowNumber.sortFlags[1].nullsFirst);
  // max(1, 9 / 4)
  EXPECT_EQ(2, withRowNumber.lruCapacity);

  spec.outputRankNumber = false;
  spec.cacheSize = 3;
  auto chain = makeChain(spec);
  auto withoutRowNumber = specOf(*chain.rank);
  EXPECT_EQ(4, withoutRowNumber.rankEnd);
  EXPECT_FALSE(withoutRowNumber.outputRankNumber);
  // The offset window is orthogonal to the child shape: rankStart stays 2.
  EXPECT_TRUE(withoutRowNumber.hasOffset);
  EXPECT_EQ(
      (std::vector<column_index_t>{1, 0}), withoutRowNumber.sortKeyChannels);
  // max(1, 3 / 4): a cacheSize below the window end still holds one key.
  EXPECT_EQ(1, withoutRowNumber.lruCapacity);
  EXPECT_EQ(1, cacheMaxSizeOf(*chain.rank));
}

// The planner path, end to end over one batch: a StreamRankNode wrapped in
// a StatefulPlanNode and handed to StatefulPlanner::plan is routed by its
// ranker node - the StreamTopNNode builds the AppendOnlyTopNRanker, and
// the planner builds the rank's downstream from the StatefulPlanNode's own
// targets (an identity project: a StatefulCalcOperator). The core TopN
// child of the StreamTopNNode is the specification carrier only: the
// ranker reads the sort specification and the window end off that very
// node object, and the operator it wraps is the EmptyOperator placeholder
// - no batch TopN operator is instantiated. One input batch through the
// planned chain produces the grouped TopN changelog.
TEST_F(AppendOnlyTopNRankerTest, plannerRoutesStreamRankToTopNAndRunsOneBatch) {
  RankTestSpec spec;
  spec.rankEnd = 2;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  const auto inType = inputTypeOf(spec);
  const auto topNNode = makeNode(spec, "rank-plan");
  const auto outputType = outputTypeOf(inType, true);
  std::vector<core::TypedExprPtr> projections;
  for (column_index_t i = 0; i < outputType->size(); ++i) {
    projections.push_back(std::make_shared<core::FieldAccessTypedExpr>(
        outputType->childAt(i), outputType->nameOf(i)));
  }
  auto identityProject = std::make_shared<core::ProjectNode>(
      core::PlanNodeId{"rank-plan-project"},
      outputType->names(),
      projections,
      std::make_shared<EmptyNode>(outputType));
  const auto rankNode = std::make_shared<StreamRankNode>(
      core::PlanNodeId{"rank-plan-node"},
      topNNode,
      topNNode->sortKeySelectorSpec(),
      outputType);

  core::PlanFragment planFragment;
  planFragment.planNode = std::make_shared<StatefulPlanNode>(
      rankNode,
      std::vector<core::PlanNodePtr>{std::make_shared<StatefulPlanNode>(
          identityProject, std::vector<core::PlanNodePtr>{})});
  auto chain = StatefulPlanner::plan(planFragment, driverCtx_.get(), nullptr);

  // Routed to the TopN ranker through its StreamTopNNode.
  auto* rank = dynamic_cast<AppendOnlyTopNRanker*>(chain.get());
  ASSERT_NE(nullptr, rank) << chain->op()->operatorType();
  // The core TopN child stays a specification carrier: the ranker holds
  // the very StreamTopNNode the StreamRankNode carried and reads the
  // window end and the sort channels off its TopN child; the wrapped
  // operator is the EmptyOperator placeholder, not a batch TopN operator.
  EXPECT_EQ(topNNode.get(), topNNodeOf(*rank).get());
  EXPECT_EQ(topNNode->topN().get(), topNNodeOf(*rank)->topN().get());
  const auto planned = specOf(*rank);
  EXPECT_EQ(spec.rankEnd, planned.rankEnd);
  EXPECT_EQ((std::vector<column_index_t>{1}), planned.sortKeyChannels);
  ASSERT_NE(nullptr, dynamic_cast<const EmptyOperator*>(chain->op().get()));
  EXPECT_EQ(
      nullptr, dynamic_cast<const exec::TopNRowNumber*>(chain->op().get()));
  EXPECT_EQ(nullptr, dynamic_cast<const exec::TopN*>(chain->op().get()));
  // The planner built the rank's downstream out of the plan's targets.
  ASSERT_EQ(1, chain->targets().size());
  EXPECT_NE(
      nullptr,
      dynamic_cast<const StatefulCalcOperator*>(chain->targets()[0].get()));

  // A collecting tap behind the planned chain (the public targets()
  // slot), then the production lifecycle: initialize, state backend, one
  // input batch.
  auto collector = std::make_unique<CollectingOperator>(
      driverCtx_.get(), "rank-plan-collector");
  auto* collectorPtr = collector.get();
  chain->targets().push_back(std::move(collector));
  chain->initialize();
  auto backend = makeStateBackend(0, kMaxParallelism);
  chain->initializeStateBackend(backend.get());
  feed(*rank, batch({{1, 30}, {1, 20}, {2, 5}}));

  OutRows expected{
      {0, 1, 30, false, 1},
      {1, 1, 30, false, 1},
      {2, 1, 20, false, 1},
      {0, 1, 30, false, 2},
      {0, 2, 5, false, 1}};
  expectOutRows(drain(*collectorPtr, true), expected, "the planned chain");
  EXPECT_EQ(
      (std::map<int64_t, size_t>{{1, 2}, {2, 1}}),
      storedRowCounts(*rank, {1, 2}));
  chain->close();
  EXPECT_TRUE(facilitiesReleased(*rank));
}
} // namespace facebook::velox::stateful::test

int main(int argc, char* argv[]) {
  testing::InitGoogleTest(&argc, argv);
  folly::Init init(&argc, &argv, false);
  gflags::ParseCommandLineFlags(&argc, &argv, true);
  return RUN_ALL_TESTS();
}
