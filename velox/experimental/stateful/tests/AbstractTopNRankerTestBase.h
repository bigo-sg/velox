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

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <folly/Conv.h>

#include "velox/buffer/Buffer.h"
#include "velox/core/Expressions.h"
#include "velox/core/ITypedExpr.h"
#include "velox/core/PlanFragment.h"
#include "velox/core/PlanNode.h"
#include "velox/exec/Driver.h"
#include "velox/exec/HashPartitionFunction.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/experimental/stateful/EmptyOperator.h"
#include "velox/experimental/stateful/StateKeySpec.h"
#include "velox/experimental/stateful/StatefulPlanNode.h"
#include "velox/experimental/stateful/StatefulTask.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/experimental/stateful/rank/AbstractTopNRanker.h"
#include "velox/experimental/stateful/rank/CompactRowValue.h"
#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/KeyedStateBackend.h"
#include "velox/experimental/stateful/state/heap/HashMapStateBackend.h"
#include "velox/type/Type.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::stateful::test {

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
  // The FirstN shape flag crossing the plan: true marks the node the
  // translation identified as FirstN (a single proctime ascending sort
  // key); the default keeps the TopN and Top1 nodes unchanged.
  bool firstN = false;
};

// The shared fixture of the three rank operator test targets
// (AppendOnlyTopNRankerTest, FastTop1RankerTest and
// AppendOnlyFirstNRankerTest): the task and driver context, the plan
// construction, the input batches, the changelog decoding and the expectation
// helpers. Every helper that touches the operator is a template on the concrete
// ranker class R, because the ranker classes befriend this fixture and
// friendship does not extend to a base class: a protected base member is
// reachable through an R object only. The feed helpers read R::cache_ and so
// instantiate for the two cache-bearing ranker classes only; the FirstN target
// feeds its operator directly. At named scope (not the anonymous namespace) so
// the friend declarations in the ranker headers name this exact class.
class AbstractTopNRankerTestBase : public exec::test::OperatorTestBase {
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
        "rank_test_task",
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
  // StateKeySpec (the partition key channels), the input type and the
  // FirstN flag of the spec.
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
        inType,
        spec.firstN);
  }

  std::shared_ptr<const StreamTopNNode> makeNode(
      const RankTestSpec& spec,
      const std::string& planNodeId) const {
    return makeNodeWithChild(spec, planNodeId, spec.outputRankNumber);
  }

  // A full rank chain: one ranker of the class R with one collecting
  // downstream operator, initialized the production way (initialize then
  // initializeStateBackend, as StatefulPlanner does). The wrapped operator
  // is the EmptyOperator placeholder the constructor builds - the
  // production shape of StatefulPlanner::transformStreamRankOperator (no
  // checkpoint plane). With a keyed target (makeChainFor's last argument)
  // the rank operator's target is a KeyedPhaseObserver owning a keyed
  // backend in the base class slot, and the collector sits behind it.
  template <typename R>
  struct RankChain {
    std::unique_ptr<R> rank;
    CollectingOperator* collector;
    std::unique_ptr<HashMapStateBackend> backend;
    // Null unless the chain was built with a keyed target.
    KeyedPhaseObserver* keyedTarget = nullptr;
  };

  // Unique plan node id per chain, shared by the concrete fixtures (the
  // rank operator test targets and their direct-construction cases):
  // several chains share one task in the LRU comparison tests, and
  // operators name their memory pools after the plan node id + operator
  // id.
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

  // The rank operator of 'spec' over 'targets', stopped right after
  // initialize() - the point StatefulPlanner hands the state backend over.
  template <typename R>
  std::unique_ptr<R> makeInitializedRankFor(
      const RankTestSpec& spec,
      const std::string& planNodeId,
      std::vector<StatefulOperatorPtr> targets) {
    auto node = makeNode(spec, planNodeId);
    auto rank =
        std::make_unique<R>(0, driverCtx_.get(), node, std::move(targets));
    rank->initialize();
    return rank;
  }

  template <typename R>
  RankChain<R> makeChainFor(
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
    auto rank = makeInitializedRankFor<R>(spec, planNodeId, std::move(targets));
    rank->initializeStateBackend(backend.get());
    return RankChain<R>{
        std::move(rank), collectorPtr, std::move(backend), keyedTargetPtr};
  }

  // A rank chain stopped right after initialize():
  // initializeStateBackend() has not run, so the operator owns no keyed
  // backend, no key selector and no state handle yet - what a failed
  // state backend initialization leaves behind for close().
  template <typename R>
  RankChain<R> makeChainForWithoutStateBackend(const RankTestSpec& spec) {
    const auto planNodeId = fmt::format("rank-{}", nextChainId());
    auto collector = std::make_unique<CollectingOperator>(
        driverCtx_.get(), planNodeId + "-collector");
    auto* collectorPtr = collector.get();
    std::vector<StatefulOperatorPtr> targets;
    targets.push_back(std::move(collector));
    auto rank = makeInitializedRankFor<R>(spec, planNodeId, std::move(targets));
    return RankChain<R>{std::move(rank), collectorPtr, nullptr, nullptr};
  }

  // Frames one checkpoint record the way the stateful-operator walk frames
  // an operator's keyed-state stream (the magic "VSKR", the envelope version
  // 1, the owning plan node id, the stream) - laid out here independently
  // of the implementation, so a record of another node can be handed to
  // the walk.
  static std::string framedCheckpointRecord(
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

  // The lifecycle phase of the operator's own keyed backend (friend
  // access): the walk assertions of the checkpoint-boundary tests.
  static BackendPhase backendPhaseOf(const AbstractTopNRanker& rank) {
    return rank.rankBackend_->phase();
  }

  // Whether the operator still holds its own keyed backend (friend
  // access): the precondition of the close-before-backend test.
  static bool holdsBackend(const AbstractTopNRanker& rank) {
    return rank.rankBackend_ != nullptr;
  }

  // Whether the base facilities of the operator are all released (friend
  // access): the backend, the key selector, the key serializer and the
  // batch row encoder - the release assertions of the close() tests (the
  // derived cache and state handle are released by the derived close()
  // ahead of them).
  static bool baseFacilitiesReleased(const AbstractTopNRanker& rank) {
    return rank.rankBackend_ == nullptr && rank.keySelector_ == nullptr &&
        rank.keySerializer_ == nullptr && rank.encoder_ == nullptr;
  }

  // The rank backend's checkpoint stream (friend access): the state-level
  // snapshot of the rank state, outside the operator-level walk.
  template <typename R>
  static std::string snapshotBytesOf(R& rank) {
    return rank.rankBackend_->snapshotBytes();
  }

  // Restores a checkpoint stream into the rank backend of a chain that
  // registered its state and has not run yet (friend access).
  template <typename R>
  static void restoreInto(R& rank, const std::string& bytes) {
    rank.rankBackend_->restoreBytes(bytes);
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
  // RAII scope guard of one row's processing), and the cache stays within
  // its key bound. The two cache-bearing ranker classes (FastTop1Ranker
  // and AppendOnlyTopNRanker) build their cache in registerState, so the
  // cache exists on every fed chain of theirs; AppendOnlyFirstNRanker has
  // no cache member and does not instantiate these helpers.
  template <typename R>
  void expectNoPins(const R& rank, const char* context) {
    const auto stats = rank.cache_->stats();
    EXPECT_EQ(0, stats.pinnedSize) << context;
    EXPECT_LE(stats.curSize, rank.lruCapacity_) << context;
  }

  template <typename R>
  void feed(R& rank, const RowVectorPtr& input) {
    rank.addInput(std::make_shared<StreamRecord>("rank", input));
    expectNoPins(rank, "after the batch");
  }

  // Every row of the records [fromRecord, end) as "[kind] {<column values>}"
  // - the record-granular changelog comparison over an input schema of
  // any shape (a null column prints as "null").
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

  // Drops the per-batch key-bytes memo of 'rank' (friend access): the
  // memo is the base class's private state, keyed by the batch's handles.
  template <typename R>
  void clearKeyBytesMemo(R& rank) {
    rank.keyBytes_.clear();
  }

  template <typename R>
  void feedWithKinds(
      R& rank,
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

  // The v column of one stored row value, read back through the row
  // value decode (the emission path).
  template <typename R>
  int64_t storedRowValueOf(const R& rank, const CompactRowValue* row) {
    // A non-owning alias of the state's value: the state keeps the owner.
    const CompactRowValuePtr alias(row, [](const CompactRowValue*) {});
    const RowVectorPtr rows =
        decodeCompactRows({alias}, rank.node_->inputType(), pool());
    return rows->childAt(1)->as<SimpleVector<int64_t>>()->valueAt(0);
  }

  // Decodes records [fromRecord, end) of the collector for the fixtures
  // whose layout is not the (k, v[, rn]) one of drain(): one vector per
  // emitted row, holding the row kind followed by the BIGINT 'columns'
  // (fixture column indexes) in the given order.
  std::vector<std::vector<int64_t>> drainBigIntRows(
      const CollectingOperator& collector,
      const std::vector<column_index_t>& columns,
      size_t fromRecord = 0) {
    std::vector<std::vector<int64_t>> rows;
    const auto& collected = collector.collected();
    for (size_t r = fromRecord; r < collected.size(); ++r) {
      const auto& record = collected[r];
      const auto& vector = record->record();
      for (auto i = 0; i < vector->size(); ++i) {
        std::vector<int64_t> row;
        row.reserve(columns.size() + 1);
        row.push_back(record->rowKind()->valueAt(i));
        for (const auto column : columns) {
          row.push_back(
              vector->childAt(column)->as<SimpleVector<int64_t>>()->valueAt(i));
        }
        rows.push_back(std::move(row));
      }
    }
    return rows;
  }

  static std::string bigIntRowsToString(
      const std::vector<std::vector<int64_t>>& rows) {
    std::string out;
    for (const auto& row : rows) {
      out += "[";
      for (size_t i = 0; i < row.size(); ++i) {
        if (i > 0) {
          out += " ";
        }
        out += std::to_string(row[i]);
      }
      out += "]";
    }
    return out;
  }

  void expectBigIntRows(
      const std::vector<std::vector<int64_t>>& actual,
      const std::vector<std::vector<int64_t>>& expected,
      const std::string& context) {
    ASSERT_EQ(expected.size(), actual.size())
        << context << ": " << bigIntRowsToString(actual);
    for (size_t i = 0; i < expected.size(); ++i) {
      EXPECT_EQ(expected[i], actual[i]) << context << " row " << i;
    }
  }

  std::shared_ptr<folly::CPUThreadPoolExecutor> executor_;
  std::shared_ptr<StatefulTask> task_;
  std::shared_ptr<exec::Driver> driver_;
  std::unique_ptr<exec::DriverCtx> driverCtx_;
};

} // namespace facebook::velox::stateful::test
