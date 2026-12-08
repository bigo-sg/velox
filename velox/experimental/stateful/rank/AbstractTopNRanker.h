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

#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "velox/common/base/CompareFlags.h"
#include "velox/core/PlanNode.h"
#include "velox/exec/RowContainer.h"
#include "velox/experimental/stateful/KeySelector.h"
#include "velox/experimental/stateful/RowKind.h"
#include "velox/experimental/stateful/StatefulOperator.h"
#include "velox/experimental/stateful/StatefulPlanNode.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/KeyedStateBackend.h"
#include "velox/experimental/stateful/state/StateBackend.h"
#include "velox/experimental/stateful/state/TypedState.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::stateful {

class AbstractTopNRanker;

namespace test {
class AbstractTopNRankerTestBase;
} // namespace test

/// Base class of the streaming rank operators - the mirror of Flink
/// AbstractTopNFunction. The base owns the plan reading (the rank range,
/// the sort specification, the row-number and update-before settings, the
/// LRU key bound), the row storage (one RowContainer over the full input
/// schema), the keyed state backend and the batch skeleton, and pins the
/// order of the two lifecycle protocols through template methods: a
/// derived class only supplies the state handle registration (step 3 of
/// initializeStateBackend) and the per-row algorithm (step 4 of addInput).
/// FastTop1Ranker, AppendOnlyTopNRanker and AppendOnlyFirstNRanker are the
/// three siblings, as FastTop1Function, AppendOnlyTopNFunction and
/// AppendOnlyFirstNFunction are on the Flink side.
///
/// initializeStateBackend: (1) the one keyed-backend creation entry, (2)
/// the key selector bound to the backend-owned key table, (3) the derived
/// registerState() - exactly one rank state handle per operator, (4) no
/// AggregatingState wiring (Value/List handles have no accumulator
/// layout), (5) the forward to the base class (the targets), always
/// after step 3.
///
/// addInput: (1) the insert-only row-kind gate, (2) the key probe, (3)
/// the one-shot batch decode, (4) the per-row null-partition-key gate
/// followed by the derived processRow(), the changelog planned through
/// emit(), (5/6) one changelog record per batch, materialized into fresh
/// output columns out of the stored rows, (7) the batch boundary in a
/// fixed order: the retired rows are erased after the emissions
/// materialized, the key-bytes memo is dropped, then the backend advances.
///
/// Row storage is the velox RowContainer: every stored row is one
/// container row over the full input schema, shared by the state handles
/// and the emissions - raw char* pointers. Ordering is the sort-key
/// comparator compareSortKeys (the Flink sortKeyComparator): column-wise
/// over the sort-key channels with the per-column null ordering.
///
/// The plan shape is the upstream three-piece tree: StreamRankNode ->
/// StreamTopNNode -> TopNRowNumberNode | TopNNode. The core TopN child is
/// the specification carrier only (its sortingKeys/sortingOrders carry the
/// sort specification and its limit/count carries rankEnd); it is never
/// instantiated as a batch operator. The key lives in the StateKeySpec
/// of the StreamTopNNode: the Flink-side transformation stays non-keyed
/// and the operator owns its keyed backend. isFirstN() identifies the
/// FirstN shape (the flag the translation sets for a single proctime
/// ascending sort key - the Flink StreamExecRank branch checked ahead of
/// Top1) the planner routes to AppendOnlyFirstNRanker; isTop1() identifies
/// the [1,1] rank range (the Flink RankUtil.isTop1) the planner routes to
/// FastTop1Ranker; every other range goes to AppendOnlyTopNRanker.
///
/// There is no checkpoint plane in this version: the checkpoint walk
/// snapshots nothing through the wrapped EmptyOperator, so the fail-loud
/// RowPtrSerializer only satisfies the state descriptor CHECKs.
class AbstractTopNRanker : public StatefulOperator {
 public:
  /// The first three parameters follow the upstream skeleton constructor
  /// (operatorId, driverCtx, node); 'node' must be a StreamTopNNode.
  AbstractTopNRanker(
      int32_t operatorId,
      exec::DriverCtx* driverCtx,
      const std::shared_ptr<const core::PlanNode>& node,
      std::vector<StatefulOperatorPtr> targets);

  /// The Top1 identification (the Flink RankUtil.isTop1): the rank range
  /// is exactly [1,1] - rankStart 1 and a TopN child limit/count of 1,
  /// under either child shape. The single source of the planner routing
  /// and of the shape CHECK of the three derived classes (the Top1 class
  /// requires it, the TopN class rejects it, the FirstN class ignores it:
  /// the FirstN identification takes precedence).
  static bool isTop1(const StreamTopNNode& node);

  /// The FirstN identification (the Flink StreamExecRank branch ahead of
  /// Top1: a single proctime ascending sort key): the firstN plan flag.
  /// The identification itself runs on the Flink logical types at the
  /// translation - the proctime attribute is lost before the plan reaches
  /// this side (a proctime column arrives as a plain timestamp) - so the
  /// flag is the only carrier. The single source of the planner routing
  /// and of the shape CHECK of the three derived classes.
  static bool isFirstN(const StreamTopNNode& node);

  void initialize() override;

  void initializeStateBackend(StateBackend* stateBackend) override;

  /// The rank state lives on the operator's own keyed backend, outside the
  /// base class slot the checkpoint walk drives, so the walk's restoring
  /// phase does not reach it: both hooks advance the rank backend first
  /// (registering -> restoring -> running, the lifecycle every backend is
  /// sealed with, checkpoint or not) and then let the base implementation
  /// forward the walk to the targets.
  void beginRestore() override;

  void completeRestore() override;

  void addInput(StreamElementPtr input) override;

  /// Rank emits from addInput; there is nothing to pull from the wrapped
  /// placeholder operator, so the base advance() (getOutput-driven) would be
  /// a no-op that only misreports sourceEmpty_ on a mid-chain operator.
  void advance() override {}

  void close() override;

 protected:
  /// The hook of initializeStateBackend step 3: registers the derived
  /// class's rank state handle (exactly one per operator) and builds
  /// whatever derived structure lives above it, after the handle and
  /// before the first addInput.
  virtual void registerState() = 0;

  /// The hook of addInput step 4: the per-row algorithm - the state
  /// resolution and the business logic of one input row under 'key'. The
  /// null-partition-key gate has already run for the row; every emission
  /// goes through emit().
  virtual void processRow(
      const StateKeyHandle& key,
      vector_size_t inputRow) = 0;

  /// Fail-loud serializer of the rank state rows: a stored element is a
  /// container row pointer - raw, non-owning, meaningful only inside the
  /// operator that owns the RowContainer. This version has no checkpoint
  /// plane (checkpoint/restore is out of scope for this version and a
  /// restore leaves the rank state empty), so the serializer only satisfies
  /// the state descriptor CHECKs and fails loud on any actual use. Defined
  /// in the class body: each derived class constructs its own descriptors
  /// and needs the complete type in its own translation unit.
  class RowPtrSerializer : public TypeSerializer<char*> {
   public:
    std::string schemaId() const override {
      return "row-container-row:v1";
    }

    std::string serialize(char* const& /*row*/) override {
      VELOX_FAIL(
          "Rank state rows are not serializable in this version "
          "(checkpoint/restore is out of scope for this version)");
    }

    char* deserialize(std::string_view /*str*/) override {
      VELOX_FAIL(
          "Rank state rows are not deserializable in this version "
          "(checkpoint/restore is out of scope for this version)");
    }
  };

  /// One planned changelog row: the stored container row, its target
  /// Flink RowKind and (when outputRankNumber) the rank value it carries.
  struct EmitRow {
    const char* row;
    RowKind kind;
    int64_t rank;
  };

  // addInput steps (numbered as in the other stateful operators).
  void checkInputRowKinds(const StreamRecord& record) const;

  /// Batch-decodes every input column of the current batch once; the
  /// stores, the null-partition-key gate and the input side of every
  /// comparison read through these.
  void decodeInputBatch(const RowVectorPtr& input);

  /// Flink keys null keys as one group; this version fails loud instead
  /// (TODO: decide whether to align with Flink's null-key grouping in a
  /// follow-up version).
  void checkPartitionKeyNotNull(vector_size_t inputRow) const;

  /// Allocates one container row and stores every input column of
  /// 'inputRow' into it (the inputRowSer.copy mirror of Flink's storage
  /// write).
  char* storeRow(vector_size_t inputRow);

  /// The serialized key value of 'key' - the cache key - memoized per
  /// distinct key for the current batch (one serialization per distinct
  /// key per batch; the key handle is only valid within the batch, so the
  /// memo is cleared at the batch boundary).
  const std::string& keyBytesFor(const StateKeyHandle& key);

  /// Column-wise comparison of the sort-key channels (ascending x
  /// nullsFirst per column), input-batch row against a stored container
  /// row. Returns <0 / 0 / >0 from the input row's point of view.
  int compareSortKeys(vector_size_t inputRow, const char* stored) const;

  void emit(const char* row, RowKind kind, int64_t rank);

  RowVectorPtr buildEmitRowVector(const std::vector<EmitRow>& emissions);

  std::shared_ptr<FlatVector<int8_t>> buildEmitRowKinds(
      const std::vector<EmitRow>& emissions);

  /// State introspection for the unit tests of the three derived classes
  /// (upper-bound, replay and pin/release assertions); the derived classes
  /// befriend their concrete fixtures the same way.
  friend class test::AbstractTopNRankerTestBase;

  const std::shared_ptr<const StreamTopNNode> node_;
  const int64_t rankStart_;
  /// The window end read from the core TopN child (TopNRowNumberNode::limit
  /// / TopNNode::count); the carrier is int32 and the translation rejects
  /// a larger rank end before the plan reaches this operator.
  const int64_t rankEnd_;
  const bool hasOffset_;
  const bool outputRankNumber_;
  const bool generateUpdateBefore_;
  /// LRU key bound: max(1, cacheSize / rankEnd) - the
  /// AppendOnlyTopNFunction#open fold of the plan's cacheSize (the constant
  /// rank range's default top N size equals rankEnd). The two cache-bearing
  /// derived classes size their SimpleLRUCache with it; the FirstN class
  /// has no cache and does not consume it.
  const size_t lruCapacity_;
  const VoidNamespace ns_ = VoidNamespace::instance();

  /// The sort-key channels resolved from the TopN child's sortingKeys
  /// names against the input schema, and the per-channel CompareFlags
  /// (ascending, nullsFirst) frozen from its sortingOrders.
  const std::vector<column_index_t> sortKeyChannels_;
  const std::vector<CompareFlags> sortFlags_;

  /// The row storage of the operator: one RowContainer over the full input
  /// schema (all input columns, nullable), operator-held, batch-living -
  /// the state handles, the derived caches and the emissions all hold raw
  /// row pointers into it. Declared ahead of every other runtime facility
  /// so that a destruction without close() tears it down last.
  std::unique_ptr<exec::RowContainer> container_;

  /// Batch-decoded input columns of the current addInput batch (filled by
  /// decodeInputBatch, read by storeRow, the null-partition-key gate and
  /// the input-side comparator); mutable because the const compare path
  /// reads the batch state.
  mutable std::vector<DecodedVector> decodedInput_;
  /// The operator's own keyed state backend (typed state API), held
  /// through the engine-neutral base class the creation entry hands back.
  /// Named apart from the base class's own backend slot on purpose: the
  /// rank state must stay outside that slot, which the checkpoint walk
  /// snapshots. Null until initializeStateBackend() assigned it, so an
  /// operator-level close() guards the dereference. Declared after
  /// container_ so it is destroyed before it.
  std::unique_ptr<KeyedStateBackend> rankBackend_;
  std::unique_ptr<KeySelector> keySelector_;

  /// Rows that left the state of the current batch (truncation, eviction
  /// and the row a replacement retired), reclaimed through
  /// container_->eraseRows at the batch boundary
  /// - after the emissions are materialized into fresh vectors, never
  /// before (an emitted row is a raw pointer into the container; the
  /// emission materialization must not look at a freed row).
  std::vector<char*> pendingErases_;

 private:
  /// The key serializer of the backend-owned key table: produces the
  /// cache keys (the serialized key value, independent of the key
  /// handle's lifetime).
  std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer_;

  /// Hasher of the per-batch key memo: the key handle's own cached hash.
  struct StateKeyHandleHasher {
    size_t operator()(const StateKeyHandle& key) const {
      return key.hash();
    }
  };

  /// The per-batch memo of the serialized key values, keyed by the batch
  /// key handle (its hash, its exact key equality); cleared at every
  /// batch boundary (the handles die with the batch - the backend may
  /// reclaim key rows in reclaim()).
  std::unordered_map<StateKeyHandle, std::string, StateKeyHandleHasher>
      keyBytes_;

  /// Changelog rows planned by the current input batch (batch-granularity
  /// output, row-granularity semantics).
  std::vector<EmitRow> emissions_;
};

} // namespace facebook::velox::stateful
