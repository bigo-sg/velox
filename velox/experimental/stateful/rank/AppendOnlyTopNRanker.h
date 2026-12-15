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
#include "velox/common/caching/SimpleLRUCache.h"
#include "velox/core/PlanNode.h"
#include "velox/exec/RowContainer.h"
#include "velox/experimental/stateful/KeySelector.h"
#include "velox/experimental/stateful/RowKind.h"
#include "velox/experimental/stateful/StatefulOperator.h"
#include "velox/experimental/stateful/StatefulPlanNode.h"
#include "velox/experimental/stateful/rank/TopNBuffer.h"
#include "velox/experimental/stateful/state/KeyedStateBackend.h"
#include "velox/experimental/stateful/state/StateBackend.h"
#include "velox/experimental/stateful/state/TypedState.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::stateful {

class AppendOnlyTopNRanker;

namespace test {
class AppendOnlyTopNRankerTest;
} // namespace test

/// The streaming TopN rank operator - the mirror of Flink
/// AppendOnlyTopNFunction over an insert-only stream: grouped TopN with the
/// row-number displacement chain, eager eviction (-D/+I) without the row
/// number, the offset window forcing the with-number algorithm, and every
/// rank-bearing emission gated through isInRankRange. TopN only: the Top1
/// and FirstN native branches are out of this version's boundary (rejected
/// at translation, with the Top1 range CHECKed here as defense in depth),
/// and there is no checkpoint plane: the checkpoint walk snapshots nothing
/// through the wrapped EmptyOperator.
///
/// The plan shape is the upstream three-piece tree: StreamRankNode ->
/// StreamTopNNode -> TopNRowNumberNode | TopNNode. The core TopN child is
/// the specification carrier only (its sortingKeys/sortingOrders carry the
/// sort specification and its limit/count carries rankEnd); it is never
/// instantiated as a batch operator. The key lives in the StateKeySpec
/// of the StreamTopNNode: the Flink-side transformation stays non-keyed
/// and this operator owns its keyed backend.
///
/// Row storage is the velox RowContainer: every stored row is one container
/// row over the full input schema, shared by the state list, the tree
/// buffer and the emissions - raw char* pointers, zero copies across the
/// three holders. Ordering lives in the per-key TopNBuffer (a multiset
/// ordered by the sort-key comparator, ties in arrival order); the state
/// list keeps every admitted row in arrival order (write-through, the
/// source of truth the cache miss replays) and the TopN buffers live in a
/// bounded SimpleLRUCache keyed by the serialized key value.
class AppendOnlyTopNRanker : public StatefulOperator {
 public:
  /// The first three parameters follow the upstream skeleton constructor
  /// (operatorId, driverCtx, node); 'node' must be a StreamTopNNode.
  AppendOnlyTopNRanker(
      int32_t operatorId,
      exec::DriverCtx* driverCtx,
      const std::shared_ptr<const core::PlanNode>& node,
      std::vector<StatefulOperatorPtr> targets);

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

  /// State introspection for the unit tests (upper-bound, replay and
  /// pin/release assertions).
  friend class test::AppendOnlyTopNRankerTest;

 private:
  /// One planned changelog row: the stored container row, its target
  /// Flink RowKind and (when outputRankNumber) the rank value it carries.
  struct EmitRow {
    const char* row;
    RowKind kind;
    int64_t rank;
  };

  /// Per-key tree buffer of stored rows (TopNBuffer.h): rows ordered by the
  /// sort-key comparator, ties in arrival order.
  using Buffer = TopNBuffer::Buffer;

  /// The bounded LRU of the per-key tree buffers (AppendOnlyTopNFunction
  /// kvSortedMap): one slot per key, the key is the serialized key value.
  using Cache = SimpleLRUCache<std::string, Buffer>;

  /// RAII pin of one cache entry - the only pin/release pairing form of
  /// this operator: the constructor takes the pin (a hit through get(), a
  /// miss through the replay and addPinned()), the destructor releases it
  /// with the very same key. A scope exit, normal or by exception, leaves
  /// zero pins behind, so the cache destructor's zero-pin CHECK never
  /// turns a failed task into a task-manager abort (release() on a key
  /// that is not present would dereference null).
  class CachePin {
   public:
    CachePin(AppendOnlyTopNRanker& ranker, const StateKeyHandle& key);

    ~CachePin();

    CachePin(const CachePin&) = delete;
    CachePin& operator=(const CachePin&) = delete;

    Buffer& buffer() const {
      return *buffer_;
    }

   private:
    Cache& cache_;
    std::string keyBytes_;
    Buffer* buffer_ = nullptr;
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

  void processTopNWithRowNumber(
      const StateKeyHandle& key,
      vector_size_t inputRow);

  void processTopNWithoutRowNumber(
      const StateKeyHandle& key,
      vector_size_t inputRow);

  /// checkSortKeyInBufferRange (Flink TopNBuffer): empty buffer, strictly
  /// better than the worst row, or buffer not full yet.
  bool checkRange(vector_size_t inputRow, const Buffer& buffer) const;

  /// Column-wise comparison of the sort-key channels (ascending x
  /// nullsFirst per column), input-batch row against a stored container
  /// row. Returns <0 / 0 / >0 from the input row's point of view.
  int compareSortKeys(vector_size_t inputRow, const char* stored) const;

  /// Drops the rows that fell past the rank window out of the tree and the
  /// state list (the truncation of the displacement chain walk) - the row
  /// storage of the dropped rows is reclaimed at the batch boundary
  /// (pendingErases_, after the emissions are materialized).
  void truncateOutOfWindow(const StateKeyHandle& key, Buffer& buffer);

  /// Flink's input.equals(lastElement) of the no-rank-number eviction:
  /// defensive dead code, kept in the same position as Flink's equals
  /// check - a full buffer only admits strictly-better rows through
  /// checkRange, so the value-equal branch is unreachable in practice.
  bool sameStoredRow(const char* lhs, const char* rhs) const {
    return lhs == rhs;
  }

  void rewriteListState(const StateKeyHandle& key, const Buffer& buffer);

  void emit(const char* row, RowKind kind, int64_t rank);

  RowVectorPtr buildEmitRowVector(const std::vector<EmitRow>& emissions);

  std::shared_ptr<FlatVector<int8_t>> buildEmitRowKinds(
      const std::vector<EmitRow>& emissions);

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
  /// rank range's default top N size equals rankEnd).
  const size_t lruCapacity_;
  const VoidNamespace ns_ = VoidNamespace::instance();

  /// The sort-key channels resolved from the TopN child's sortingKeys
  /// names against the input schema, and the per-channel CompareFlags
  /// (ascending, nullsFirst) frozen from its sortingOrders.
  const std::vector<column_index_t> sortKeyChannels_;
  const std::vector<CompareFlags> sortFlags_;

  /// The row storage of the operator: one RowContainer over the full input
  /// schema (all input columns, nullable), operator-held, batch-living -
  /// the state list, the tree buffers and the emissions all hold raw row
  /// pointers into it.
  std::unique_ptr<exec::RowContainer> container_;

  /// The sort-key comparator over container_ (the tree ordering); built in
  /// initialize() once container_ exists - every fresh tree buffer is
  /// copy-constructed from it.
  TopNBuffer::SortKeyLess sortKeyLess_;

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
  /// The key serializer of the backend-owned key table: produces the
  /// cache keys (the serialized key value, independent of the key
  /// handle's lifetime).
  std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer_;
  std::shared_ptr<TypedListState<VoidNamespace, char*>> listState_;

  /// Bounded LRU of the per-key tree buffers, write-through over the list
  /// state (the source of truth): an evicted buffer is only a derived
  /// structure, its destructor frees tree nodes and never touches a state
  /// row, and the next touch of the key replays the list.
  std::unique_ptr<Cache> cache_;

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

  /// Rows that left the window (truncation and eviction) of the current
  /// batch, reclaimed through container_->eraseRows at the batch boundary
  /// - after the emissions are materialized into fresh vectors, never
  /// before (an emitted row is a raw pointer into the container; the
  /// emission materialization must not look at a freed row).
  std::vector<char*> pendingErases_;
};

} // namespace facebook::velox::stateful
