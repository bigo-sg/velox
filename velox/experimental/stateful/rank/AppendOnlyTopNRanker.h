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
#include <vector>

#include "velox/common/caching/SimpleLRUCache.h"
#include "velox/experimental/stateful/rank/AbstractTopNRanker.h"
#include "velox/experimental/stateful/rank/CompactRowValue.h"
#include "velox/experimental/stateful/rank/TopNBuffer.h"
#include "velox/experimental/stateful/state/TypedState.h"

namespace facebook::velox::stateful {

class AppendOnlyTopNRanker;

namespace test {
class AbstractTopNRankerTestBase;
class AppendOnlyTopNRankerTest;
} // namespace test

/// The streaming TopN rank operator - the mirror of Flink
/// AppendOnlyTopNFunction over an insert-only stream, the sibling of
/// FastTop1Ranker under AbstractTopNRanker: grouped TopN with the
/// row-number displacement chain, eager eviction (-D/+I) without the row
/// number, the offset window forcing the with-number algorithm, and every
/// rank-bearing emission gated through isInRankRange. The rank range is
/// everything but [1,1]: the Top1 range belongs to FastTop1Ranker and is
/// rejected at construction (the planner routes by
/// AbstractTopNRanker::isTop1), and so is the FirstN shape (a single
/// proctime ascending sort key - AppendOnlyFirstNRanker, routed ahead of
/// the range identification). There is no checkpoint plane: the
/// checkpoint walk snapshots nothing through the wrapped EmptyOperator.
///
/// Rows are the values of the state, as they are in Flink: every admitted
/// row is encoded once into a CompactRowValue (the upstream CompactRow
/// bytes of the row, self-contained and immutable) and appended to the
/// "rank-top-n" TypedListState of its key - the source of truth, shared as
/// one value by the state entry, the tree buffer and the emissions, and
/// released by its last reference (a row leaving the rank window is
/// dropped from the list, there is no retire step). Ordering lives in the
/// per-key TopNBuffer (a multiset of entries ordered by the sort-key
/// comparator, ties in arrival order); each entry keeps a copy of its row's
/// sort key, so comparisons never decode a row, and a cache miss decodes
/// the key's list once to rebuild them. The state entry keeps every
/// admitted row of the key in arrival order (write-through) and the TopN
/// buffers live in a bounded SimpleLRUCache keyed by the serialized key
/// value.
class AppendOnlyTopNRanker : public AbstractTopNRanker {
 public:
  /// The same four parameters as the base constructor; 'node' must be a
  /// StreamTopNNode of a rank range beyond [1,1] that is not the FirstN
  /// shape (fail loud otherwise: AbstractTopNRanker::isFirstN).
  AppendOnlyTopNRanker(
      int32_t operatorId,
      exec::DriverCtx* driverCtx,
      const std::shared_ptr<const core::PlanNode>& node,
      std::vector<StatefulOperatorPtr> targets);

  void close() override;

  /// State introspection for the unit tests (upper-bound, replay and
  /// pin/release assertions); the shared rank fixture is a friend too.
  friend class test::AbstractTopNRankerTestBase;
  friend class test::AppendOnlyTopNRankerTest;

 private:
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

  void registerState() override;

  /// The TopN state is row values: every admitted row is encoded.
  bool storesRows() const override;

  /// The row-number column or an offset rank range forces the
  /// with-row-number algorithm (the without-number eviction cannot filter
  /// inner ranks); otherwise the without-row-number eviction.
  void processRow(const StateKeyHandle& key, vector_size_t inputRow) override;

  void processTopNWithRowNumber(
      const StateKeyHandle& key,
      vector_size_t inputRow);

  void processTopNWithoutRowNumber(
      const StateKeyHandle& key,
      vector_size_t inputRow);

  /// checkSortKeyInBufferRange (Flink TopNBuffer): empty buffer, strictly
  /// better than the worst row, or buffer not full yet.
  bool checkRange(vector_size_t inputRow, const Buffer& buffer) const;

  /// Drops the rows that fell past the rank window out of the tree and the
  /// state entry (the truncation of the displacement chain walk): the list
  /// is rewritten without them, so their values are released with their
  /// last reference once the emissions of the batch were materialized.
  void truncateOutOfWindow(const StateKeyHandle& key, Buffer& buffer);

  /// Flink's input.equals(lastElement) of the no-rank-number eviction:
  /// defensive dead code, kept in the same position as Flink's equals
  /// check - a full buffer only admits strictly-better rows through
  /// checkRange, so the value-equal branch is unreachable in practice.
  /// Two entries hold the same row when their values are one object.
  bool sameStoredRow(
      const std::shared_ptr<const TopNBuffer::Entry>& lhs,
      const std::shared_ptr<const TopNBuffer::Entry>& rhs) const {
    return lhs->row == rhs->row;
  }

  void rewriteListState(const StateKeyHandle& key, const Buffer& buffer);

  /// The sort-key comparator of the tree entries (the tree ordering): the
  /// sort-key types and flags, stateless - every fresh tree buffer is
  /// copy-constructed from it. TopN-only: the tree buffer is the only
  /// consumer.
  TopNBuffer::SortKeyLess sortKeyLess_;

  /// The TopN state: the admitted row values of every key in arrival
  /// order (write-through with the buffers), the source of truth the cache
  /// miss replays - held by the backend.
  std::shared_ptr<TypedListState<VoidNamespace, CompactRowValuePtr>> listState_;

  /// Bounded LRU of the per-key tree buffers, write-through over the list
  /// state (the source of truth): an evicted buffer is only a derived
  /// structure, its destructor releases the entries' references and never
  /// touches a state entry (the state still holds every row value), and
  /// the next touch of the key replays the state entry.
  std::unique_ptr<Cache> cache_;
};

} // namespace facebook::velox::stateful
