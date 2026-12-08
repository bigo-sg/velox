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
#include "velox/experimental/stateful/rank/TopNBuffer.h"
#include "velox/experimental/stateful/state/HeapListState.h"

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
/// Row storage is the velox RowContainer: every stored row is one container
/// row over the full input schema, shared by the state list, the tree
/// buffer and the emissions - raw char* pointers, zero copies across the
/// three holders. Ordering lives in the per-key TopNBuffer (a multiset
/// ordered by the sort-key comparator, ties in arrival order); the state
/// list keeps every admitted row in arrival order (write-through, the
/// source of truth the cache miss replays) and the TopN buffers live in a
/// bounded SimpleLRUCache keyed by the serialized key value.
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

  void initialize() override;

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
    CachePin(AppendOnlyTopNRanker& ranker, const RowContainerStateKey& key);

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

  /// The row-number column or an offset rank range forces the
  /// with-row-number algorithm (the without-number eviction cannot filter
  /// inner ranks); otherwise the without-row-number eviction.
  void processRow(const RowContainerStateKey& key, vector_size_t inputRow)
      override;

  void processTopNWithRowNumber(
      const RowContainerStateKey& key,
      vector_size_t inputRow);

  void processTopNWithoutRowNumber(
      const RowContainerStateKey& key,
      vector_size_t inputRow);

  /// checkSortKeyInBufferRange (Flink TopNBuffer): empty buffer, strictly
  /// better than the worst row, or buffer not full yet.
  bool checkRange(vector_size_t inputRow, const Buffer& buffer) const;

  /// Drops the rows that fell past the rank window out of the tree and the
  /// state list (the truncation of the displacement chain walk) - the row
  /// storage of the dropped rows is reclaimed at the batch boundary
  /// (pendingErases_, after the emissions are materialized).
  void truncateOutOfWindow(const RowContainerStateKey& key, Buffer& buffer);

  /// Flink's input.equals(lastElement) of the no-rank-number eviction:
  /// defensive dead code, kept in the same position as Flink's equals
  /// check - a full buffer only admits strictly-better rows through
  /// checkRange, so the value-equal branch is unreachable in practice.
  bool sameStoredRow(const char* lhs, const char* rhs) const {
    return lhs == rhs;
  }

  void rewriteListState(const RowContainerStateKey& key, const Buffer& buffer);

  /// The sort-key comparator over container_ (the tree ordering); built in
  /// initialize() once container_ exists - every fresh tree buffer is
  /// copy-constructed from it. TopN-only: the tree buffer is the only
  /// consumer.
  TopNBuffer::SortKeyLess sortKeyLess_;

  /// The TopN state: the admitted rows in arrival order (write-through
  /// with the buffers), the source of truth the cache miss replays.
  std::shared_ptr<ListState<RowContainerStateKey, VoidNamespace, char*>>
      listState_;

  /// Bounded LRU of the per-key tree buffers, write-through over the list
  /// state (the source of truth): an evicted buffer is only a derived
  /// structure, its destructor frees tree nodes and never touches a state
  /// row, and the next touch of the key replays the list.
  std::unique_ptr<Cache> cache_;
};

} // namespace facebook::velox::stateful
