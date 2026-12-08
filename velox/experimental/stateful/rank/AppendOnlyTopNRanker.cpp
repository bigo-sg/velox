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

#include <algorithm>
#include <iterator>

namespace facebook::velox::stateful {

AppendOnlyTopNRanker::AppendOnlyTopNRanker(
    int32_t operatorId,
    exec::DriverCtx* driverCtx,
    const std::shared_ptr<const core::PlanNode>& node,
    std::vector<StatefulOperatorPtr> targets)
    : AbstractTopNRanker(operatorId, driverCtx, node, std::move(targets)),
      sortKeyLess_(nullptr, {}, {}) {
  // The shape contract of the class, pinned at construction with the same
  // identifications the planner routes by: the [1,1] range
  // (AbstractTopNRanker::isTop1) belongs to FastTop1Ranker and the FirstN
  // shape (AbstractTopNRanker::isFirstN - a single proctime ascending sort
  // key) to AppendOnlyFirstNRanker. A misrouted Top1 range or FirstN node
  // fails loud here instead of running the displacement chain or the
  // eviction on it (their -D/+I changelog folds the same but is not the
  // Top1 or the FirstN semantics).
  VELOX_CHECK(
      !isTop1(*node_) && !isFirstN(*node_),
      "AppendOnlyTopNRanker requires a rank range beyond [1,1] (the Top1 range belongs to FastTop1Ranker, without the FirstN shape), got rank range [{}, {}]",
      rankStart_,
      rankEnd_);
}

void AppendOnlyTopNRanker::initialize() {
  AbstractTopNRanker::initialize();
  // TopN-only stateless facility: the sort-key comparator binds to the
  // container the base built, and every fresh tree buffer is
  // copy-constructed from it.
  sortKeyLess_ =
      TopNBuffer::SortKeyLess(container_.get(), sortKeyChannels_, sortFlags_);
}

void AppendOnlyTopNRanker::registerState() {
  // Step 3: the admitted rows in a ListState of container row pointers -
  // the arrival-ordered source of truth (the tie order), write-through
  // with the buffers. The element serializer is the fail-loud
  // RowPtrSerializer (there is no checkpoint plane in this version).
  ListStateDescriptor<char*> descriptor(
      "rank-top-n", std::make_shared<RowPtrSerializer>(), memoryPool());
  listState_ = keyedBackend_->getOrCreateListState<VoidNamespace>(descriptor);
  // The TopN cache is created after the handle, before the first
  // addInput: a write-through bounded LRU over the list state - one slot
  // per key, the key count bound is lruCapacity_.
  cache_ = std::make_unique<Cache>(lruCapacity_);
}

void AppendOnlyTopNRanker::processRow(
    const RowContainerStateKey& key,
    vector_size_t inputRow) {
  // An offset rank range (hasOffset_) or the row-number column forces the
  // with-row-number algorithm because the without-number eviction cannot
  // filter inner ranks.
  if (outputRankNumber_ || hasOffset_) {
    processTopNWithRowNumber(key, inputRow);
  } else {
    processTopNWithoutRowNumber(key, inputRow);
  }
}

void AppendOnlyTopNRanker::close() {
  // Reverse construction order: the cache entries and the state handle
  // hold raw row pointers, so they die before the container; then the
  // base facilities and the base class.
  cache_.reset();
  listState_.reset();
  AbstractTopNRanker::close();
}

AppendOnlyTopNRanker::CachePin::CachePin(
    AppendOnlyTopNRanker& ranker,
    const RowContainerStateKey& key)
    : cache_(*ranker.cache_), keyBytes_(ranker.keyBytesFor(key)) {
  buffer_ = cache_.get(keyBytes_);
  if (buffer_ != nullptr) {
    // Hit: pinned and moved to the most-recent end by get().
    return;
  }
  // Miss: lazy rebuild - the stored list replays through upper_bound
  // insertion, sort-key order is restored by the comparator, arrival order
  // of ties by the list order (the state stores, the buffer orders).
  // Eviction never loses the facts: the list state holds every row
  // (write-through), so any evicted key replays the same.
  auto buffer = std::make_unique<Buffer>(ranker.sortKeyLess_);
  for (const auto& stored : ranker.listState_->get(key, ranker.ns_)) {
    TopNBuffer::insert(*buffer, stored);
  }
  Buffer* const raw = buffer.get();
  // One slot per key; the capacity unit is the key count. The two failure
  // causes of addPinned are unreachable under this protocol (the key is
  // absent because get() just missed, and no other pin is held while this
  // scope runs so pinnedSize + 1 <= lruCapacity >= 1), so the return value
  // is only CHECKed to fail loud. On failure the cache takes no ownership:
  // the local unique_ptr destroys the buffer before the CHECK unwinds.
  VELOX_CHECK(
      cache_.addPinned(keyBytes_, raw, 1),
      "AppendOnlyTopNRanker cache addPinned failed for a key get() missed");
  (void)buffer.release(); // the cache owns the buffer now
  buffer_ = raw;
}

AppendOnlyTopNRanker::CachePin::~CachePin() {
  cache_.release(keyBytes_);
}

void AppendOnlyTopNRanker::processTopNWithRowNumber(
    const RowContainerStateKey& key,
    vector_size_t inputRow) {
  CachePin pin(*this, key);
  Buffer& buffer = pin.buffer();
  // checkSortKeyInBufferRange (Flink TopNBuffer): empty buffer, strictly
  // better than the worst sort key, or buffer not full yet.
  if (!checkRange(inputRow, buffer)) {
    return;
  }
  // The row stores only after the range check admitted it - Flink copies
  // through inputRowSer.copy at the same position. The entry is written to
  // the state immediately and the tree buffer and the state list share the
  // same row pointer (write-through).
  char* row = storeRow(inputRow);
  listState_->add(key, ns_, row);
  const auto insertIt = TopNBuffer::insert(buffer, row);

  // Displacement chain of AppendOnlyTopNFunction#processElementWithRowNumber:
  // each row after the new one is pushed one rank down, the pair
  // (-U old holder, +U new holder) emitted per rank while inside the range.
  // The rank of the new row is its predecessor count plus one; the walk
  // stops at the window end, where the tail holder of an open rank takes
  // the +I (window not full yet).
  int64_t currentRank =
      static_cast<int64_t>(std::distance(buffer.begin(), insertIt)) + 1;
  const char* currentRow = row;
  for (auto it = std::next(insertIt);
       it != buffer.end() && currentRank <= rankEnd_;
       ++it) {
    const char* prevRow = *it;
    if (generateUpdateBefore_) {
      emit(prevRow, RowKind::UPDATE_BEFORE, currentRank);
    }
    emit(currentRow, RowKind::UPDATE_AFTER, currentRank);
    currentRow = prevRow;
    ++currentRank;
  }
  if (currentRank <= rankEnd_) {
    emit(currentRow, RowKind::INSERT, currentRank);
  }
  // Truncation of the out-of-window rows: the rows past the window end
  // leave the tree and the state list; their container rows are reclaimed
  // at the batch boundary (Flink keeps one ghost row past the walk instead
  // - never emitted, never readmitted, so the changelog is
  // indistinguishable).
  if (static_cast<int64_t>(buffer.size()) > rankEnd_) {
    truncateOutOfWindow(key, buffer);
  }
}

void AppendOnlyTopNRanker::processTopNWithoutRowNumber(
    const RowContainerStateKey& key,
    vector_size_t inputRow) {
  CachePin pin(*this, key);
  Buffer& buffer = pin.buffer();
  if (!checkRange(inputRow, buffer)) {
    return;
  }
  char* row = storeRow(inputRow);
  listState_->add(key, ns_, row);
  TopNBuffer::insert(buffer, row);

  // AppendOnlyTopNFunction#processElementWithoutRowNumber: over capacity,
  // evict the last row (-D) and emit the new row (+I); when the evicted row
  // is the input row itself, nothing is emitted. The evicted row's storage
  // is reclaimed at the batch boundary, after the -D emission is
  // materialized.
  if (static_cast<int64_t>(buffer.size()) > rankEnd_) {
    const auto worstIt = std::prev(buffer.end());
    const char* last = *worstIt;
    buffer.erase(worstIt);
    rewriteListState(key, buffer);
    pendingErases_.push_back(const_cast<char*>(last));
    if (sameStoredRow(row, last)) {
      return;
    }
    emit(last, RowKind::DELETE, 0);
  }
  emit(row, RowKind::INSERT, 0);
}

bool AppendOnlyTopNRanker::checkRange(
    vector_size_t inputRow,
    const Buffer& buffer) const {
  if (buffer.empty()) {
    return true;
  }
  // checkSortKeyInBufferRange: strictly better than the worst sort key
  // (*rbegin(), the lastEntry of the Flink tree) passes; ties on a full
  // buffer are rejected.
  const int cmp = compareSortKeys(inputRow, *buffer.rbegin());
  if (cmp < 0) {
    return true;
  }
  return static_cast<int64_t>(buffer.size()) < rankEnd_;
}

void AppendOnlyTopNRanker::truncateOutOfWindow(
    const RowContainerStateKey& key,
    Buffer& buffer) {
  auto firstErased = std::next(buffer.begin(), static_cast<int64_t>(rankEnd_));
  for (auto it = firstErased; it != buffer.end(); ++it) {
    pendingErases_.push_back(const_cast<char*>(*it));
  }
  buffer.erase(firstErased, buffer.end());
  rewriteListState(key, buffer);
}

void AppendOnlyTopNRanker::rewriteListState(
    const RowContainerStateKey& key,
    const Buffer& buffer) {
  // The list is rewritten in the tree's order; full sort-key ties keep
  // their arrival-relative order because the tree preserved it (the
  // replay produces the same tree from the same list).
  listState_->remove(key, ns_);
  for (const auto* stored : buffer) {
    listState_->add(key, ns_, const_cast<char*>(stored));
  }
}

} // namespace facebook::velox::stateful
