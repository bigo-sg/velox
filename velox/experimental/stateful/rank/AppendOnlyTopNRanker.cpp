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

#include "velox/experimental/stateful/state/StateDescriptor.h"

namespace facebook::velox::stateful {

AppendOnlyTopNRanker::AppendOnlyTopNRanker(
    int32_t operatorId,
    exec::DriverCtx* driverCtx,
    const std::shared_ptr<const core::PlanNode>& node,
    std::vector<StatefulOperatorPtr> targets)
    : AbstractTopNRanker(operatorId, driverCtx, node, std::move(targets)),
      sortKeyLess_(sortKeyTypes_, sortFlags_) {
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

void AppendOnlyTopNRanker::registerState() {
  // Step 3: the TopN state is the "rank-top-n" list state of row values -
  // every admitted row is one CompactRow value in the list of its key, in
  // arrival order (the source of truth and the tie order), write-through
  // with the buffers. The value serializer names the input row type, so a
  // checkpoint of another row type is refused at restore.
  ListStateDescriptor<CompactRowValuePtr> descriptor(
      "rank-top-n",
      makeCompactRowValueSerializer(node_->inputType()),
      memoryPool());
  listState_ =
      rankBackend_->getOrCreateListState<VoidNamespace, CompactRowValuePtr>(
          descriptor);
  // The TopN cache is created after the handle, before the first
  // addInput: a write-through bounded LRU over the list state - one slot
  // per key, the key count bound is lruCapacity_.
  cache_ = std::make_unique<Cache>(lruCapacity_);
}

bool AppendOnlyTopNRanker::storesRows() const {
  return true;
}

void AppendOnlyTopNRanker::processRow(
    const StateKeyHandle& key,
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
  // (the tree buffers share the row values with the state entries) die
  // first; then the base facilities and the base class.
  cache_.reset();
  listState_.reset();
  AbstractTopNRanker::close();
}

AppendOnlyTopNRanker::CachePin::CachePin(
    AppendOnlyTopNRanker& ranker,
    const StateKeyHandle& key)
    : cache_(*ranker.cache_), keyBytes_(ranker.keyBytesFor(key)) {
  buffer_ = cache_.get(keyBytes_);
  if (buffer_ != nullptr) {
    // Hit: pinned and moved to the most-recent end by get().
    return;
  }
  // Miss: lazy rebuild - the stored row values of the key are decoded in
  // one call (at most rankEnd rows), their sort keys are read off the
  // decoded columns, and the entries replay through upper_bound insertion:
  // sort-key order is restored by the comparator, arrival order of ties by
  // the list's order (the state stores, the buffer orders). An empty list
  // builds an empty buffer without a decode. Eviction never loses the
  // facts: the state entry holds every row value (write-through), so any
  // evicted key replays the same.
  const auto stored = ranker.listState_->get(key, ranker.ns_);
  auto buffer = std::make_unique<Buffer>(ranker.sortKeyLess_);
  if (!stored.empty()) {
    const auto rows = decodeCompactRows(
        stored, ranker.node_->inputType(), ranker.memoryPool());
    const auto sortKeys = extractSortKeys(rows, ranker.sortKeyChannels_);
    for (size_t i = 0; i < stored.size(); ++i) {
      TopNBuffer::insert(
          *buffer,
          std::make_shared<const TopNBuffer::Entry>(
              TopNBuffer::Entry{stored[i], sortKeys[i]}));
    }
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
    const StateKeyHandle& key,
    vector_size_t inputRow) {
  CachePin pin(*this, key);
  Buffer& buffer = pin.buffer();
  // checkSortKeyInBufferRange (Flink TopNBuffer): empty buffer, strictly
  // better than the worst sort key, or buffer not full yet.
  if (!checkRange(inputRow, buffer)) {
    return;
  }
  // The row is stored only after the range check admitted it - Flink copies
  // through inputRowSer.copy at the same position. The input row is encoded
  // into a row value and appended to the key's list (the backend holds the
  // row, as Flink's dataState does); the tree buffer entry and the state
  // entry share the same value (write-through), the entry keeping a copy
  // of the row's sort key.
  const auto value = encodeRow(inputRow);
  listState_->add(key, ns_, value);
  const auto insertIt = TopNBuffer::insert(
      buffer,
      std::make_shared<const TopNBuffer::Entry>(
          TopNBuffer::Entry{value, inputSortKey(inputRow)}));

  // Displacement chain of AppendOnlyTopNFunction#processElementWithRowNumber:
  // each row after the new one is pushed one rank down, the pair
  // (-U old holder, +U new holder) emitted per rank while inside the range.
  // The rank of the new row is its predecessor count plus one; the walk
  // stops at the window end, where the tail holder of an open rank takes
  // the +I (window not full yet).
  int64_t currentRank =
      static_cast<int64_t>(std::distance(buffer.begin(), insertIt)) + 1;
  CompactRowValuePtr currentRow = value;
  for (auto it = std::next(insertIt);
       it != buffer.end() && currentRank <= rankEnd_;
       ++it) {
    const auto prevRow = (*it)->row;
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
  // leave the tree and the state entry, and their values are released
  // with their last reference (Flink keeps one ghost row past the walk
  // instead - never emitted, never readmitted, so the changelog is
  // indistinguishable).
  if (static_cast<int64_t>(buffer.size()) > rankEnd_) {
    truncateOutOfWindow(key, buffer);
  }
}

void AppendOnlyTopNRanker::processTopNWithoutRowNumber(
    const StateKeyHandle& key,
    vector_size_t inputRow) {
  CachePin pin(*this, key);
  Buffer& buffer = pin.buffer();
  if (!checkRange(inputRow, buffer)) {
    return;
  }
  const auto value = encodeRow(inputRow);
  listState_->add(key, ns_, value);
  const auto entry = std::make_shared<const TopNBuffer::Entry>(
      TopNBuffer::Entry{value, inputSortKey(inputRow)});
  TopNBuffer::insert(buffer, entry);

  // AppendOnlyTopNFunction#processElementWithoutRowNumber: over capacity,
  // evict the last row (-D) and emit the new row (+I); when the evicted row
  // is the input row itself, nothing is emitted. The evicted entry leaves
  // the tree here and the state entry with the rewrite below; its value
  // lives on through this scope and the -D emission, and is released with
  // the batch's emissions once they are materialized.
  if (static_cast<int64_t>(buffer.size()) > rankEnd_) {
    const auto worstIt = std::prev(buffer.end());
    const auto last = *worstIt;
    buffer.erase(worstIt);
    rewriteListState(key, buffer);
    if (sameStoredRow(entry, last)) {
      return;
    }
    emit(last->row, RowKind::DELETE, 0);
  }
  emit(value, RowKind::INSERT, 0);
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
  const int cmp =
      compareSortKeys(inputSortKey(inputRow), (*buffer.rbegin())->sortKey);
  if (cmp < 0) {
    return true;
  }
  return static_cast<int64_t>(buffer.size()) < rankEnd_;
}

void AppendOnlyTopNRanker::truncateOutOfWindow(
    const StateKeyHandle& key,
    Buffer& buffer) {
  // The rows past the window end leave the tree; the list is rewritten
  // from what remains, so the out-of-window values are held by nothing of
  // the state afterwards and are released with their last reference.
  buffer.erase(
      std::next(buffer.begin(), static_cast<int64_t>(rankEnd_)), buffer.end());
  rewriteListState(key, buffer);
}

void AppendOnlyTopNRanker::rewriteListState(
    const StateKeyHandle& key,
    const Buffer& buffer) {
  // The list is rewritten in the tree's order; full sort-key ties keep
  // their arrival-relative order because the tree preserved it (the
  // replay produces the same tree from the same list). remove() drops the
  // entry alone and every row value that remains is appended again - a
  // shared pointer each, no byte is copied.
  listState_->remove(key, ns_);
  for (const auto& entry : buffer) {
    listState_->add(key, ns_, entry->row);
  }
}

} // namespace facebook::velox::stateful
