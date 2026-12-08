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
#include "velox/experimental/stateful/rank/FastTop1Ranker.h"

#include "velox/experimental/stateful/state/StateDescriptor.h"

namespace facebook::velox::stateful {

FastTop1Ranker::FastTop1Ranker(
    int32_t operatorId,
    exec::DriverCtx* driverCtx,
    const std::shared_ptr<const core::PlanNode>& node,
    std::vector<StatefulOperatorPtr> targets)
    : AbstractTopNRanker(operatorId, driverCtx, node, std::move(targets)) {
  // The shape contract of the class, pinned at construction with the same
  // identifications the planner routes by: only the [1,1] range
  // (AbstractTopNRanker::isTop1) that is not the FirstN shape
  // (AbstractTopNRanker::isFirstN - the planner routes a FirstN node to
  // AppendOnlyFirstNRanker ahead of this class) builds a FastTop1Ranker. A
  // misrouted node fails loud here instead of running the one-row-per-key
  // semantics on a shape they do not implement.
  VELOX_CHECK(
      isTop1(*node_) && !isFirstN(*node_),
      "FastTop1Ranker requires the [1,1] rank range (the Top1 shape, not the FirstN shape), got rank range [{}, {}]",
      rankStart_,
      rankEnd_);
}

void FastTop1Ranker::registerState() {
  // Step 3: the Top1 state is the "rank-top-1" value state of row values
  // (the Flink FastTop1Function dataState shape): each entry holds at
  // most one row value and an update over an existing entry replaces it -
  // the source of truth. The value serializer names the input row type,
  // so a checkpoint of another row type is refused at restore.
  ValueStateDescriptor<CompactRowValuePtr> descriptor(
      "rank-top-1",
      makeCompactRowValueSerializer(node_->inputType()),
      memoryPool());
  valueState_ =
      rankBackend_->getOrCreateValueState<VoidNamespace, CompactRowValuePtr>(
          descriptor);
  // The cache is created after the handle, before the first addInput: a
  // write-through bounded LRU over the value state - one slot per key,
  // the key count bound is lruCapacity_ (max(1, cacheSize / rankEnd) =
  // cacheSize under the [1,1] range).
  cache_ = std::make_unique<Cache>(lruCapacity_);
}

void FastTop1Ranker::processRow(
    const StateKeyHandle& key,
    vector_size_t inputRow) {
  // FastTop1Function#processElement: the stored row of the key is the only
  // row to compare against. The row read goes through the cache - a hit
  // reads the entry, a miss replays the state into a fresh entry - and
  // the pin holds the entry for the length of this row's processing.
  CachePin pin(*this, key);
  Top1Entry& entry = pin.entry();
  const auto inputKey = inputSortKey(inputRow);
  // First row under the key: store it, emit +I.
  if (entry.row == nullptr) {
    const auto value = encodeRow(inputRow);
    valueState_->update(key, ns_, value);
    entry.row = value;
    entry.sortKey = inputKey;
    emit(value, RowKind::INSERT, 1);
    return;
  }
  // A worse or tying input row leaves the stored row in place: no state
  // write, no emission (only compare < 0 replaces - the first arrival of
  // a tie keeps the rank).
  if (compareSortKeys(inputKey, entry.sortKey) >= 0) {
    return;
  }
  // A strictly better input row replaces the stored row: the input row is
  // encoded into a row value, one state call replaces the entry, and the
  // entry update runs next to it (write-through). The replaced value is
  // held by this scope and the -U emission only, and is released with the
  // batch's emissions once they are materialized.
  const auto prev = entry.row;
  const auto value = encodeRow(inputRow);
  valueState_->update(key, ns_, value);
  entry.row = value;
  entry.sortKey = inputKey;
  if (generateUpdateBefore_) {
    emit(prev, RowKind::UPDATE_BEFORE, 1);
  }
  emit(value, RowKind::UPDATE_AFTER, 1);
}

void FastTop1Ranker::close() {
  // Reverse construction order: the cache entries and the state handle
  // (they share the row values with the state entries) die first; then
  // the base facilities and the base class.
  cache_.reset();
  valueState_.reset();
  AbstractTopNRanker::close();
}

FastTop1Ranker::CachePin::CachePin(
    FastTop1Ranker& ranker,
    const StateKeyHandle& key)
    : cache_(*ranker.cache_), keyBytes_(ranker.keyBytesFor(key)) {
  entry_ = cache_.get(keyBytes_);
  if (entry_ != nullptr) {
    // Hit: pinned and moved to the most-recent end by get().
    return;
  }
  // Miss: replay - the entry takes the state row value of the key (a
  // null row when the key has none yet: the first-row branch of the same
  // processing stores one), and the sort key is decoded out of that one
  // row (the single decode of a miss). Eviction never loses a fact: the
  // value state is the source of truth, so an evicted key replays the
  // same row.
  const auto stored = ranker.valueState_->value(key, ranker.ns_);
  Top1Entry replayed;
  if (stored.has_value()) {
    replayed.row = *stored;
    const auto rows = decodeCompactRows(
        {*stored}, ranker.node_->inputType(), ranker.memoryPool());
    replayed.sortKey = extractSortKeys(rows, ranker.sortKeyChannels_)[0];
  }
  auto entry = std::make_unique<Top1Entry>(std::move(replayed));
  Top1Entry* const raw = entry.get();
  // One slot per key; the capacity unit is the key count. The two failure
  // causes of addPinned are unreachable under this protocol (the key is
  // absent because get() just missed, and no other pin is held while this
  // scope runs so pinnedSize + 1 <= lruCapacity >= 1), so the return value
  // is only CHECKed to fail loud. On failure the cache takes no ownership:
  // the local unique_ptr destroys the entry before the CHECK unwinds.
  VELOX_CHECK(
      cache_.addPinned(keyBytes_, raw, 1),
      "FastTop1Ranker cache addPinned failed for a key get() missed");
  (void)entry.release(); // the cache owns the entry now
  entry_ = raw;
}

FastTop1Ranker::CachePin::~CachePin() {
  cache_.release(keyBytes_);
}

} // namespace facebook::velox::stateful
