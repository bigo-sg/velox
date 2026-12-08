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
  // Step 3: the single stored row of each key in a ValueState of container
  // row pointers (the Flink FastTop1Function dataState shape) - the source
  // of truth, registered through the typed getOrCreateValueState entry.
  // The element serializer is the fail-loud RowPtrSerializer (there is no
  // checkpoint plane in this version).
  ValueStateDescriptor<char*> descriptor(
      "rank-top-1", std::make_shared<RowPtrSerializer>(), memoryPool());
  valueState_ =
      rankBackend_->getOrCreateValueState<VoidNamespace, char*>(descriptor);
  // The cache is created after the handle, before the first addInput: a
  // write-through bounded LRU over the value state - one slot per key, the
  // key count bound is lruCapacity_ (max(1, cacheSize / rankEnd) =
  // cacheSize under the [1,1] range).
  cache_ = std::make_unique<Cache>(lruCapacity_);
}

void FastTop1Ranker::processRow(
    const StateKeyHandle& key,
    vector_size_t inputRow) {
  // FastTop1Function#processElement: the stored row of the key is the only
  // row to compare against. The row read goes through the cache - a hit
  // reads the entry, a miss replays the value state into a fresh entry -
  // and the pin holds the entry for the length of this row's processing.
  CachePin pin(*this, key);
  const char* prev = pin.entry().row;
  // First row under the key: store it, emit +I.
  if (prev == nullptr) {
    char* row = storeRow(inputRow);
    valueState_->update(key, ns_, row);
    pin.entry().row = row;
    emit(row, RowKind::INSERT, 1);
    return;
  }
  // A worse or tying input row leaves the stored row in place: no state
  // write, no emission (only compare < 0 replaces - the first arrival of
  // a tie keeps the rank).
  if (compareSortKeys(inputRow, prev) >= 0) {
    return;
  }
  // A strictly better input row replaces the stored row: the state write
  // and the entry update run next to each other (write-through), then the
  // retired row is queued for the batch-boundary reclaim here, in the same
  // processing that emits it as -U; the emission materializes before the
  // erase.
  char* row = storeRow(inputRow);
  valueState_->update(key, ns_, row);
  pin.entry().row = row;
  pendingErases_.push_back(const_cast<char*>(prev));
  if (generateUpdateBefore_) {
    emit(prev, RowKind::UPDATE_BEFORE, 1);
  }
  emit(row, RowKind::UPDATE_AFTER, 1);
}

void FastTop1Ranker::close() {
  // Reverse construction order: the cache entries and the state handle
  // hold raw row pointers, so they die before the container; then the
  // base facilities and the base class.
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
  // Miss: replay - the entry takes the state row of the key, which is
  // nullptr when the key has none yet (the first-row branch of the same
  // processing stores a row into it). Eviction never loses a fact: the
  // value state is the source of truth, so an evicted key replays the same
  // row.
  auto entry = std::make_unique<Top1Entry>(
      // A key without a stored row reads as nullopt: a nullptr row.
      Top1Entry{ranker.valueState_->value(key, ranker.ns_).value_or(nullptr)});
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
