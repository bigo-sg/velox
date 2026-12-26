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
#include "velox/experimental/stateful/rank/AppendOnlyFirstNRanker.h"

namespace facebook::velox::stateful {

AppendOnlyFirstNRanker::AppendOnlyFirstNRanker(
    int32_t operatorId,
    exec::DriverCtx* driverCtx,
    const std::shared_ptr<const core::PlanNode>& node,
    std::vector<StatefulOperatorPtr> targets)
    : AbstractTopNRanker(operatorId, driverCtx, node, std::move(targets)) {
  // The shape contract of the class, pinned at construction with the same
  // identification the planner routes by: only a node the translation
  // marked as the FirstN shape (AbstractTopNRanker::isFirstN) builds an
  // AppendOnlyFirstNRanker. A misrouted node fails loud here instead of
  // numbering the rows by arrival over a window that expected the sort-key
  // semantics of the Top1 or TopN class. The range itself (rankStart >= 1,
  // rankEnd >= rankStart) is pinned by the base constructor; every range
  // is legal here - including [1,1], which the FirstN identification takes
  // ahead of Top1.
  VELOX_CHECK(
      AbstractTopNRanker::isFirstN(*node_),
      "AppendOnlyFirstNRanker requires the FirstN shape (the firstN plan flag), got rank range [{}, {}]",
      rankStart_,
      rankEnd_);
}

void AppendOnlyFirstNRanker::registerState() {
  // Step 3: the arrival count of every key in a ValueState (the Flink
  // counterState shape), registered through the typed getOrCreateValueState
  // entry - exactly one handle, and no cache above it (the Flink
  // AppendOnlyFirstNFunction has none). The value is a nullable shared
  // counter: a miss reads as nullptr (the Flink state.value() == null).
  // The SharedPtrSerializer over the int64 value serializer can serialize
  // the counter, but this version has no checkpoint plane (the walk
  // snapshots nothing through the wrapped EmptyOperator).
  ValueStateDescriptor<std::shared_ptr<int64_t>> descriptor(
      "rank-first-n-counter",
      std::make_shared<SharedPtrSerializer<int64_t>>(
          std::make_shared<ValueSerializer<int64_t>>()),
      memoryPool());
  counterState_ =
      rankBackend_
          ->getOrCreateValueState<VoidNamespace, std::shared_ptr<int64_t>>(
              descriptor);
}

void AppendOnlyFirstNRanker::processRow(
    const StateKeyHandle& key,
    vector_size_t inputRow) {
  // AppendOnlyFirstNFunction#processElement: the counter of the key alone
  // decides - the sort keys are never read. The current count is 0 for a
  // key without a counter (a miss reads as nullopt).
  const auto counter = counterState_->value(key, ns_);
  int64_t currentRank = counter.has_value() ? **counter : 0;
  // A row past the first rankEnd rows of the key is ignored: no state
  // write, no emission, no stored row.
  if (currentRank >= rankEnd_) {
    return;
  }
  // The row is counted: the counter advances through a fresh shared value
  // (the state update; never an in-place write of the stored pointee, and
  // never nullptr - the value is at least 1 here).
  ++currentRank;
  counterState_->update(key, ns_, std::make_shared<int64_t>(currentRank));

  // The transient container row of the emission (the Flink collectInsert
  // emits the input row itself): the base emission path materializes
  // container rows, so the input row is stored into the container for the
  // length of this batch and reclaimed at the batch boundary - the three
  // steps must stay together, a store without the pending erase leaks the
  // container row. The row never enters the state.
  char* row = storeRow(inputRow);
  // The rank argument follows the two collectInsert shapes: with the
  // row-number column or an offset window the emission carries the rank
  // (the base gate then drops the rows below rankStart); without either
  // the input row goes out as is - rank 0 marks the ungated path and the
  // base adds no rank column unless the plan outputs one.
  emit(
      row,
      RowKind::INSERT,
      (outputRankNumber_ || hasOffset_) ? currentRank : 0);
  // Unconditional: an emission the range gate dropped (the offset window
  // below rankStart) was stored all the same.
  pendingErases_.push_back(row);
}

void AppendOnlyFirstNRanker::close() {
  // Reverse construction order: the counter handle dies before the base
  // facilities (the counter holds no container row pointer, so the order
  // is the one the two sibling classes keep); then the base class.
  counterState_.reset();
  AbstractTopNRanker::close();
}

} // namespace facebook::velox::stateful
