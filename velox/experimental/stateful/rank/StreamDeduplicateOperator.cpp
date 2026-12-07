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
#include "velox/experimental/stateful/rank/StreamDeduplicateOperator.h"

#include <cstdint>
#include <vector>

#include "velox/experimental/stateful/KeyedStateSpec.h"
#include "velox/experimental/stateful/RowKind.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/experimental/stateful/state/KeyedStateBackendFactory.h"

namespace facebook::velox::stateful {

StreamDeduplicateOperator::StreamDeduplicateOperator(
    std::unique_ptr<DeduplicateRankerBase> ranker,
    std::vector<column_index_t> keyChannels,
    std::vector<TypePtr> keyTypes,
    std::vector<std::unique_ptr<StatefulOperator>> targets)
    : StatefulOperator(std::move(ranker), std::move(targets)),
      ranker_(dynamic_cast<DeduplicateRankerBase*>(op().get())),
      keyChannels_(std::move(keyChannels)),
      keyTypes_(std::move(keyTypes)) {
  VELOX_CHECK_NOT_NULL(ranker_);
}

void StreamDeduplicateOperator::initializeStateBackend(
    StateBackend* stateBackend) {
  // An empty key channel list is the framework's global-state contract:
  // every row maps to the backend's one key row with hash 0 / key group 0.
  KeyedStateSpec spec(keyChannels_, keyTypes_);
  auto backend = createKeyedStateBackend<RowContainerStateKey>(
      *stateBackend, spec, memoryPool());
  keySelector_ = std::make_unique<KeySelector<RowContainerStateKey>>(
      backend->keyIndex(), keyChannels_);
  // Open before any checkpoint restore: StatefulTask restores the
  // checkpoint records before initializeState(), and the backend can only
  // restore entries into states that are already registered.
  ranker_->open(backend.get());
  keyedBackend_ = std::move(backend);
  StatefulOperator::initializeStateBackend(stateBackend);
}

void StreamDeduplicateOperator::initializeState() {
  StatefulOperator::initializeState();
}

void StreamDeduplicateOperator::addInput(StreamElementPtr input) {
  VELOX_CHECK_NULL(input_);
  auto record = std::static_pointer_cast<StreamRecord>(input);
  // Deduplicate supports append-only (INSERT) input only, mirroring Flink's
  // checkInsertOnly. A record whose $row_kind is a flat per-row column (rather
  // than a constant) still counts as insert-only as long as every row is
  // INSERT; only retract/update kinds must be rejected.
  if (!record->appendOnly()) {
    auto* rowKind = record->rowKind().get();
    VELOX_USER_CHECK_NOT_NULL(rowKind);
    for (vector_size_t i = 0; i < rowKind->size(); ++i) {
      VELOX_USER_CHECK(
          rowKind->valueAt(i) == static_cast<int8_t>(RowKind::INSERT),
          "Deduplicate requires append-only (INSERT) input");
    }
  }
  input_ = record->record();
}

void StreamDeduplicateOperator::advance() {
  keySelector_->probe(input_);
  const auto distinctKeys = keySelector_->distinctKeys();
  const auto& groupRows = keySelector_->groupRows();
  VELOX_CHECK_EQ(groupRows.size(), distinctKeys.size());
  // rowToGroup[row] is the distinct-key group d with row in groupRows()[d].
  // Every input row must belong to exactly one group; a -1 would make the
  // ranker index out of bounds, so check instead of trusting the selector.
  std::vector<int32_t> rowToGroup(input_->size(), -1);
  for (size_t d = 0; d < groupRows.size(); ++d) {
    groupRows[d].applyToSelected([&](vector_size_t row) {
      VELOX_CHECK_GE(row, 0);
      VELOX_CHECK_LT(row, input_->size());
      rowToGroup[row] = static_cast<int32_t>(d);
    });
  }
  for (vector_size_t i = 0; i < input_->size(); ++i) {
    VELOX_CHECK_GE(
        rowToGroup[i], 0, "KeySelector left input row {} unassigned", i);
  }
  if (auto output = ranker_->processBatch(distinctKeys, rowToGroup, input_)) {
    pushOutput(std::move(output));
  }
  input_.reset();
  keyedBackend_->commit();
  keyedBackend_->reclaim();
}

void StreamDeduplicateOperator::close() {
  // The ranker's close() clears its state handle, which references the
  // backend's state table, and the key selector points into the backend's
  // key table; release both before the backend itself.
  StatefulOperator::close();
  keySelector_.reset();
  keyedBackend_.reset();
  input_.reset();
}

} // namespace facebook::velox::stateful
