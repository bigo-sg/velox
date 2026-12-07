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
#include "velox/experimental/stateful/rank/RowTimeDeduplicateRanker.h"

#include "velox/vector/BaseVector.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::stateful {

Timestamp RowTimeDeduplicateRanker::getStoredRowtime(const char* row) {
  auto timestamps = BaseVector::create(TIMESTAMP(), 1, pool());
  const char* const rows[1] = {row};
  rows_->extractColumn(rows, 1, rowtimeIndex_, timestamps);
  return timestamps->asFlatVector<Timestamp>()->valueAt(0);
}

bool RowTimeDeduplicateRanker::isDuplicate(
    const KeySlot& slot,
    vector_size_t row) {
  const auto& timestamps = decodedInput_[rowtimeIndex_];
  const auto curTs = timestamps.valueAt<Timestamp>(row);
  Timestamp preTs;
  if (slot.bestRow >= 0) {
    // The key already keeps a row of this batch.
    preTs = timestamps.valueAt<Timestamp>(slot.bestRow);
  } else if (slot.stateRow != nullptr) {
    // The key keeps a row of an earlier batch.
    preTs = getStoredRowtime(slot.stateRow);
  } else {
    return false; // The first row of a key is always kept.
  }
  // Keep-last keeps a row that is not older; keep-first one that is older.
  return keepLastRow_ ? curTs < preTs : curTs >= preTs;
}

} // namespace facebook::velox::stateful
