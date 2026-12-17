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

bool RowTimeDeduplicateRanker::replacesRowtime(
    Timestamp rowtime,
    Timestamp retainedRowtime) const {
  return keepLastRow_ ? rowtime >= retainedRowtime : rowtime < retainedRowtime;
}

bool RowTimeDeduplicateRanker::replaces(
    vector_size_t retained,
    vector_size_t row) {
  const auto& timestamps = decodedInput_[rowtimeIndex_];
  return replacesRowtime(
      timestamps.valueAt<Timestamp>(row),
      timestamps.valueAt<Timestamp>(retained));
}

bool RowTimeDeduplicateRanker::replacesStored(
    char* storedRow,
    vector_size_t row) {
  return replacesRowtime(
      decodedInput_[rowtimeIndex_].valueAt<Timestamp>(row),
      getStoredRowtime(storedRow));
}

} // namespace facebook::velox::stateful
