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

Timestamp RowTimeDeduplicateRanker::getStoredRowtime(RowPtr keptRow) {
  if (!rowtimeScratch_) {
    rowtimeScratch_ = BaseVector::create(TIMESTAMP(), 1, pool());
  }
  const char* const rows[1] = {keptRow};
  rows_->extractColumn(rows, 1, rowtimeIndex_, rowtimeScratch_);
  return rowtimeScratch_->asFlatVector<Timestamp>()->valueAt(0);
}

bool RowTimeDeduplicateRanker::isPreferred(
    Timestamp rowtime,
    Timestamp keptRowtime) const {
  return keepLastRow_ ? rowtime >= keptRowtime : rowtime < keptRowtime;
}

bool RowTimeDeduplicateRanker::shouldReplaceInput(
    vector_size_t keptRow,
    vector_size_t row) {
  const auto& timestamps = decodedInput_[rowtimeIndex_];
  return isPreferred(
      timestamps.valueAt<Timestamp>(row),
      timestamps.valueAt<Timestamp>(keptRow));
}

bool RowTimeDeduplicateRanker::shouldReplaceStored(
    RowPtr keptRow,
    vector_size_t row) {
  return isPreferred(
      decodedInput_[rowtimeIndex_].valueAt<Timestamp>(row),
      getStoredRowtime(keptRow));
}

} // namespace facebook::velox::stateful
