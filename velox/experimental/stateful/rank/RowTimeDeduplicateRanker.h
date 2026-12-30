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

#include "velox/experimental/stateful/rank/DeduplicateRankerBase.h"

namespace facebook::velox::stateful {

/// Rowtime deduplicate state machine: keeps the row with the smallest or
/// largest rowtime per key and emits INSERT / UPDATE_BEFORE / UPDATE_AFTER.
class RowTimeDeduplicateRanker : public DeduplicateRankerBase {
 public:
  using DeduplicateRankerBase::DeduplicateRankerBase;

 protected:
  bool shouldReplaceInput(vector_size_t keptRow, vector_size_t row) override;

  bool shouldReplaceStored(RowPtr keptRow, vector_size_t row) override;

 private:
  /// Whether the row with rowtime 'rowtime' is preferred over the row with
  /// rowtime 'keptRowtime': keep-last prefers the row that is not older,
  /// keep-first the one that is older.
  bool isPreferred(Timestamp rowtime, Timestamp keptRowtime) const;

  /// Reads the rowtime of a row kept in the row container.
  Timestamp getStoredRowtime(RowPtr keptRow);

  /// The one-row vector every getStoredRowtime() reads through, created on
  /// first use and reused afterwards.
  VectorPtr rowtimeScratch_;
};

} // namespace facebook::velox::stateful
