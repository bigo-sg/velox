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
  bool replaces(vector_size_t retained, vector_size_t row) override;

  bool replacesStored(char* storedRow, vector_size_t row) override;

 private:
  /// Whether a row with rowtime 'rowtime' replaces one with rowtime
  /// 'retainedRowtime'. Keep-last keeps a row that is not older, keep-first
  /// one that is older.
  bool replacesRowtime(Timestamp rowtime, Timestamp retainedRowtime) const;

  /// Reads the rowtime of a row kept in the row container.
  Timestamp getStoredRowtime(const char* row);
};

} // namespace facebook::velox::stateful
