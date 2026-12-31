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

#include <cstdint>
#include <map>

#include "velox/experimental/stateful/window/TimeWindowUtil.h"
#include "velox/experimental/stateful/window/WindowTimezoneUtil.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::tzdb {
class time_zone;
} // namespace facebook::velox::tzdb

namespace facebook::velox::stateful {

/// Zone-aware slice assigner owned by the window TVF aggregation
/// operator for TUMBLE windows, where a slice is one window: rows are
/// reinterpreted in the shift time zone's wall clock before boundary
/// alignment (Flink semantics), and a null rowtime fails loud (Flink
/// SliceAssigners#assignSliceEnd throws; silently dropping rows would
/// under-count windows). The framework SliceAssigner stays untouched
/// (still used by the legacy group-window operator).
class WindowSliceAssigner {
 public:
  WindowSliceAssigner(
      int64_t size,
      int64_t offset,
      int rowtimeIndex,
      const tzdb::time_zone* shiftTimeZone)
      : size_(size),
        offset_(offset),
        rowtimeIndex_(rowtimeIndex),
        shiftTimeZone_(shiftTimeZone) {}

  std::map<int64_t, RowVectorPtr> assignSliceEnd(const RowVectorPtr& input);

 private:
  int64_t size_;
  int64_t offset_;
  int rowtimeIndex_;
  const tzdb::time_zone* shiftTimeZone_;
};

} // namespace facebook::velox::stateful
