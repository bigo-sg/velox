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

#include "velox/common/base/Exceptions.h"
#include "velox/core/QueryConfig.h"
#include "velox/external/tzdb/exception.h"
#include "velox/type/Timestamp.h"
#include "velox/type/tz/TimeZoneMap.h"

namespace facebook::velox::functions::flinksql::detail {

// The session timezone is intrinsic to the Flink semantics of the temporal
// functions (FROM_UNIXTIME rendering, CURRENT_DATE/CURRENT_TIME, DATE_FORMAT
// over instants), not a presto-adjust-gated property: read
// QueryConfig::sessionTimezone() directly, with a UTC fallback when unset.
inline const tz::TimeZone* getSessionTimeZone(const core::QueryConfig& config) {
  const auto sessionTzName = config.sessionTimezone();
  if (!sessionTzName.empty()) {
    return tz::locateZone(sessionTzName);
  }
  return nullptr;
}

// Resolves a session-zone wall clock into the instant it denotes, the way
// Flink's LocalDateTime.atZone(zone).toInstant() does. Java's rule for the two
// pathological cases: a wall clock inside a DST gap lands AFTER the transition
// (the later offset), and a wall clock that occurs twice at the end of DST
// takes the EARLIER offset. Returns UTC epoch seconds.
inline int64_t wallClockToInstant(Timestamp wall, const tz::TimeZone& zone) {
  const auto wallSeconds = std::chrono::seconds(wall.getSeconds());
  // Ambiguous (occurs twice): the earlier offset is Flink's choice.
  try {
    return zone.to_sys(wallSeconds, tz::TimeZone::TChoose::kEarliest).count();
  } catch (const tzdb::nonexistent_local_time&) {
    // A gap: land after the transition. kLatest usually returns it directly;
    // step forward second by second for tzdb builds that still throw.
    try {
      return zone.to_sys(wallSeconds, tz::TimeZone::TChoose::kLatest).count();
    } catch (const tzdb::nonexistent_local_time&) {
    }
    auto probe = wallSeconds;
    for (; probe < wallSeconds + std::chrono::hours(2);
         probe += std::chrono::seconds(1)) {
      try {
        return zone.to_sys(probe, tz::TimeZone::TChoose::kLatest).count();
      } catch (const tzdb::nonexistent_local_time&) {
      }
    }
    VELOX_USER_FAIL("Unresolvable DST gap for wall clock {}", wall.toString());
  }
}

// A Flink TIMESTAMP(n) precision runs from 0 to 9. The planner only ever
// passes those, but the entries taking a precision are callable directly, and
// the formatting/scaling below assumes the range.
inline void checkFlinkPrecision(int32_t precision) {
  VELOX_USER_CHECK(
      precision >= 0 && precision <= 9,
      "TIMESTAMP_LTZ precision must be between 0 and 9 (both inclusive), got {}",
      precision);
}

// Maps a Flink TIMESTAMP(n) precision (0..9 fractional digits) onto velox's
// TimestampPrecision buckets; used by the LTZ string routes the planner passes
// the precision to.
inline TimestampPrecision flinkPrecisionToTimestampPrecision(int32_t digits) {
  switch (digits) {
    case 0: // rendered at millis, then cut down to the Flink precision
    case 1:
    case 2:
    case 3:
      return TimestampPrecision::kMilliseconds;
    case 4:
    case 5:
    case 6:
      return TimestampPrecision::kMicroseconds;
    default:
      return TimestampPrecision::kNanoseconds;
  }
}

} // namespace facebook::velox::functions::flinksql::detail
