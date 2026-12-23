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
// Flink's LocalDateTime.atZone(zone).toInstant() does: a wall clock inside a
// DST gap lands after the transition (the later offset) instead of failing.
// Returns UTC epoch seconds.
inline int64_t wallClockToInstant(Timestamp wall, const tz::TimeZone& zone) {
  const auto wallSeconds = std::chrono::seconds(wall.getSeconds());
  std::chrono::seconds utc;
  try {
    utc = zone.to_sys(wallSeconds, tz::TimeZone::TChoose::kLatest);
  } catch (const tzdb::nonexistent_local_time&) {
    // Some tzdb builds still throw for a gap under kLatest: step forward
    // second by second until the wall clock exists (at most the gap length).
    auto probe = wallSeconds;
    for (; probe < wallSeconds + std::chrono::hours(2);
         probe += std::chrono::seconds(1)) {
      try {
        utc = zone.to_sys(probe, tz::TimeZone::TChoose::kLatest);
        break;
      } catch (const tzdb::nonexistent_local_time&) {
      }
    }
    if (probe >= wallSeconds + std::chrono::hours(2)) {
      VELOX_USER_FAIL(
          "Unresolvable DST gap for wall clock {}", wall.toString());
    }
  }
  return utc.count();
}

} // namespace facebook::velox::functions::flinksql::detail
