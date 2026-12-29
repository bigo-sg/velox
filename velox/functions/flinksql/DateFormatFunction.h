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

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "folly/CPortability.h"

#include "velox/common/base/Exceptions.h"
#include "velox/core/QueryConfig.h"
#include "velox/functions/Macros.h"
#include "velox/functions/flinksql/SessionTimeZone.h"
#include "velox/functions/lib/DateTimeFormatter.h"
#include "velox/functions/prestosql/types/TimestampWithTimeZoneType.h"
#include "velox/type/Timestamp.h"
#include "velox/type/Type.h"
#include "velox/type/tz/TimeZoneMap.h"

namespace facebook::velox::functions::flinksql::detail {

// Zone policy: which zone the Joda formatter renders in.
struct WallClockZone {
  static const tz::TimeZone* zone(const core::QueryConfig& /*config*/) {
    return nullptr;
  }
};

struct SessionZone {
  static const tz::TimeZone* zone(const core::QueryConfig& config) {
    return getSessionTimeZone(config);
  }
};

// Input policy: the timestamp argument's velox type and its conversion to
// the Timestamp the formatter consumes.
// toTimestamp is templated on the exec-side argument view, which is only
// known once the function's Exec type is bound.
struct TimestampInput {
  using Type = Timestamp;
  template <typename View>
  static Timestamp toTimestamp(const View& value) {
    return value;
  }
};

struct TimestampWithTimezoneInput {
  using Type = TimestampWithTimezone;
  template <typename View>
  static Timestamp toTimestamp(const View& value) {
    // The packed value is (utcMillis << shift) | zoneKey; dereference the
    // view to the underlying int64_t before unpacking.
    return unpackTimestampUtc(*value);
  }
};

template <typename VarcharView>
FOLLY_ALWAYS_INLINE std::string_view toStringView(const VarcharView& value) {
  return std::string_view(value.data(), value.size());
}

} // namespace facebook::velox::functions::flinksql::detail

namespace facebook::velox::functions::flinksql {

// Flink's DATE_FORMAT(timestamp, format). One implementation, two
// orthogonal policies: ZonePolicy picks the rendering zone (wall clock
// for the no-timezone type — the session timezone does NOT apply; session
// timezone for a genuine instant, the FROM_UNIXTIME policy), InputPolicy
// picks the timestamp argument's type and its conversion. The Joda-style
// pattern is rebuilt only when it changes, so a non-constant format
// column with repeated values costs a string compare per row instead of
// a parse.
template <typename T, typename ZonePolicy, typename InputPolicy>
struct DateFormatFlinkFunction {
  VELOX_DEFINE_FUNCTION_TYPES(T);

  using TimestampType = typename InputPolicy::Type;

  FOLLY_ALWAYS_INLINE void initialize(
      const std::vector<TypePtr>& /*inputTypes*/,
      const core::QueryConfig& config,
      const arg_type<TimestampType>* /*timestamp*/,
      const arg_type<Varchar>* formatString) {
    zone_ = ZonePolicy::zone(config);
    if (formatString != nullptr) {
      const auto pattern = detail::toStringView(*formatString);
      // An empty pattern needs no formatter; call() returns "" for it.
      if (!pattern.empty()) {
        updateFormatter(pattern);
      }
    }
  }

  FOLLY_ALWAYS_INLINE bool call(
      out_type<Varchar>& result,
      const arg_type<TimestampType>& timestamp,
      const arg_type<Varchar>& formatString) {
    const auto pattern = detail::toStringView(formatString);
    // Flink accepts the empty pattern (DateTimeFormatter.ofPattern("")) and
    // renders the empty string; no Joda formatter is built for it.
    if (pattern.empty()) {
      result.resize(0);
      return true;
    }
    if (pattern != lastPattern_) {
      updateFormatter(pattern);
    }
    result.reserve(maxResultSize_);
    result.resize(formatter_->format(
        InputPolicy::toTimestamp(timestamp),
        zone_,
        maxResultSize_,
        result.data(),
        true));
    return true;
  }

 private:
  void updateFormatter(std::string_view pattern) {
    auto formatter =
        buildJodaDateTimeFormatter(pattern, /*nanosFraction=*/true);
    VELOX_USER_CHECK(!formatter.hasError(), "Invalid date format pattern");
    formatter_ = std::move(formatter.value());
    maxResultSize_ = formatter_->maxResultSize(zone_);
    lastPattern_ = std::string(pattern);
  }

  const tz::TimeZone* zone_{nullptr};
  std::shared_ptr<DateTimeFormatter> formatter_;
  std::string lastPattern_;
  uint32_t maxResultSize_{0};
};

// The registration entries. Each is a policy binding of the one
// implementation; registration needs a class with a nested udf<Exec>, so
// they are thin structs rather than type aliases.

// DATE_FORMAT over TIMESTAMP (no timezone): renders the wall clock.
template <typename T>
struct DateFormatFlinkEntry : DateFormatFlinkFunction<
                                  T,
                                  detail::WallClockZone,
                                  detail::TimestampInput> {};

// DATE_FORMAT over TIMESTAMP WITH TIME ZONE: renders the real moment in the
// session timezone. The sparksql layer registers date_format only for
// TIMESTAMP, so this overload adds LTZ coverage with Flink semantics. Kept
// even though the gluten chain routes erased-LTZ inputs to date_format_ltz:
// it is the correct entry for genuine TIMESTAMP WITH TIME ZONE inputs
// whenever a caller preserves the type (a future planner keeping
// Timestamp_LTZ, or non-gluten callers).
template <typename T>
struct DateFormatWithTzFlinkFunction : DateFormatFlinkFunction<
                                           T,
                                           detail::SessionZone,
                                           detail::TimestampWithTimezoneInput> {
};

// date_format_ltz: DATE_FORMAT over a TIMESTAMP carrying a genuine instant.
// The gluten planner maps Timestamp_LTZ columns to velox TIMESTAMP (the
// type is erased at the boundary, the value stays the true-UTC instant) and
// routes DATE_FORMAT calls whose Flink operand type is TIMESTAMP_LTZ to
// this entry by name, so the session-zone rendering Flink defines for the
// LTZ type still applies.
template <typename T>
struct DateFormatLtzFlinkFunction
    : DateFormatFlinkFunction<T, detail::SessionZone, detail::TimestampInput> {
};

} // namespace facebook::velox::functions::flinksql
