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
#include "velox/functions/Macros.h"
#include "velox/functions/flinksql/DateTimeFunctions.h"
#include "velox/functions/flinksql/SessionTimeZone.h"
#include "velox/type/Timestamp.h"
#include "velox/type/TimestampConversion.h"
#include "velox/type/Type.h"
#include "velox/type/tz/TimeZoneMap.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <ctime>

namespace facebook::velox::functions::flinksql {

namespace detail {

inline size_t appendTwoDigits(char* out, int value) {
  out[0] = '0' + (value / 10) % 10;
  out[1] = '0' + value % 10;
  return 2;
}

// Flink's CAST(timestamp AS STRING) rendering (DateTimeUtils.formatTimestamp):
// "yyyy-MM-dd HH:mm:ss[.fff...]" with at least `precision` fractional digits
// and at most nine (trailing zeros dropped beyond the precision).
inline size_t
formatFlinkTimestamp(const Timestamp& timestamp, int precision, char* out) {
  std::tm dateTime{};
  VELOX_USER_CHECK(
      Timestamp::epochToCalendarUtc(timestamp.getSeconds(), dateTime),
      "Timestamp out of range: {}",
      timestamp.toString());
  const int32_t year = dateTime.tm_year + 1900;
  size_t n = 0;
  out[n++] = '0' + (year / 1000) % 10;
  out[n++] = '0' + (year / 100) % 10;
  out[n++] = '0' + (year / 10) % 10;
  out[n++] = '0' + year % 10;
  out[n++] = '-';
  n += appendTwoDigits(out + n, dateTime.tm_mon + 1);
  out[n++] = '-';
  n += appendTwoDigits(out + n, dateTime.tm_mday);
  out[n++] = ' ';
  n += appendTwoDigits(out + n, dateTime.tm_hour);
  out[n++] = ':';
  n += appendTwoDigits(out + n, dateTime.tm_min);
  out[n++] = ':';
  n += appendTwoDigits(out + n, dateTime.tm_sec);

  const uint64_t nanos = timestamp.getNanos();
  int trailingZeros = 0;
  uint64_t value = nanos;
  while (trailingZeros < 9 && value % 10 == 0) {
    value /= 10;
    ++trailingZeros;
  }
  const int digits = std::max(precision, 9 - trailingZeros);
  if (digits > 0) {
    out[n++] = '.';
    char fraction[9];
    uint64_t rest = nanos;
    for (int i = 8; i >= 0; --i) {
      fraction[i] = '0' + rest % 10;
      rest /= 10;
    }
    std::memcpy(out + n, fraction, digits);
    n += digits;
  }
  return n;
}

// Flink reads a wall clock as a local time of the session timezone
// (java.time ZoneRules.atZone): an ambiguous wall clock takes the earlier
// instant, a wall clock inside a DST gap is shifted forward by the gap length.
inline Timestamp wallClockToInstant(
    const Timestamp& wallClock,
    const tz::TimeZone& zone) {
  const auto local = std::chrono::seconds(wallClock.getSeconds());
  const auto corrected = zone.correct_nonexistent_time(local);
  return Timestamp(
      zone.to_sys(corrected, tz::TimeZone::TChoose::kEarliest).count(),
      wallClock.getNanos());
}

} // namespace detail

// Flink's CAST(... AS STRING) over a Flink timestamp type: the wall clock of a
// no-timezone timestamp, the session-timezone wall clock of a TIMESTAMP WITH
// LOCAL TIME ZONE.
template <typename TExec>
struct TimestampToStringFunction {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  FOLLY_ALWAYS_INLINE void initialize(
      const std::vector<TypePtr>& inputTypes,
      const core::QueryConfig& config,
      const arg_type<Timestamp>* /*timestamp*/) {
    if (const auto* type =
            dynamic_cast<const FlinkTimestampType*>(inputTypes[0].get())) {
      precision_ = type->precision();
      zone_ = type->localZoned() ? detail::getSessionTimeZone(config) : nullptr;
    }
  }

  FOLLY_ALWAYS_INLINE bool call(
      out_type<Varchar>& result,
      const arg_type<Timestamp>& timestamp) {
    Timestamp value(timestamp);
    if (zone_ != nullptr) {
      value.toTimezone(*zone_);
    }
    char buffer[32];
    const size_t size = detail::formatFlinkTimestamp(value, precision_, buffer);
    result.resize(size);
    std::memcpy(result.data(), buffer, size);
    return true;
  }

 private:
  int precision_{6};
  const tz::TimeZone* zone_{nullptr};
};

// Flink's CAST(string AS TIMESTAMP(p)): the string is parsed at the target
// precision, i.e. the fraction is floored while parsing (the digit rule of
// the timestamp-to-timestamp casts does not apply), and a string that cannot
// be parsed fails the query.
template <typename TExec>
struct StringToTimestampFunction {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  FOLLY_ALWAYS_INLINE void initialize(
      const std::vector<TypePtr>& /*inputTypes*/,
      const core::QueryConfig& /*config*/,
      const arg_type<Varchar>* /*s*/,
      const arg_type<int64_t>* precision) {
    VELOX_USER_CHECK_NOT_NULL(
        precision, "The timestamp precision must be a constant");
    precision_ = *precision;
    VELOX_USER_CHECK_GE(precision_, 0, "Invalid timestamp precision");
    VELOX_USER_CHECK_LE(precision_, 9, "Invalid timestamp precision");
  }

  FOLLY_ALWAYS_INLINE bool call(
      out_type<Timestamp>& result,
      const arg_type<Varchar>& s,
      int64_t /*precision*/) {
    auto parsed = parse(s);
    VELOX_USER_CHECK(
        parsed.has_value(),
        "Cannot parse '{}' as a timestamp",
        std::string_view(s));
    result = parsed.value();
    return true;
  }

 protected:
  std::optional<Timestamp> parse(const arg_type<Varchar>& s) const {
    return flinkParseTimestamp(std::string_view(s), precision_);
  }

  int64_t precision_{9};
};

// Flink's TRY_CAST(string AS TIMESTAMP(p)): the same parse, NULL instead of
// an error.
template <typename TExec>
struct TryStringToTimestampFunction : StringToTimestampFunction<TExec> {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  FOLLY_ALWAYS_INLINE bool call(
      out_type<Timestamp>& result,
      const arg_type<Varchar>& s,
      int64_t /*precision*/) {
    auto parsed = this->parse(s);
    if (!parsed.has_value()) {
      return false;
    }
    result = parsed.value();
    return true;
  }
};

// Flink's CAST(string AS TIMESTAMP WITH LOCAL TIME ZONE): the parsed wall
// clock is a local time in the session timezone.
template <typename TExec>
struct StringToTimestampLtzFunction {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  FOLLY_ALWAYS_INLINE void initialize(
      const std::vector<TypePtr>& /*inputTypes*/,
      const core::QueryConfig& config,
      const arg_type<Varchar>* /*s*/) {
    zone_ = detail::getSessionTimeZone(config);
  }

  FOLLY_ALWAYS_INLINE bool call(
      out_type<Timestamp>& result,
      const arg_type<Varchar>& s) {
    auto parsed = flinkParseTimestamp(std::string_view(s), 9);
    if (!parsed.has_value()) {
      return false;
    }
    result = zone_ != nullptr
        ? detail::wallClockToInstant(parsed.value(), *zone_)
        : parsed.value();
    return true;
  }

 private:
  const tz::TimeZone* zone_{nullptr};
};

template <typename TExec>
struct TruncateTimestampFunction {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  FOLLY_ALWAYS_INLINE void initialize(
      const std::vector<TypePtr>& /*inputTypes*/,
      const core::QueryConfig& /*config*/,
      const arg_type<Timestamp>* /*timestamp*/,
      const arg_type<int64_t>* precision) {
    VELOX_USER_CHECK_NOT_NULL(
        precision, "The timestamp precision must be a constant");
    precision_ = *precision;
    VELOX_USER_CHECK_GE(precision_, 0, "Invalid timestamp precision");
    VELOX_USER_CHECK_LE(precision_, 9, "Invalid timestamp precision");
  }

  FOLLY_ALWAYS_INLINE bool call(
      out_type<Timestamp>& result,
      const arg_type<Timestamp>& timestamp,
      int64_t /*precision*/) {
    result = Timestamp(
        timestamp.getSeconds(),
        truncateNanos(timestamp.getNanos(), precision_));
    return true;
  }

 private:
  int64_t precision_{9};
};

template <typename TExec>
struct TimestampToLtzFunction {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  FOLLY_ALWAYS_INLINE void initialize(
      const std::vector<TypePtr>& /*inputTypes*/,
      const core::QueryConfig& config,
      const arg_type<Timestamp>* /*timestamp*/) {
    zone_ = detail::getSessionTimeZone(config);
  }

  FOLLY_ALWAYS_INLINE bool call(
      out_type<Timestamp>& result,
      const arg_type<Timestamp>& timestamp) {
    result = zone_ != nullptr ? detail::wallClockToInstant(timestamp, *zone_)
                              : timestamp;
    return true;
  }

 private:
  const tz::TimeZone* zone_{nullptr};
};

template <typename TExec>
struct LtzToTimestampFunction {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  FOLLY_ALWAYS_INLINE void initialize(
      const std::vector<TypePtr>& /*inputTypes*/,
      const core::QueryConfig& config,
      const arg_type<Timestamp>* /*timestamp*/) {
    zone_ = detail::getSessionTimeZone(config);
  }

  FOLLY_ALWAYS_INLINE bool call(
      out_type<Timestamp>& result,
      const arg_type<Timestamp>& timestamp) {
    result = timestamp;
    if (zone_ != nullptr) {
      result.toTimezone(*zone_);
    }
    return true;
  }

 private:
  const tz::TimeZone* zone_{nullptr};
};

// Flink's CAST(date AS TIMESTAMP): the date's midnight as a wall clock.
template <typename TExec>
struct DateToTimestampFunction {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  FOLLY_ALWAYS_INLINE bool call(
      out_type<Timestamp>& result,
      const arg_type<Date>& date) {
    result = Timestamp::fromDate(date);
    return true;
  }
};

// Flink's CAST(date AS TIMESTAMP WITH LOCAL TIME ZONE): the date's midnight is
// a local time of the session timezone.
template <typename TExec>
struct DateToTimestampLtzFunction {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  FOLLY_ALWAYS_INLINE void initialize(
      const std::vector<TypePtr>& /*inputTypes*/,
      const core::QueryConfig& config,
      const arg_type<Date>* /*date*/) {
    zone_ = detail::getSessionTimeZone(config);
  }

  FOLLY_ALWAYS_INLINE bool call(
      out_type<Timestamp>& result,
      const arg_type<Date>& date) {
    const Timestamp midnight = Timestamp::fromDate(date);
    result = zone_ != nullptr ? detail::wallClockToInstant(midnight, *zone_)
                              : midnight;
    return true;
  }

 private:
  const tz::TimeZone* zone_{nullptr};
};

// Flink's CAST(timestamp AS DATE): the wall-clock date of a no-timezone
// timestamp, the session-timezone date of a TIMESTAMP WITH LOCAL TIME ZONE.
template <typename TExec>
struct TimestampToDateFunction {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  FOLLY_ALWAYS_INLINE void initialize(
      const std::vector<TypePtr>& inputTypes,
      const core::QueryConfig& config,
      const arg_type<Timestamp>* /*timestamp*/) {
    if (const auto* type =
            dynamic_cast<const FlinkTimestampType*>(inputTypes[0].get())) {
      zone_ = type->localZoned() ? detail::getSessionTimeZone(config) : nullptr;
    }
  }

  FOLLY_ALWAYS_INLINE bool call(
      out_type<Date>& result,
      const arg_type<Timestamp>& timestamp) {
    result = util::toDate(timestamp, zone_);
    return true;
  }

 private:
  const tz::TimeZone* zone_{nullptr};
};

} // namespace facebook::velox::functions::flinksql
