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

#include <cctype>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <string_view>
#include <tuple>
#include <vector>

#include "velox/common/base/Exceptions.h"
#include "velox/core/QueryConfig.h"
#include "velox/external/tzdb/tzdb_list.h"
#include "velox/functions/Macros.h"
#include "velox/functions/flinksql/SessionTimeZone.h"
#include "velox/functions/lib/DateTimeFormatter.h"
#include "velox/functions/lib/DateTimeFormatterBuilder.h"
#include "velox/functions/lib/TimeUtils.h"
#include "velox/type/DecimalUtil.h"
#include "velox/type/Timestamp.h"
#include "velox/type/TimestampConversion.h"
#include "velox/type/Type.h"
#include "velox/type/tz/TimeZoneMap.h"

namespace facebook::velox::functions::flinksql {

namespace detail {

// Flink renders an empty SimpleDateFormat pattern to an empty string; the
// Joda builder rejects an empty pattern, so build a token-less formatter
// instead.
inline std::shared_ptr<DateTimeFormatter> emptyJodaFormatter() {
  DateTimeFormatterBuilder builder(0);
  builder.setType(DateTimeFormatterType::JODA);
  return builder.build();
}

// Builds a Joda formatter, returning nullptr on an invalid pattern so the
// caller can defer the failure to call(): Flink never touches the formatter
// for all-null rows, so an invalid constant format must only fail the query
// when at least one row is actually evaluated.
inline std::shared_ptr<DateTimeFormatter> tryGetJodaFormatter(
    const std::string_view format) {
  if (format.empty()) {
    return emptyJodaFormatter();
  }
  auto formatter = buildJodaDateTimeFormatter(format);
  if (formatter.hasError()) {
    return nullptr;
  }
  return formatter.value();
}

// Flink lenient behavior for DST gap times: Java SimpleDateFormat
// interprets a non-existent local time (spring-forward gap) using the
// pre-transition UTC offset. Velox's toGMT() throws instead; this helper
// recovers by computing the epoch with the pre-gap offset, which is found
// by converting a guaranteed-to-exist time (one second before the gap).
inline void resolveDstGap(Timestamp& timestamp, const tz::TimeZone& tz) {
  const auto wall = std::chrono::seconds(timestamp.getSeconds());
  // One second before the gap is guaranteed to exist as a local time.
  const auto utcBefore = tz.to_sys(
      wall - std::chrono::seconds(1), tz::TimeZone::TChoose::kEarliest);
  // Pre-transition offset (positive for east of UTC).
  const auto offset = (wall - std::chrono::seconds(1)) - utcBefore;
  // Apply the pre-transition offset to the gap time (Java lenient).
  timestamp = Timestamp((wall - offset).count(), timestamp.getNanos());
}

// Flink's SimpleDateFormat is lenient in two ways that velox's Joda
// formatter is not:
// 1. Calendar-invalid dates (e.g. '2025-02-30') roll to the next valid
//    date ('2025-03-02') via field overflow (Java Calendar lenient mode).
// 2. Trailing text after a valid prefix is ignored (e.g.
//    '2026-09-11 10:00:00 xyz' parses as '2026-09-11 10:00:00').
//
// Lenient calendar algorithm (mathematically equivalent to Java
// GregorianCalendar.computeTime()):
//   totalMonths = year * 12 + (month - 1)
//   normYear    = totalMonths / 12
//   normMonth   = totalMonths % 12 + 1
//   epochDays   = daysSinceEpoch(normYear, normMonth, 1) + (day - 1)
//   epochSecs   = epochDays * 86400 + hour * 3600 + minute * 60 + second
// Day/month/hour/minute/second overflow carries into the next field
// naturally (month 13 -> next year Jan, day 30 in Feb -> Mar 2, etc.).

// Raw field values extracted from the input string, without any range
// validation. Defaults match Flink's Calendar defaults (Jan 1, 00:00:00).
struct LenientDate {
  int32_t year = 1970;
  int32_t month = 1;
  int32_t day = 1;
  int32_t hour = 0;
  int32_t minute = 0;
  int32_t second = 0;
  int32_t dayOfYear = -1; // -1 = not present
  bool hasYear = false;
  bool isAm = true; // AM/PM
  bool hasAmPm = false;
  bool isHourOfHalfDay = false; // hh or KK (1-12)
};

// Extracts a numeric field of at least minDigits digits from input.
// Returns the value and advances cur, or returns -1.
inline int64_t
extractNumeric(const char*& cur, const char* end, size_t minDigits) {
  const char* start = cur;
  int64_t value = 0;
  while (cur < end && std::isdigit(static_cast<unsigned char>(*cur)) &&
         static_cast<size_t>(cur - start) < minDigits + 10) {
    value = value * 10 + (*cur - '0');
    ++cur;
  }
  if (static_cast<size_t>(cur - start) < minDigits) {
    return -1;
  }
  return value;
}

// Extracts text month (Jan/Feb/... or full names) and returns 1-12, or -1.
inline int32_t extractMonthText(const char*& cur, const char* end) {
  static const std::pair<std::string_view, int32_t> months[] = {
      {"Jan", 1},
      {"Feb", 2},
      {"Mar", 3},
      {"Apr", 4},
      {"May", 5},
      {"Jun", 6},
      {"Jul", 7},
      {"Aug", 8},
      {"Sep", 9},
      {"Oct", 10},
      {"Nov", 11},
      {"Dec", 12},
  };
  static const std::pair<std::string_view, int32_t> fullMonths[] = {
      {"January", 1},
      {"February", 2},
      {"March", 3},
      {"April", 4},
      {"May", 5},
      {"June", 6},
      {"July", 7},
      {"August", 8},
      {"September", 9},
      {"October", 10},
      {"November", 11},
      {"December", 12},
  };
  if (end - cur >= 9) {
    for (const auto& [name, val] : fullMonths) {
      if (end - cur >= static_cast<int64_t>(name.size()) &&
          std::strncmp(cur, name.data(), name.size()) == 0) {
        cur += name.size();
        return val;
      }
    }
  }
  if (end - cur >= 3) {
    for (const auto& [name, val] : months) {
      if (end - cur >= 3 && std::strncmp(cur, name.data(), 3) == 0) {
        cur += 3;
        return val;
      }
    }
  }
  return -1;
}

// Extracts AM/PM and advances cur, or returns -1.
inline int32_t extractAmPm(const char*& cur, const char* end) {
  if (end - cur >= 2) {
    if (std::strncmp(cur, "AM", 2) == 0 || std::strncmp(cur, "am", 2) == 0) {
      cur += 2;
      return 1; // AM
    }
    if (std::strncmp(cur, "PM", 2) == 0 || std::strncmp(cur, "pm", 2) == 0) {
      cur += 2;
      return 0; // PM
    }
  }
  return -1;
}

// Skips a day-of-week text token (Mon/Monday, etc.) without using its value.
// Java Calendar ignores day-of-week when a full date is present.
inline bool skipDayOfWeekText(const char*& cur, const char* end) {
  static const std::string_view days[] = {
      "Monday",
      "Tuesday",
      "Wednesday",
      "Thursday",
      "Friday",
      "Saturday",
      "Sunday",
      "Mon",
      "Tue",
      "Wed",
      "Thu",
      "Fri",
      "Sat",
      "Sun",
  };
  for (const auto& name : days) {
    if (end - cur >= static_cast<int64_t>(name.size()) &&
        std::strncmp(cur, name.data(), name.size()) == 0) {
      cur += name.size();
      return true;
    }
  }
  return false;
}

// Walks formatter tokens and extracts raw field values from input.
// Returns true if all tokens matched (literals matched, fields extracted).
// Does NOT validate field ranges — lenient carry rules handle overflow.
inline bool extractFields(
    const DateTimeFormatter& formatter,
    const std::string_view input,
    LenientDate& date) {
  const char* cur = input.data();
  const char* end = input.data() + input.size();
  const auto& tokens = formatter.tokens();

  for (const auto& token : tokens) {
    if (token.type == DateTimeToken::Type::kLiteral) {
      // Match literal text (must match exactly)
      const auto& lit = token.literal;
      if (end - cur < static_cast<int64_t>(lit.size()) ||
          std::strncmp(cur, lit.data(), lit.size()) != 0) {
        return false;
      }
      cur += lit.size();
      continue;
    }

    const auto& spec = token.pattern.specifier;
    const size_t minDigits = token.pattern.minRepresentDigits;

    switch (spec) {
      case DateTimeFormatSpecifier::YEAR:
      case DateTimeFormatSpecifier::YEAR_OF_ERA: {
        int64_t v = extractNumeric(cur, end, minDigits);
        if (v < 0)
          return false;
        date.year = static_cast<int32_t>(v);
        date.hasYear = true;
        break;
      }
      case DateTimeFormatSpecifier::CENTURY_OF_ERA: {
        int64_t v = extractNumeric(cur, end, minDigits);
        if (v < 0)
          return false;
        date.year = static_cast<int32_t>(v) * 100;
        date.hasYear = true;
        break;
      }
      case DateTimeFormatSpecifier::MONTH_OF_YEAR: {
        int64_t v = extractNumeric(cur, end, minDigits);
        if (v < 0)
          return false;
        date.month = static_cast<int32_t>(v);
        break;
      }
      case DateTimeFormatSpecifier::MONTH_OF_YEAR_TEXT: {
        int32_t v = extractMonthText(cur, end);
        if (v < 0)
          return false;
        date.month = v;
        break;
      }
      case DateTimeFormatSpecifier::DAY_OF_MONTH: {
        int64_t v = extractNumeric(cur, end, minDigits);
        if (v < 0)
          return false;
        date.day = static_cast<int32_t>(v);
        break;
      }
      case DateTimeFormatSpecifier::DAY_OF_YEAR: {
        int64_t v = extractNumeric(cur, end, minDigits);
        if (v < 0)
          return false;
        date.dayOfYear = static_cast<int32_t>(v);
        break;
      }
      case DateTimeFormatSpecifier::HOUR_OF_DAY: {
        int64_t v = extractNumeric(cur, end, minDigits);
        if (v < 0)
          return false;
        date.hour = static_cast<int32_t>(v);
        break;
      }
      case DateTimeFormatSpecifier::HOUR_OF_HALFDAY:
      case DateTimeFormatSpecifier::CLOCK_HOUR_OF_HALFDAY: {
        int64_t v = extractNumeric(cur, end, minDigits);
        if (v < 0)
          return false;
        date.hour = static_cast<int32_t>(v);
        date.isHourOfHalfDay = true;
        break;
      }
      case DateTimeFormatSpecifier::MINUTE_OF_HOUR: {
        int64_t v = extractNumeric(cur, end, minDigits);
        if (v < 0)
          return false;
        date.minute = static_cast<int32_t>(v);
        break;
      }
      case DateTimeFormatSpecifier::SECOND_OF_MINUTE: {
        int64_t v = extractNumeric(cur, end, minDigits);
        if (v < 0)
          return false;
        date.second = static_cast<int32_t>(v);
        break;
      }
      case DateTimeFormatSpecifier::FRACTION_OF_SECOND: {
        int64_t v = extractNumeric(cur, end, minDigits);
        if (v < 0)
          return false;
        // Fraction is truncated toward zero in unix_timestamp; ignore value.
        break;
      }
      case DateTimeFormatSpecifier::HALFDAY_OF_DAY: {
        int32_t v = extractAmPm(cur, end);
        if (v < 0)
          return false;
        date.hasAmPm = true;
        date.isAm = (v == 1);
        break;
      }
      case DateTimeFormatSpecifier::DAY_OF_WEEK_TEXT: {
        // Java ignores day-of-week when a full date is present.
        if (!skipDayOfWeekText(cur, end))
          return false;
        break;
      }
      case DateTimeFormatSpecifier::DAY_OF_WEEK_0_BASED:
      case DateTimeFormatSpecifier::DAY_OF_WEEK_1_BASED: {
        int64_t v = extractNumeric(cur, end, minDigits);
        if (v < 0)
          return false;
        // Day-of-week is ignored when a full date is present.
        break;
      }
      default:
        // TIMEZONE, WEEK_YEAR, etc. — not supported in lenient parsing.
        return false;
    }
  }
  // All tokens consumed successfully.
  return cur == end || std::isspace(static_cast<unsigned char>(*cur));
}

// Computes the wall-clock epoch seconds from raw field values using
// Java Calendar's lenient carry rules. All fields participate in
// arithmetic and overflow carries into the next larger field.
inline int64_t lenientEpochSeconds(const LenientDate& date) {
  // Apply AM/PM to hour if present.
  int32_t hour = date.hour;
  if (date.hasAmPm && date.isHourOfHalfDay) {
    if (!date.isAm && hour < 12) {
      hour += 12;
    } else if (date.isAm && hour == 12) {
      hour = 0;
    }
  }

  // Handle day-of-year format (no month/day split).
  if (date.dayOfYear >= 1) {
    // Jan 1 of the year + (dayOfYear - 1) days.
    // Month is not used in this mode.
    const int64_t jan1Days =
        util::daysSinceEpochFromDate(date.year, 1, 1).value();
    return jan1Days * 86400 + (date.dayOfYear - 1) * 86400 + hour * 3600 +
        date.minute * 60 + date.second;
  }

  // Month carry: month 13 -> next year Jan; month 0 -> prev year Dec.
  const int64_t totalMonths =
      static_cast<int64_t>(date.year) * 12 + (date.month - 1);
  const int32_t normYear = static_cast<int32_t>(totalMonths / 12);
  const int32_t normMonth = static_cast<int32_t>(totalMonths % 12) + 1;

  // Day carry: day 30 in Feb -> Mar 2 (daysSinceEpoch of 1st + day-1).
  const int64_t firstOfMonth =
      util::daysSinceEpochFromDate(normYear, normMonth, 1).value();
  const int64_t epochDays = firstOfMonth + (date.day - 1);

  // Time carry: hour 25 -> next day 1:00, etc.
  return epochDays * 86400 + hour * 3600 + date.minute * 60 + date.second;
}

// Parses input with Flink lenient semantics. First tries the full
// strict Joda parse; on failure, retries with progressively shorter
// whitespace-delimited prefixes for trailing text tolerance; if that
// still fails, falls back to raw field extraction with calendar
// leniency. Returns Long.MIN_VALUE sentinel if nothing works.
inline folly::Expected<DateTimeResult, Status> parseLenient(
    const std::shared_ptr<DateTimeFormatter>& formatter,
    const std::string_view input) {
  // 1. Try strict Joda parse (handles well-formed input).
  auto result = formatter->parse(input);
  if (!result.hasError()) {
    return result;
  }

  // 2. Trailing-text tolerance: try longest whitespace-delimited prefix.
  for (size_t end = input.size(); end > 0; --end) {
    if (end < input.size() &&
        std::isspace(static_cast<unsigned char>(input[end]))) {
      auto prefixResult = formatter->parse(input.substr(0, end));
      if (!prefixResult.hasError()) {
        return prefixResult;
      }
    }
  }

  // 3. Calendar leniency: extract raw fields and apply carry rules.
  LenientDate date;
  if (extractFields(*formatter, input, date)) {
    const int64_t seconds = lenientEpochSeconds(date);
    return DateTimeResult{Timestamp(seconds, 0), nullptr};
  }

  // 4. SimpleDateFormat.parse(String) ignores the text left after the
  // pattern: try the longest prefix that parses.
  for (size_t end = input.size() - 1; !input.empty() && end > 0; --end) {
    auto prefixResult = formatter->parse(input.substr(0, end));
    if (!prefixResult.hasError()) {
      return prefixResult;
    }
  }

  // Nothing worked — return the original error.
  return result;
}

// Flink fails the job on an invalid SimpleDateFormat pattern
// (IllegalArgumentException from the formatter constructor).
inline std::shared_ptr<DateTimeFormatter> getJodaFormatterOrThrow(
    const std::string_view format) {
  if (format.empty()) {
    return emptyJodaFormatter();
  }
  auto formatter = buildJodaDateTimeFormatter(format);
  if (formatter.hasError()) {
    VELOX_USER_FAIL(
        "Invalid datetime format pattern '{}': {}",
        format,
        formatter.error().message());
  }
  return formatter.value();
}

// Whether the pattern parses an explicit year field.
inline bool hasYearSpecifier(const DateTimeFormatter& formatter) {
  for (const auto& token : formatter.tokens()) {
    if (token.type != DateTimeToken::Type::kPattern) {
      continue;
    }
    switch (token.pattern.specifier) {
      case DateTimeFormatSpecifier::YEAR:
      case DateTimeFormatSpecifier::YEAR_OF_ERA:
      case DateTimeFormatSpecifier::CENTURY_OF_ERA:
      case DateTimeFormatSpecifier::WEEK_YEAR:
        return true;
      default:
        break;
    }
  }
  return false;
}

// Whether the pattern parses month/day fields of the MM/dd family — the
// tokens that make velox's Joda emulation default a missing year to 2000
// instead of 1970 (DateTimeFormatter.cpp "fallsback to 2000").
inline bool hasMonthOrDaySpecifier(const DateTimeFormatter& formatter) {
  for (const auto& token : formatter.tokens()) {
    if (token.type != DateTimeToken::Type::kPattern) {
      continue;
    }
    switch (token.pattern.specifier) {
      case DateTimeFormatSpecifier::MONTH_OF_YEAR:
      case DateTimeFormatSpecifier::MONTH_OF_YEAR_TEXT:
      case DateTimeFormatSpecifier::DAY_OF_MONTH:
        return true;
      default:
        break;
    }
  }
  return false;
}

// Flink/Java defaults a missing year to 1970 while velox's Joda emulation
// uses 2000 once month or day fields are present.
inline bool defaultsMissingYearTo2000(const DateTimeFormatter& formatter) {
  return !hasYearSpecifier(formatter) && hasMonthOrDaySpecifier(formatter);
}

// Replaces the wall-clock year with 1970 (the Java default for missing
// years). Feb 29 rolls to Mar 1 through the epoch recomposition, matching
// Java's lenient calendar.
inline void applyEpochDefaultYear(Timestamp& timestamp) {
  std::tm dateTime{};
  if (Timestamp::epochToCalendarUtc(timestamp.getSeconds(), dateTime)) {
    dateTime.tm_year = 70;
    timestamp = Timestamp(
        Timestamp::calendarUtcToEpoch(dateTime), timestamp.getNanos());
  }
}

} // namespace detail

// FROM_UNIXTIME(unixtime): render epoch seconds with the default pattern
// 'yyyy-MM-dd HH:mm:ss' in the session timezone.
template <typename T>
struct FromUnixtimeFunction {
  VELOX_DEFINE_FUNCTION_TYPES(T);

  FOLLY_ALWAYS_INLINE void initialize(
      const std::vector<TypePtr>& /*inputTypes*/,
      const core::QueryConfig& config,
      const arg_type<int64_t>* /*unixtime*/) {
    sessionTimeZone_ = detail::getSessionTimeZone(config);
    formatter_ = detail::getJodaFormatterOrThrow(kDefaultFormat_);
    maxResultSize_ = formatter_->maxResultSize(sessionTimeZone_);
    standardOffsetSeconds_ = standardOffsetSeconds(sessionTimeZone_);
  }

  FOLLY_ALWAYS_INLINE bool call(
      out_type<Varchar>& result,
      const arg_type<int64_t>& second) {
    formatSeconds(result, second);
    return true;
  }

 protected:
  void formatSeconds(out_type<Varchar>& result, const int64_t second) {
    // Flink computes `unixtime * 1000` in a long before formatting: an input
    // beyond the millisecond range wraps around instead of failing.
    const int64_t millis =
        static_cast<int64_t>(static_cast<uint64_t>(second) * 1000ULL);
    if (usesDefaultPattern_ &&
        (millis < kGregorianCutoverMillis_ + kOffsetMarginMillis_ ||
         millis > kLibraryRangeEndMillis_ + kOffsetMarginMillis_)) {
      formatJulianOrFarMillis(result, millis);
      return;
    }
    // fromMillis floors, as the wrapped java.util.Date does.
    const Timestamp timestamp = Timestamp::fromMillis(millis);
    result.reserve(maxResultSize_);
    const int32_t resultSize = formatter_->format(
        timestamp, sessionTimeZone_, maxResultSize_, result.data(), true);
    result.resize(resultSize);
  }

  constexpr static std::string_view kDefaultFormat_{"yyyy-MM-dd HH:mm:ss"};
  const tz::TimeZone* sessionTimeZone_{nullptr};
  std::shared_ptr<DateTimeFormatter> formatter_;
  uint32_t maxResultSize_{0};
  bool usesDefaultPattern_{true};
  int64_t standardOffsetSeconds_{0};

 private:
  // Flink formats with Java's calendar, which renders instants before the
  // Gregorian cutover (1582-10-15) in the Julian calendar and keeps
  // formatting years beyond the date library's range with the zone's
  // standard offset. Only the default pattern is rendered here.
  void formatJulianOrFarMillis(out_type<Varchar>& result, int64_t millis) {
    const __int128 wallMillis =
        static_cast<__int128>(millis) + standardOffsetSeconds_ * 1'000;
    const auto days = static_cast<int64_t>(
        wallMillis / kMillisPerDay_ - (wallMillis % kMillisPerDay_ < 0));
    const auto millisOfDay = static_cast<int64_t>(
        wallMillis - static_cast<__int128>(days) * kMillisPerDay_);
    int64_t year;
    int64_t month;
    int64_t day;
    if (wallMillis < kGregorianCutoverMillis_) {
      std::tie(year, month, day) = julianFromDays(days);
    } else {
      const date::year_month_day calendar(date::sys_days{date::days{days}});
      year = static_cast<int64_t>(calendar.year());
      month = static_cast<unsigned>(calendar.month());
      day = static_cast<unsigned>(calendar.day());
    }
    const auto time = date::make_time(std::chrono::milliseconds(millisOfDay));
    result.append(fmt::format(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
        year <= 0 ? 1 - year : year,
        month,
        day,
        time.hours().count(),
        time.minutes().count(),
        time.seconds().count()));
  }

  // Meeus' Julian calendar algorithm; the floored divisions keep it valid for
  // the negative years.
  static std::tuple<int64_t, int64_t, int64_t> julianFromDays(int64_t days) {
    const auto floorDiv = [](int64_t a, int64_t b) {
      return a / b - (a % b != 0 && (a < 0) != (b < 0));
    };
    const int64_t c = days + 2'440'588 + 32'082;
    const int64_t d = floorDiv(4 * c + 3, 1'461);
    const int64_t e = c - floorDiv(1'461 * d, 4);
    const int64_t m = floorDiv(5 * e + 2, 153);
    return {
        d - 4'800 + m / 10, m + 3 - 12 * (m / 10), e - (153 * m + 2) / 5 + 1};
  }

  // Daylight saving never lasts 8 months, so one of the probes below falls
  // into standard time.
  static int64_t standardOffsetSeconds(const tz::TimeZone* zone) {
    if (zone == nullptr) {
      return 0;
    }
    if (zone->tz() == nullptr) {
      return zone->to_local(std::chrono::seconds{0}).count();
    }
    const auto now = std::chrono::system_clock::now();
    for (auto daysAgo : {0, 120, 240}) {
      const auto info = zone->tz()->get_info(now - date::days{daysAgo});
      if (info.save == std::chrono::minutes{0}) {
        return info.offset.count();
      }
    }
    return zone->tz()->get_info(now).offset.count();
  }

  static constexpr __int128 kMillisPerDay_{86'400'000};
  static constexpr int64_t kOffsetMarginMillis_{16 * 60 * 60 * 1'000};
  static constexpr int64_t kGregorianCutoverMillis_{-12'219'292'800'000};
  static constexpr int64_t kLibraryRangeEndMillis_ =
      (date::sys_days{date::year{32767} / date::December / date::day{31}} -
       date::sys_days{})
              .count() *
          86'400'000 +
      86'400'000 - 1;
};

// FROM_UNIXTIME(unixtime, format)
template <typename T>
struct FromUnixtimeWithFormatFunction : public FromUnixtimeFunction<T> {
  VELOX_DEFINE_FUNCTION_TYPES(T);

  FOLLY_ALWAYS_INLINE void initialize(
      const std::vector<TypePtr>& /*inputTypes*/,
      const core::QueryConfig& config,
      const arg_type<int64_t>* /*unixtime*/,
      const arg_type<Varchar>* format) {
    this->sessionTimeZone_ = detail::getSessionTimeZone(config);
    this->usesDefaultPattern_ = false;
    if (format != nullptr) {
      this->formatter_ = detail::tryGetJodaFormatter(std::string_view(*format));
      isConstantFormat_ = true;
      if (this->formatter_ != nullptr) {
        this->maxResultSize_ =
            this->formatter_->maxResultSize(this->sessionTimeZone_);
      }
    }
  }

  FOLLY_ALWAYS_INLINE bool call(
      out_type<Varchar>& result,
      const arg_type<int64_t>& second,
      const arg_type<Varchar>& format) {
    if (!isConstantFormat_) {
      this->formatter_ =
          detail::getJodaFormatterOrThrow(std::string_view(format));
      this->maxResultSize_ =
          this->formatter_->maxResultSize(this->sessionTimeZone_);
    } else if (this->formatter_ == nullptr) {
      VELOX_USER_FAIL(
          "Invalid datetime format pattern: '{}'", std::string_view(format));
    }
    this->formatSeconds(result, second);
    return true;
  }

 private:
  bool isConstantFormat_{false};
};

// UNIX_TIMESTAMP(): current epoch seconds. Non-deterministic so velox keeps
// evaluating per row like Flink (deterministic no-arg calls are constant
// folded once per query).
template <typename T>
struct UnixTimestampFunction {
  VELOX_DEFINE_FUNCTION_TYPES(T);

  static constexpr bool is_deterministic = false;

  FOLLY_ALWAYS_INLINE void call(int64_t& result) {
    result = Timestamp::now().getSeconds();
  }
};

// UNIX_TIMESTAMP(s): parse 'yyyy-MM-dd HH:mm:ss' in the session timezone.
// Flink returns Long.MIN_VALUE (not NULL) when parsing fails.
template <typename T>
struct UnixTimestampParseFunction {
  VELOX_DEFINE_FUNCTION_TYPES(T);

  FOLLY_ALWAYS_INLINE void initialize(
      const std::vector<TypePtr>& /*inputTypes*/,
      const core::QueryConfig& config,
      const arg_type<Varchar>* /*input*/) {
    setFormatter(detail::getJodaFormatterOrThrow(kDefaultFormat_));
    setTimezone(config);
  }

  FOLLY_ALWAYS_INLINE bool call(
      int64_t& result,
      const arg_type<Varchar>& input) {
    parseToSeconds(result, std::string_view(input));
    return true;
  }

 protected:
  void setFormatter(std::shared_ptr<DateTimeFormatter> formatter) {
    formatter_ = std::move(formatter);
    needsEpochDefaultYear_ = detail::defaultsMissingYearTo2000(*formatter_);
  }
  void setTimezone(const core::QueryConfig& config) {
    const auto sessionTzName = config.sessionTimezone();
    if (!sessionTzName.empty()) {
      sessionTimeZone_ = tz::locateZone(sessionTzName);
    }
  }

  const tz::TimeZone* getTimeZone(const DateTimeResult& dateTime) const {
    // If timezone was not parsed, fallback to the session timezone.
    return dateTime.timezone ? dateTime.timezone : sessionTimeZone_;
  }
  // Flink truncates total milliseconds toward zero (ts / 1000 in Java);
  // getSeconds() alone would diverge for negative sub-second timestamps.
  void parseToSeconds(int64_t& result, const std::string_view input) {
    auto dateTimeResult = detail::parseLenient(formatter_, input);
    if (dateTimeResult.hasError()) {
      result = std::numeric_limits<int64_t>::min();
      return;
    }
    auto timestamp = dateTimeResult.value().timestamp;
    if (needsEpochDefaultYear_) {
      detail::applyEpochDefaultYear(timestamp);
    }
    const auto* tz = getTimeZone(dateTimeResult.value());
    if (tz != nullptr) {
      try {
        timestamp.toGMT(*tz);
      } catch (const VeloxUserError&) {
        // Flink lenient: a DST gap local time (e.g. 2005-03-27 02:00:00
        // in MET where 02:00 does not exist) is interpreted with the
        // pre-transition offset — the same instant as the first valid
        // time after the gap (Java SimpleDateFormat behavior).
        detail::resolveDstGap(timestamp, *tz);
      }
    }
    const int64_t millis = timestamp.getSeconds() * 1000 +
        static_cast<int64_t>(timestamp.getNanos()) / 1000000;
    result = millis / 1000;
  }

  constexpr static std::string_view kDefaultFormat_{"yyyy-MM-dd HH:mm:ss"};
  std::shared_ptr<DateTimeFormatter> formatter_;
  bool needsEpochDefaultYear_{false};
  const tz::TimeZone* sessionTimeZone_{tz::locateZone(0)};
};

// UNIX_TIMESTAMP(s, format)
template <typename T>
struct UnixTimestampParseWithFormatFunction
    : public UnixTimestampParseFunction<T> {
  VELOX_DEFINE_FUNCTION_TYPES(T);

  FOLLY_ALWAYS_INLINE void initialize(
      const std::vector<TypePtr>& /*inputTypes*/,
      const core::QueryConfig& config,
      const arg_type<Varchar>* /*input*/,
      const arg_type<Varchar>* format) {
    this->setTimezone(config);
    if (format != nullptr) {
      auto formatter = detail::tryGetJodaFormatter(std::string_view(*format));
      if (formatter != nullptr) {
        this->setFormatter(std::move(formatter));
      }
      isConstantFormat_ = true;
    }
  }

  FOLLY_ALWAYS_INLINE bool call(
      int64_t& result,
      const arg_type<Varchar>& input,
      const arg_type<Varchar>& format) {
    if (!isConstantFormat_) {
      this->setFormatter(
          detail::getJodaFormatterOrThrow(std::string_view(format)));
    } else if (this->formatter_ == nullptr) {
      VELOX_USER_FAIL(
          "Invalid datetime format pattern: '{}'", std::string_view(format));
    }
    this->parseToSeconds(result, std::string_view(input));
    return true;
  }

 private:
  bool isConstantFormat_{false};
};

//===---------------------------------------------------------------------===//
// to_date
//===---------------------------------------------------------------------===//

// Testable parse entries, called directly by unit tests.
// flinkParseDate: line-by-line port of Flink parseDate(String); parse
// failure -> NULL, year out of int32 range -> job failure.
// flinkParseDateWithFormat: LENIENT_SIMPLE engine wrapper; parse failure
// -> NULL, illegal format -> job failure (no clock: the yy pivot is fixed).
std::optional<int32_t> flinkParseDate(std::string_view s);
std::optional<int32_t> flinkParseDateWithFormat(
    std::string_view s,
    std::string_view format);

// Shared tail: normalize to GMT, floor-divide to days, range-check int32.
std::optional<int32_t> toDateDays(
    DateTimeResult& dateTimeResult,
    const tz::TimeZone& fallbackTimeZone);

// One-argument to_date: Flink parseDate semantics; NULL on parse failure,
// job failure on a year out of int32 range.
template <typename TExec>
struct ToDateFunction {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  FOLLY_ALWAYS_INLINE bool call(
      out_type<Date>& result,
      const arg_type<Varchar>& s) {
    auto days = flinkParseDate(std::string_view(s));
    if (!days.has_value()) {
      return false; // NULL
    }
    result = days.value();
    return true;
  }
};

// Two-argument to_date(s, format) over the shared LENIENT_SIMPLE engine;
// known deviations from Flink's JDK engine are pinned by unit tests.
template <typename TExec>
struct ToDateWithFormatFunction {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  // Constant format: compiled once per batch; a bad pattern fails the job.
  FOLLY_ALWAYS_INLINE void initialize(
      const std::vector<TypePtr>& /*inputTypes*/,
      const core::QueryConfig& /*config*/,
      const arg_type<Varchar>* /*input*/,
      const arg_type<Varchar>* format) {
    if (format != nullptr) {
      formatter_ = buildSimpleDateTimeFormatter(
                       std::string_view(format->data(), format->size()),
                       /*lenient=*/true)
                       .thenOrThrow(folly::identity, [](const Status& status) {
                         VELOX_USER_FAIL("{}", status.message());
                       });
      // Flink defaults a missing year to 1970, the engine to 2000 (see
      // detail::defaultsMissingYearTo2000).
      needsEpochDefaultYear_ = detail::defaultsMissingYearTo2000(*formatter_);
      isConstFormat_ = true;
    }
  }

  FOLLY_ALWAYS_INLINE bool call(
      out_type<Date>& result,
      const arg_type<Varchar>& s,
      const arg_type<Varchar>& format) {
    if (!isConstFormat_) {
      // Non-constant format: built per row; a bad row fails the job.
      formatter_ = buildSimpleDateTimeFormatter(
                       std::string_view(format), /*lenient=*/true)
                       .thenOrThrow(folly::identity, [](const Status& status) {
                         VELOX_USER_FAIL("{}", status.message());
                       });
      needsEpochDefaultYear_ = detail::defaultsMissingYearTo2000(*formatter_);
    }
    auto dateTimeResult = formatter_->parse(std::string_view(s));
    // Parse failure -> NULL (Flink's JDK engine yields a garbage date).
    if (dateTimeResult.hasError()) {
      return false;
    }
    if (needsEpochDefaultYear_) {
      detail::applyEpochDefaultYear(dateTimeResult->timestamp);
    }
    auto days = toDateDays(*dateTimeResult, *gmt_);
    if (!days.has_value()) {
      return false; // NULL
    }
    result = days.value();
    return true;
  }

 private:
  std::shared_ptr<DateTimeFormatter> formatter_;
  bool isConstFormat_ = false;
  bool needsEpochDefaultYear_{false};
  // Flink hard-codes UTC: the fallback zone is GMT, not the session zone.
  const tz::TimeZone* gmt_{tz::locateZone(0)};
};

//===---------------------------------------------------------------------===//
// to_timestamp
//===---------------------------------------------------------------------===//

// Testable parse entries, called directly by unit tests.
// flinkParseTimestamp: hand-written mirror of Flink's
// DEFAULT_TIMESTAMP_FORMATTER (java.time SMART) — parse failure / rule
// violation -> NULL; millisecond overflow of huge years -> NULL (Flink
// silently wrapped; deliberate deviation).
// flinkParseTimestampWithFormat: LENIENT_SIMPLE engine wrapper with the three
// to_timestamp deltas (no toGMT / build failure -> NULL / full Timestamp at
// millisecond precision); every failure path -> NULL (no job failure).
std::optional<Timestamp> flinkParseTimestamp(
    std::string_view s,
    int precision = 3);

// Floors the fraction to `precision` digits (Flink's
// DateTimeUtils.truncate / fromTemporalAccessor precision handling).
inline uint64_t truncateNanos(uint64_t nanos, int precision) {
  static constexpr uint64_t kPow10[10] = {
      1,
      10,
      100,
      1'000,
      10'000,
      100'000,
      1'000'000,
      10'000'000,
      100'000'000,
      1'000'000'000};
  VELOX_USER_CHECK_GE(precision, 0);
  VELOX_USER_CHECK_LE(precision, 9);
  const uint64_t divisor = kPow10[9 - precision];
  return nanos / divisor * divisor;
}
std::optional<Timestamp> flinkParseTimestampWithFormat(
    std::string_view s,
    std::string_view format);

// Guarded parse + nanos guard + millisecond truncation over an already-built
// formatter — shared by flinkParseTimestampWithFormat and the constant-format
// fast path of the UDF below.
std::optional<Timestamp> flinkParseTimestampWithFormatter(
    const DateTimeFormatter& formatter,
    std::string_view s);

// One-argument to_timestamp(s): java.time SMART mirror of Flink's
// DEFAULT_TIMESTAMP_FORMATTER ("yyyy-[MM][M]-[dd][d]" + optional
// " [HH][H]:[mm][m]:[ss][s]" + 0-9 fraction digits). Any parse failure -> NULL;
// the function has no job-failure path (Flink's fallibleMethodGen try-catches
// every Throwable into a NULL row).
template <typename TExec>
struct ToTimestampFunction {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  FOLLY_ALWAYS_INLINE bool call(
      out_type<Timestamp>& result,
      const arg_type<Varchar>& s) {
    auto parsed = flinkParseTimestamp(std::string_view(s));
    if (!parsed.has_value()) {
      return false; // NULL
    }
    result = parsed.value();
    return true;
  }
};

// Two-argument to_timestamp(s, format) over the shared LENIENT_SIMPLE engine.
// Known deviations from Flink's java.time SMART + fallback chain (T1-T13,
// user-approved as TODO-only) are pinned by unit tests.
template <typename TExec>
struct ToTimestampWithFormatFunction {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  // Constant format: compiled once per batch. A bad pattern must NOT fail the
  // job (Flink's ofPattern IAE is try-caught into a NULL row) — flag it and
  // return NULL for every row.
  FOLLY_ALWAYS_INLINE void initialize(
      const std::vector<TypePtr>& /*inputTypes*/,
      const core::QueryConfig& /*config*/,
      const arg_type<Varchar>* /*input*/,
      const arg_type<Varchar>* format) {
    if (format != nullptr) {
      auto built = buildSimpleDateTimeFormatter(
          std::string_view(format->data(), format->size()),
          /*lenient=*/true);
      if (built.hasError()) {
        invalidFormat_ = true; // delta-2: no throw, all rows NULL
        return;
      }
      formatter_ = std::move(built.value());
      isConstFormat_ = true;
    }
  }

  FOLLY_ALWAYS_INLINE bool call(
      out_type<Timestamp>& result,
      const arg_type<Varchar>& s,
      const arg_type<Varchar>& format) {
    if (isConstFormat_) {
      if (invalidFormat_) {
        return false; // constant bad format: every row NULL
      }
      auto parsed =
          flinkParseTimestampWithFormatter(*formatter_, std::string_view(s));
      if (!parsed.has_value()) {
        return false;
      }
      result = parsed.value();
      return true;
    }
    // Non-constant format: per-row build; a bad row is NULL, never a failure
    // (delta-2 — the opposite of to_date's job-failure disposition).
    auto parsed = flinkParseTimestampWithFormat(
        std::string_view(s), std::string_view(format));
    if (!parsed.has_value()) {
      return false;
    }
    result = parsed.value();
    return true;
  }

 private:
  std::shared_ptr<DateTimeFormatter> formatter_;
  bool isConstFormat_ = false;
  bool invalidFormat_ = false; // delta-2: build failure -> constant NULLs
};

//===---------------------------------------------------------------------===//
// to_timestamp_ltz
//===---------------------------------------------------------------------===//

// Flink DateTimeUtils epoch domain (MIN/MAX_EPOCH_SECONDS /
// MIN/MAX_EPOCH_MILLS): 0000-01-01 00:00:00 .. 9999-12-31 23:59:59.999 UTC;
// an out-of-range value is a NULL row (timestampDataFromEpochMills), never a
// failure.
inline constexpr int64_t kFlinkMinEpochSeconds = -62167219200LL;
inline constexpr int64_t kFlinkMaxEpochSeconds = 253402300799LL;
inline constexpr int64_t kFlinkMinEpochMillis = -62167219200000LL;
inline constexpr int64_t kFlinkMaxEpochMillis = 253402300799999LL;

// Flink's TableException text, mirrored (job failure on both stacks).
[[noreturn]] inline void failUnsupportedPrecision(int32_t precision) {
  VELOX_USER_FAIL(
      "The precision value '{}' for function TO_TIMESTAMP_LTZ(numeric, "
      "precision) is unsupported, the supported value is '0' for second or "
      "'3' for millisecond.",
      precision);
}

// timestampDataFromEpochMills mirror: out-of-range -> NULL, else fromMillis
// (negative values floor to a negative second + positive nanos).
inline std::optional<Timestamp> fromEpochMillisOrNull(int64_t millis) {
  if (millis < kFlinkMinEpochMillis || millis > kFlinkMaxEpochMillis) {
    return std::nullopt;
  }
  return Timestamp::fromMillis(millis);
}

// JLS 5.1.3 (double -> long) semantics: NaN -> 0, values at or beyond +-2^63
// saturate to Long.MIN/MAX, the rest truncate toward zero. A plain C++ cast
// is UB on the first two, hence the explicit guards.
inline int64_t javaLongCast(double v) {
  if (std::isnan(v)) {
    return 0;
  }
  if (v >= 9223372036854775808.0) {
    return INT64_MAX;
  }
  if (v <= -9223372036854775808.0) {
    return INT64_MIN;
  }
  return static_cast<int64_t>(v);
}

// Testable cores, called directly by unit tests. Precision must be 0 (seconds)
// or 3 (milliseconds); any other value throws VELOX_USER_FAIL mirroring
// Flink's TableException (a job failure on both stacks).
inline std::optional<Timestamp> flinkToTimestampLtzIntegral(
    int64_t v,
    int32_t precision) {
  switch (precision) {
    case 0:
      if (v < kFlinkMinEpochSeconds || v > kFlinkMaxEpochSeconds) {
        return std::nullopt;
      }
      // No overflow: |v| <= 2.6e11, so v * 1000 <= 2.6e14.
      return fromEpochMillisOrNull(v * 1000);
    case 3:
      return fromEpochMillisOrNull(v);
    default:
      failUnsupportedPrecision(precision);
  }
}

inline std::optional<Timestamp> flinkToTimestampLtzDouble(
    double v,
    int32_t precision) {
  switch (precision) {
    case 3:
      return fromEpochMillisOrNull(javaLongCast(v));
    case 0:
      // The second-domain check runs in double arithmetic first (NaN fails
      // every comparison -> NULL); only then does Flink cast v * 1000.
      if (!(static_cast<double>(kFlinkMinEpochSeconds) <= v &&
            v <= static_cast<double>(kFlinkMaxEpochSeconds))) {
        return std::nullopt;
      }
      return fromEpochMillisOrNull(javaLongCast(v * 1000.0));
    default:
      failUnsupportedPrecision(precision);
  }
}

inline std::optional<Timestamp> flinkToTimestampLtzDecimal(
    int128_t unscaled,
    int32_t scale,
    int32_t precision) {
  // Truncate toward zero to the integral unit (Flink setScale(0, DOWN) /
  // toMillis both round down); int128 division already truncates toward zero.
  const int128_t unit =
      scale > 0 ? unscaled / DecimalUtil::kPowersOfTen[scale] : unscaled;
  switch (precision) {
    case 0:
      if (unit < kFlinkMinEpochSeconds || unit > kFlinkMaxEpochSeconds) {
        return std::nullopt;
      }
      return fromEpochMillisOrNull(static_cast<int64_t>(unit * 1000));
    case 3:
      if (unit < kFlinkMinEpochMillis || unit > kFlinkMaxEpochMillis) {
        return std::nullopt;
      }
      return Timestamp::fromMillis(static_cast<int64_t>(unit));
    default:
      failUnsupportedPrecision(precision);
  }
}

// TO_TIMESTAMP_LTZ(numeric, precision) for the integral family
// (TINYINT/SMALLINT/INTEGER/BIGINT): the C++ type tag binds A.
// TODO(L1): SMALLINT/FLOAT args unreachable; BIGINT precision: no signature.
template <typename TExec>
struct ToTimestampLtzIntegralFunction {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  template <typename A>
  FOLLY_ALWAYS_INLINE bool
  call(out_type<Timestamp>& result, A v, int32_t precision) {
    auto ts = flinkToTimestampLtzIntegral(static_cast<int64_t>(v), precision);
    if (!ts.has_value()) {
      return false; // NULL (out-of-range epoch)
    }
    result = ts.value();
    return true;
  }
};

// TO_TIMESTAMP_LTZ(double, precision): Java (long) cast semantics (NaN -> 0,
// out-of-range saturation) are mirrored explicitly.
template <typename TExec>
struct ToTimestampLtzDoubleFunction {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  FOLLY_ALWAYS_INLINE bool
  call(out_type<Timestamp>& result, double v, int32_t precision) {
    auto ts = flinkToTimestampLtzDouble(v, precision);
    if (!ts.has_value()) {
      return false;
    }
    result = ts.value();
    return true;
  }
};

// TO_TIMESTAMP_LTZ(decimal, precision): A binds the unscaled value
// (int64_t for SHORT_DECIMAL, int128_t for LONG_DECIMAL); the scale is taken
// from the input type at initialize time.
// TODO(L2): Flink longValue() wraps huge decimals; GFV range-checks to NULL.
template <typename TExec>
struct ToTimestampLtzDecimalFunction {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  template <typename A>
  FOLLY_ALWAYS_INLINE void initialize(
      const std::vector<TypePtr>& inputTypes,
      const core::QueryConfig& /*config*/,
      const A* /*unscaled*/,
      const int32_t* /*precision*/) {
    scale_ = getDecimalPrecisionScale(*inputTypes[0]).second;
  }

  template <typename A>
  FOLLY_ALWAYS_INLINE bool
  call(out_type<Timestamp>& result, const A& unscaled, int32_t precision) {
    auto ts = flinkToTimestampLtzDecimal(
        static_cast<int128_t>(unscaled), scale_, precision);
    if (!ts.has_value()) {
      return false;
    }
    result = ts.value();
    return true;
  }

 private:
  uint8_t scale_{0};
};

} // namespace facebook::velox::functions::flinksql
