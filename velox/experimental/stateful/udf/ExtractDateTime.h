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

#include "velox/core/QueryConfig.h"
#include "velox/functions/Macros.h"
#include "velox/functions/flinksql/SessionTimeZone.h"
#include "velox/functions/lib/TimeUtils.h"
#include "velox/type/Type.h"

#include <algorithm>
#include <ctime>

namespace facebook::velox::stateful::udf {

template <typename T>
struct ExtractFunction {
  VELOX_DEFINE_FUNCTION_TYPES(T);

  FOLLY_ALWAYS_INLINE void initialize(
      const std::vector<TypePtr>& inputTypes,
      const core::QueryConfig& config,
      const arg_type<Varchar>* /*field*/,
      const arg_type<Timestamp>* /*timestamp*/) {
    // A TIMESTAMP WITH LOCAL TIME ZONE carries a genuine instant: Flink
    // reads the fields of its session-timezone wall clock. The Flink type
    // tells it apart from a TIMESTAMP, which is a wall clock already.
    const auto* type =
        dynamic_cast<const FlinkTimestampType*>(inputTypes[1].get());
    if (type != nullptr && type->localZoned()) {
      timeZone_ = functions::flinksql::detail::getSessionTimeZone(config);
    }
  }

  FOLLY_ALWAYS_INLINE bool call(
      int64_t& result,
      const arg_type<Varchar>& field,
      const arg_type<Timestamp>& timestamp) {
    std::string fieldLower(field.data(), field.size());
    std::transform(
        fieldLower.begin(), fieldLower.end(), fieldLower.begin(), ::tolower);

    Timestamp value(timestamp);
    if (timeZone_ != nullptr) {
      value.toTimezone(*timeZone_);
    }
    const uint64_t nanos = value.getNanos();
    // Flink's EXTRACT of the sub-second fields starts from the signed
    // remainder of the epoch milliseconds, so they are negative before 1970.
    // The widened sum keeps the timestamp of the smallest millisecond value.
    const int64_t millisOfSecond = static_cast<int64_t>(
        (static_cast<__int128>(value.getSeconds()) * 1'000 +
         static_cast<int64_t>(nanos / 1'000'000)) %
        1'000);
    time_t time = value.getSeconds();
    struct tm timeInfo;
    gmtime_r(&time, &timeInfo);

    // here to fix compile warning
    if (fieldLower == "year") {
      result = timeInfo.tm_year + 1900;
    } else if (fieldLower == "month") {
      result = timeInfo.tm_mon + 1;
    } else if (fieldLower == "quarter") {
      result = functions::getQuarter(timeInfo);
    } else if (fieldLower == "day" || fieldLower == "day_of_month") {
      result = timeInfo.tm_mday;
    } else if (fieldLower == "hour") {
      result = timeInfo.tm_hour;
    } else if (fieldLower == "minute") {
      result = timeInfo.tm_min;
    } else if (fieldLower == "second") {
      result = timeInfo.tm_sec;
    } else if (fieldLower == "millisecond") {
      result = millisOfSecond;
    } else if (fieldLower == "microsecond") {
      result = millisOfSecond * 1'000 + (nanos % 1'000'000) / 1'000;
    } else if (fieldLower == "nanosecond") {
      result = millisOfSecond * 1'000'000 + nanos % 1'000'000;
    } else if (fieldLower == "day_of_week" || fieldLower == "dow") {
      // Flink DAYOFWEEK: Sun=1..Sat=7. tm_wday is Sun=0..Sat=6 so shift +1.
      result = timeInfo.tm_wday + 1;
    } else if (fieldLower == "isodow") {
      // ISO weekday: Mon=1..Sun=7. tm_wday is Sun=0..Sat=6.
      result = (timeInfo.tm_wday == 0) ? 7 : timeInfo.tm_wday;
    } else if (fieldLower == "day_of_year" || fieldLower == "doy") {
      result = timeInfo.tm_yday + 1;
    } else if (fieldLower == "week" || fieldLower == "week_of_year") {
      result = functions::getWeek(value, nullptr, false);
    } else {
      return false;
    }
    return true;
  }

  FOLLY_ALWAYS_INLINE bool call(
      int64_t& result,
      const arg_type<Varchar>& field,
      const arg_type<Date>& date) {
    return call(result, field, Timestamp::fromDate(date));
  }

 private:
  const tz::TimeZone* timeZone_{nullptr};
};

} // namespace facebook::velox::stateful::udf
