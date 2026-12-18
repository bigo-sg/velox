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

#include <double-conversion/double-conversion.h>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>

#include "velox/common/base/Exceptions.h"
#include "velox/common/base/Status.h"
#include "velox/type/DecimalUtil.h"
#include "velox/type/TimestampConversion.h"

namespace facebook::velox::functions::flinksql {

/// Flink SQL string-to-primitive cast helpers shared by connector JSON parsing.

// Java String.trim removes any leading or trailing character at or below
// U+0020.
inline std::string_view trimCastString(std::string_view text) {
  while (!text.empty() && static_cast<unsigned char>(text.front()) <= ' ') {
    text.remove_prefix(1);
  }
  while (!text.empty() && static_cast<unsigned char>(text.back()) <= ' ') {
    text.remove_suffix(1);
  }
  return text;
}

inline bool castStringToBoolean(std::string_view text) {
  text = trimCastString(text);
  return text.size() == 4 && (text[0] == 't' || text[0] == 'T') &&
      (text[1] == 'r' || text[1] == 'R') &&
      (text[2] == 'u' || text[2] == 'U') &&
      (text[3] == 'e' || text[3] == 'E');
}

template <typename T>
bool castStringToInteger(std::string_view text, T& value) {
  text = trimCastString(text);
  if (!text.empty() && text.front() == '+') {
    text.remove_prefix(1);
    if (text.empty() || text.front() < '0' || text.front() > '9') {
      return false;
    }
  }
  if (text.empty()) {
    return false;
  }
  const auto* end = text.data() + text.size();
  const auto result = std::from_chars(text.data(), end, value);
  return result.ec == std::errc{} && result.ptr == end;
}

template <typename T>
bool castStringToFloatingPoint(std::string_view text, T& value) {
  text = trimCastString(text);
  if (text.empty() || text.size() > std::numeric_limits<int>::max()) {
    return false;
  }

  auto unsignedText = text;
  if (text.front() == '-' || text.front() == '+') {
    unsignedText.remove_prefix(1);
  }
  if (unsignedText == "NaN") {
    value = std::numeric_limits<T>::quiet_NaN();
    return true;
  }
  if (unsignedText == "Infinity") {
    value = text.front() == '-' ? -std::numeric_limits<T>::infinity()
                               : std::numeric_limits<T>::infinity();
    return true;
  }

  // Java accepts a type suffix on numeric literals, including hex floats.
  const char last = text.back();
  if (last == 'f' || last == 'F' || last == 'd' || last == 'D') {
    text.remove_suffix(1);
  }
  using Converter = double_conversion::StringToDoubleConverter;
  static const Converter converter(
      Converter::ALLOW_HEX_FLOATS,
      std::numeric_limits<double>::quiet_NaN(),
      std::numeric_limits<double>::quiet_NaN(),
      nullptr,
      nullptr);
  const auto size = static_cast<int>(text.size());
  int consumed = 0;
  if constexpr (std::is_same_v<T, float>) {
    value = converter.StringToFloat(text.data(), size, &consumed);
  } else {
    value = converter.StringToDouble(text.data(), size, &consumed);
  }
  return consumed == size && !std::isnan(value);
}

// Renders a double the way Flink does via Java's String.valueOf(double)
// (Double.toString): shortest round-trip digits, a trailing ".0" for integral
// values, and scientific notation only when |v| < 1e-3 or |v| >= 1e7, using an
// uppercase 'E' and no leading zeros or plus sign in the exponent.
inline std::string javaDoubleToString(double v) {
  if (std::isnan(v)) {
    return "NaN";
  }
  if (std::isinf(v)) {
    return v > 0 ? "Infinity" : "-Infinity";
  }
  if (v == 0.0) {
    return std::signbit(v) ? "-0.0" : "0.0";
  }

  const bool scientific = (std::abs(v) >= 1e7) || (std::abs(v) < 1e-3);

  char buf[64];
  const std::to_chars_result toChars = scientific
      ? std::to_chars(buf, buf + sizeof(buf), v)
      : std::to_chars(buf, buf + sizeof(buf), v, std::chars_format::fixed);
  VELOX_CHECK_EQ(
      toChars.ec, std::errc{}, "std::to_chars failed for double {}", v);
  std::string s(buf, toChars.ptr - buf);

  if (!scientific) {
    if (s.find('.') == std::string::npos) {
      s += ".0";
    }
    return s;
  }

  const auto epos = s.find('e');
  VELOX_CHECK_NE(epos, std::string::npos, "expected exponent in {}", s);
  std::string mantissa = s.substr(0, epos);
  std::string exponent = s.substr(epos + 1);
  if (mantissa.find('.') == std::string::npos) {
    mantissa += ".0";
  }
  const bool neg = !exponent.empty() && exponent[0] == '-';
  if (!exponent.empty() && (exponent[0] == '+' || exponent[0] == '-')) {
    exponent.erase(0, 1);
  }
  while (exponent.size() > 1 && exponent[0] == '0') {
    exponent.erase(0, 1);
  }
  return mantissa + "E" + (neg ? "-" : "") + exponent;
}

inline Expected<int32_t> castStringToDate(std::string_view text) {
  const auto invalidDate = []() {
    return folly::makeUnexpected(
        Status::UserError("Expected an ISO local date."));
  };
  if (text.size() < 10 || text[text.size() - 6] != '-' ||
      text[text.size() - 3] != '-') {
    return invalidDate();
  }

  auto yearText = text.substr(0, text.size() - 6);
  const bool negative = yearText.front() == '-';
  if (negative || yearText.front() == '+') {
    yearText.remove_prefix(1);
    if (yearText.size() < (negative ? 4 : 5) || yearText.size() > 10) {
      return invalidDate();
    }
  } else if (yearText.size() != 4) {
    return invalidDate();
  }
  const auto parseDigits = [](std::string_view digits, int32_t& value) {
    if (digits.find_first_not_of("0123456789") != std::string_view::npos) {
      return false;
    }
    const auto* end = digits.data() + digits.size();
    const auto result = std::from_chars(digits.data(), end, value);
    return result.ec == std::errc{} && result.ptr == end;
  };
  int32_t year;
  int32_t month;
  int32_t day;
  if (!parseDigits(yearText, year) || year > 999999999 ||
      (negative && year == 0) ||
      !parseDigits(text.substr(text.size() - 5, 2), month) ||
      !parseDigits(text.substr(text.size() - 2), day)) {
    return invalidDate();
  }
  if (negative) {
    year = -year;
  }
  // The Gregorian calendar repeats every 400 years. Reduce the year before
  // date validation to keep the cost bounded for extended ISO years.
  const auto cycles = (year - 2000) / util::kYearInterval;
  const auto days = util::daysSinceEpochFromDate(
      year - cycles * util::kYearInterval, month, day);
  if (!days.hasValue()) {
    return folly::makeUnexpected(days.error());
  }
  const auto epochDay =
      days.value() + static_cast<int64_t>(cycles) * util::kDaysPerYearInterval;
  // Flink JsonToRowDataConverters.convertToDate: (int) LocalDate.toEpochDay().
  return static_cast<int32_t>(epochDay);
}

/// Casts decimal text to the unscaled value of a DECIMAL type. Rounds discarded
/// digits half up and returns a null value when the target precision overflows.
template <typename T>
Status castStringToDecimal(
    std::string_view text,
    uint8_t precision,
    uint8_t scale,
    std::optional<T>& value) {
  text = trimCastString(text);
  const bool negative = !text.empty() && text.front() == '-';
  if (!text.empty() && (negative || text.front() == '+')) {
    text.remove_prefix(1);
  }

  const auto takeDigits = [&]() {
    const auto digits = text.substr(0, text.find_first_not_of("0123456789"));
    text.remove_prefix(digits.size());
    return digits;
  };
  const auto whole = takeDigits();
  std::string_view fraction;
  if (!text.empty() && text.front() == '.') {
    text.remove_prefix(1);
    fraction = takeDigits();
  }
  if (whole.empty() && fraction.empty()) {
    return Status::UserError("Expected decimal digits.");
  }

  int32_t exponent = 0;
  if (!text.empty()) {
    if (text.front() != 'e' && text.front() != 'E') {
      return Status::UserError("Unexpected characters in decimal value.");
    }
    text.remove_prefix(1);
    if (!text.empty() && text.front() == '+') {
      text.remove_prefix(1);
      if (!text.empty() && text.front() == '-') {
        return Status::UserError("Invalid decimal exponent.");
      }
    }
    if (text.empty()) {
      return Status::UserError("Expected a decimal exponent.");
    }
    const auto* end = text.data() + text.size();
    const auto result = std::from_chars(text.data(), end, exponent);
    if (result.ec != std::errc{} || result.ptr != end) {
      return Status::UserError("Invalid or out of range decimal exponent.");
    }
  }

  const int64_t wholeSize = whole.size();
  const int64_t fractionSize = fraction.size();
  if (fractionSize - exponent > std::numeric_limits<int32_t>::max()) {
    return Status::UserError("Decimal scale is out of range.");
  }

  const int64_t digitCount = wholeSize + fractionSize;
  const auto digitAt = [&](int64_t index) -> int {
    if (index < wholeSize) {
      return whole[index] - '0';
    }
    if (index < digitCount) {
      return fraction[index - wholeSize] - '0';
    }
    return 0;
  };
  int64_t firstNonZero = 0;
  while (firstNonZero < digitCount && digitAt(firstNonZero) == 0) {
    ++firstNonZero;
  }
  const int64_t digitsToKeep =
      wholeSize + static_cast<int64_t>(exponent) + scale;
  if (firstNonZero == digitCount || digitsToKeep < firstNonZero) {
    value = 0;
    return Status::OK();
  }
  if (digitsToKeep - firstNonZero > precision) {
    value.reset();
    return Status::OK();
  }

  int128_t unscaled = 0;
  for (int64_t i = firstNonZero; i < digitsToKeep; ++i) {
    unscaled = unscaled * 10 + digitAt(i);
  }
  if (digitsToKeep < digitCount && digitAt(digitsToKeep) >= 5) {
    ++unscaled;
  }
  if (!DecimalUtil::valueInPrecisionRange(unscaled, precision)) {
    value.reset();
    return Status::OK();
  }
  value = static_cast<T>(negative ? -unscaled : unscaled);
  return Status::OK();
}

} // namespace facebook::velox::functions::flinksql
