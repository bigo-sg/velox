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

#include "velox/connectors/format/RecordDeserializer.h"

#include <fmt/format.h>
#include <folly/Likely.h>
#include <folly/base64.h>
#include <folly/container/F14Map.h>
#include <folly/small_vector.h>
#include <charconv>
#include <cmath>
#include <limits>
#include <tuple>
#include <type_traits>
#include <typeinfo>
#include "simdjson.h"
#include "velox/functions/flinksql/expression/Cast.h"
#include "velox/type/StringView.h"
#include "velox/type/Timestamp.h"
#include "velox/type/TimestampConversion.h"
#include "velox/type/Type.h"

namespace facebook::velox::connector::format {

using JSONDoc = simdjson::ondemand::document;
using JSONValue = simdjson::ondemand::value;
using JSONRow = simdjson::ondemand::object;
using JSONArray = simdjson::ondemand::array;

struct StreamJSONDeserializer;

/// Lightweight parse error for the ondemand success path: store error_code
/// only; materialize messages at the outer boundary after document destroy.
/// When ignoreConversionErrors is set (via StreamJSONRecordDeserializer's
/// ignoreParseErrors ctor flag), conversion failures can null a field instead
/// of failing the record; syntax errors still fail the whole record.
struct ParseError {
  explicit ParseError(bool ignoreConversionErrors = false)
      : ignoreConversionErrors(ignoreConversionErrors) {}

  const bool ignoreConversionErrors{false};
  simdjson::error_code ec{simdjson::SUCCESS};
  bool failed{false};
  bool conversionFailure{false};
  // Filled only on non-simdjson failures; success path never touches it.
  std::string message;
  struct VectorAppend {
    BaseVector* vector;
    size_t extent;
    std::optional<vector_size_t> stringIndex;
    size_t bufferSize{0};
  };
  folly::small_vector<VectorAppend, 8> appendedVectors;
  std::string containerText;

  void recordAppend(BaseVector& vector) {
    if (!ignoreConversionErrors) {
      return;
    }
    appendedVectors.push_back(
        {&vector, static_cast<size_t>(vector.size()), std::nullopt});
    // RowVector grows its children during resize but does not shrink them.
    // Capture them too so a failed row leaves no allocated child slots.
    if (vector.typeKind() == TypeKind::ROW) {
      for (const auto& child : static_cast<RowVector&>(vector).children()) {
        if (child) {
          recordAppend(*child);
        }
      }
    }
  }

  void writeString(
      FlatVector<StringView>& vector,
      vector_size_t index,
      StringView value) {
    if (ignoreConversionErrors && !value.isInline()) {
      const auto& buffers = vector.stringBuffers();
      appendedVectors.push_back(
          {&vector,
           buffers.size(),
           index,
           buffers.empty() ? 0 : buffers.back()->size()});
    }
    vector.set(index, value);
  }

  void rollbackAppends(size_t mark) {
    while (appendedVectors.size() > mark) {
      const auto [vector, extent, stringIndex, bufferSize] =
          appendedVectors.back();
      appendedVectors.pop_back();
      if (!stringIndex.has_value()) {
        vector->resize(extent);
        continue;
      }

      auto& strings = *static_cast<FlatVector<StringView>*>(vector);
      if (*stringIndex < strings.size()) {
        strings.set(*stringIndex, StringView{});
      }
      const auto& buffers = strings.stringBuffers();
      if (buffers.size() > extent) {
        strings.setStringBuffers({buffers.begin(), buffers.begin() + extent});
      }
      if (extent != 0 && strings.stringBuffers().back()->size() != bufferSize) {
        strings.stringBuffers().back()->setSize(bufferSize);
      }
    }
  }

  FOLLY_ALWAYS_INLINE bool ok() const noexcept {
    return !failed;
  }

  FOLLY_ALWAYS_INLINE void clear() {
    ec = simdjson::SUCCESS;
    failed = false;
    conversionFailure = false;
    message.clear();
  }

  FOLLY_ALWAYS_INLINE bool fail(simdjson::error_code code) noexcept {
    if (FOLLY_LIKELY(!failed)) {
      failed = true;
      ec = code;
    }
    return false;
  }

  FOLLY_ALWAYS_INLINE bool fail(const char* msg) {
    if (FOLLY_LIKELY(!failed)) {
      failed = true;
      message = msg;
    }
    return false;
  }

  bool failConversion(simdjson::error_code code) {
    if (!failed) {
      conversionFailure = true;
    }
    return fail(code);
  }

  template <typename... A>
  FOLLY_ALWAYS_INLINE bool failConversionFmt(
      fmt::format_string<A...> f,
      A&&... a) {
    if (FOLLY_LIKELY(!failed)) {
      failed = true;
      conversionFailure = true;
      message = fmt::format(f, std::forward<A>(a)...);
    }
    return false;
  }

  std::string_view toString() const {
    if (!message.empty()) {
      return message;
    }
    if (ec != simdjson::SUCCESS) {
      return simdjson::error_message(ec);
    }
    return "unknown error";
  }
};

namespace detail {

template <typename T>
FOLLY_ALWAYS_INLINE bool take(
    simdjson::simdjson_result<T> result,
    T& out,
    ParseError& error) {
  const auto code = result.error();
  if (FOLLY_UNLIKELY(code)) {
    return error.fail(code);
  }
  out = std::move(result).value_unsafe();
  return true;
}

/// Assign from simdjson_result; on error record and return false from caller.
#define VELOX_SJ_ASSIGN(out, expr, error)                         \
  do {                                                            \
    auto _sj_result = (expr);                                     \
    if (FOLLY_UNLIKELY(_sj_result.error())) {                     \
      return (error).fail(_sj_result.error());                    \
    }                                                             \
    (out) = std::move(_sj_result).value_unsafe();                 \
  } while (0)

inline bool readJsonNumber(
    JSONValue& value,
    std::string_view& text,
    ParseError& error) {
  // Check the JSON grammar without narrowing to an integer or double.
  text = value.raw_json_token();
  const auto last = text.find_last_not_of(" \t\r\n");
  if (last == std::string_view::npos) {
    return error.fail(simdjson::NUMBER_ERROR);
  }
  text = text.substr(0, last + 1);
  auto remaining = text;
  const auto peek = [&]() {
    return remaining.empty() ? '\0' : remaining.front();
  };
  const auto consumeDigits = [&]() {
    const auto size = remaining.size();
    while (peek() >= '0' && peek() <= '9') {
      remaining.remove_prefix(1);
    }
    return remaining.size() != size;
  };

  if (peek() == '-') {
    remaining.remove_prefix(1);
  }
  if (peek() == '0') {
    remaining.remove_prefix(1);
  } else if (!consumeDigits()) {
    return error.fail(simdjson::NUMBER_ERROR);
  }
  if (peek() == '.') {
    remaining.remove_prefix(1);
    if (!consumeDigits()) {
      return error.fail(simdjson::NUMBER_ERROR);
    }
  }
  if (peek() == 'e' || peek() == 'E') {
    remaining.remove_prefix(1);
    if (peek() == '+' || peek() == '-') {
      remaining.remove_prefix(1);
    }
    if (!consumeDigits()) {
      return error.fail(simdjson::NUMBER_ERROR);
    }
  }
  return remaining.empty() || error.fail(simdjson::NUMBER_ERROR);
}

// The caller has already validated the JSON number grammar.
inline bool parseJsonBigInt(std::string_view text, int64_t& out) {
  const bool negative = text.front() == '-';
  if (negative) {
    text.remove_prefix(1);
  }
  const auto exponentStart = text.find_first_of("eE");
  const auto significand = text.substr(0, exponentStart);
  const auto firstNonZero = significand.find_first_not_of("0.");
  if (firstNonZero == std::string_view::npos) {
    out = 0;
    return true;
  }

  int64_t exponent = 0;
  if (exponentStart != std::string_view::npos) {
    auto exponentText = text.substr(exponentStart + 1);
    if (exponentText.front() == '+') {
      exponentText.remove_prefix(1);
    }
    const auto result = std::from_chars(
        exponentText.data(),
        exponentText.data() + exponentText.size(),
        exponent);
    if (result.ec == std::errc::result_out_of_range) {
      out = 0;
      return exponentText.front() == '-';
    }
  }

  const auto decimalPoint = significand.find('.');
  const int64_t wholeSize = significand.substr(0, decimalPoint).size();
  const int64_t leadingZeros = firstNonZero - (decimalPoint < firstNonZero);
  const auto wholeDigits = wholeSize - leadingZeros;
  // Check the exponent before shifting the decimal point. Accumulate at most
  // the 19 significant integer digits that can fit in a BIGINT.
  using Limits = std::numeric_limits<int64_t>;
  if (exponent <= -wholeDigits) {
    out = 0;
    return true;
  }
  if (exponent > Limits::digits10 + 1 - wholeDigits) {
    return false;
  }
  const auto integerDigits = wholeDigits + exponent;
  auto position = firstNonZero;
  int128_t integral = 0;
  for (int64_t i = 0; i < integerDigits; ++i, ++position) {
    if (position == decimalPoint) {
      ++position;
    }
    integral = integral * 10 +
        (position < significand.size() ? significand[position] - '0' : 0);
  }
  if (negative) {
    integral = -integral;
  }
  if (integral < Limits::min() || integral > Limits::max()) {
    return false;
  }
  // Check the original value at either boundary before discarding fractions.
  if (integral == Limits::min() || integral == Limits::max()) {
    const auto lastNonZero = significand.find_last_not_of("0.");
    const int64_t lastDigit = lastNonZero - (decimalPoint < lastNonZero);
    if (lastDigit >= leadingZeros + integerDigits) {
      return false;
    }
  }
  out = static_cast<int64_t>(integral);
  return true;
}

inline bool validateSkippedValue(JSONValue& value, ParseError& error) {
  // Bound our recursion even when On-Demand skips its depth checks.
  if (value.current_depth() >=
      static_cast<int32_t>(simdjson::DEFAULT_MAX_DEPTH)) {
    return error.fail(simdjson::DEPTH_ERROR);
  }

  using JsonType = simdjson::ondemand::json_type;
  JsonType type;
  VELOX_SJ_ASSIGN(type, value.type(), error);
  switch (type) {
    case JsonType::object: {
      JSONRow object;
      VELOX_SJ_ASSIGN(object, value.get_object(), error);
      for (auto field : object) {
        if (const auto code = field.unescaped_key(true).error(); code) {
          return error.fail(code);
        }
        JSONValue child;
        VELOX_SJ_ASSIGN(child, field.value(), error);
        if (!validateSkippedValue(child, error)) {
          return false;
        }
      }
      return true;
    }
    case JsonType::array: {
      JSONArray array;
      VELOX_SJ_ASSIGN(array, value.get_array(), error);
      for (auto element : array) {
        JSONValue child;
        VELOX_SJ_ASSIGN(child, std::move(element), error);
        if (!validateSkippedValue(child, error)) {
          return false;
        }
      }
      return true;
    }
    case JsonType::string: {
      std::string_view text;
      return take(value.get_string(true), text, error);
    }
    case JsonType::number: {
      std::string_view text;
      return readJsonNumber(value, text, error);
    }
    case JsonType::boolean: {
      bool boolean;
      return take(value.get_bool(), boolean, error);
    }
    case JsonType::null: {
      bool isNull;
      return take(value.is_null(), isNull, error) &&
          (isNull || error.fail(simdjson::TAPE_ERROR));
    }
  }
  return error.fail(simdjson::TAPE_ERROR);
}

inline bool failFieldRead(
    JSONValue& value,
    simdjson::error_code code,
    ParseError& error) {
  if (error.ignoreConversionErrors) {
    // These failures leave the value unread. Validate its syntax before
    // treating the failure as a type or range mismatch.
    switch (code) {
      case simdjson::INCORRECT_TYPE:
      case simdjson::NUMBER_ERROR:
      case simdjson::NUMBER_OUT_OF_RANGE:
      case simdjson::BIGINT_ERROR:
        return validateSkippedValue(value, error) && error.failConversion(code);
      default:
        break;
    }
  }
  return error.fail(code);
}

template <typename T>
FOLLY_ALWAYS_INLINE bool takeFieldValue(
    simdjson::simdjson_result<T> result,
    JSONValue& value,
    T& out,
    ParseError& error) {
  if (const auto code = result.error(); FOLLY_UNLIKELY(code)) {
    return failFieldRead(value, code, error);
  }
  out = std::move(result).value_unsafe();
  return true;
}

enum class FieldDispatch : uint8_t {
  kBool,
  kTinyInt,
  kSmallInt,
  kInteger,
  kBigInt,
  kReal,
  kDouble,
  kVarchar,
  kComplex,
};

FOLLY_ALWAYS_INLINE FieldDispatch classifyField(const TypePtr& type) {
  switch (type->kind()) {
    case TypeKind::BOOLEAN:
      return FieldDispatch::kBool;
    case TypeKind::TINYINT:
      return FieldDispatch::kTinyInt;
    case TypeKind::SMALLINT:
      return FieldDispatch::kSmallInt;
    case TypeKind::INTEGER:
      return type->isDate() ? FieldDispatch::kComplex : FieldDispatch::kInteger;
    case TypeKind::BIGINT:
      return type->isShortDecimal() ? FieldDispatch::kComplex
                                    : FieldDispatch::kBigInt;
    case TypeKind::REAL:
      return FieldDispatch::kReal;
    case TypeKind::DOUBLE:
      return FieldDispatch::kDouble;
    case TypeKind::VARCHAR:
      return FieldDispatch::kVarchar;
    default:
      return FieldDispatch::kComplex;
  }
}

template <typename T>
FOLLY_NOINLINE bool writeNumberFallback(
    simdjson::error_code code,
    JSONValue& value,
    size_t index,
    VectorPtr& vec,
    ParseError& error) {
  // Native number getters leave the token unread on failure.
  simdjson::ondemand::json_type type;
  VELOX_SJ_ASSIGN(type, value.type(), error);
  if (type == simdjson::ondemand::json_type::null) {
    bool isNull;
    VELOX_SJ_ASSIGN(isNull, value.is_null(), error);
    if (!isNull) {
      return error.fail(simdjson::TAPE_ERROR);
    }
    vec->setNull(index, true);
    return true;
  }
  if (type == simdjson::ondemand::json_type::string) {
    std::string_view text;
    VELOX_SJ_ASSIGN(text, value.get_string(), error);
    if constexpr (std::is_same_v<T, bool>) {
      vec->asFlatVector<T>()->set(
          index, functions::flinksql::castStringToBoolean(text));
    } else {
      T out;
      const bool valid = [&]() {
        if constexpr (std::is_integral_v<T>) {
          return functions::flinksql::castStringToInteger(text, out);
        } else {
          return functions::flinksql::castStringToFloatingPoint(text, out);
        }
      }();
      if (!valid) {
        return error.failConversionFmt(
            "Invalid or out of range JSON number '{}'", text);
      }
      vec->asFlatVector<T>()->set(index, out);
    }
    return true;
  }
  if constexpr (std::is_same_v<T, bool>) {
    if (type == simdjson::ondemand::json_type::number) {
      std::string_view text;
      if (!readJsonNumber(value, text, error)) {
        return false;
      }
      vec->asFlatVector<bool>()->set(
          index, functions::flinksql::castStringToBoolean(text));
      return true;
    }
    if (type == simdjson::ondemand::json_type::array ||
        type == simdjson::ondemand::json_type::object) {
      if (!validateSkippedValue(value, error)) {
        return false;
      }
      // Jackson JsonNode.asText() is empty for container nodes.
      vec->asFlatVector<bool>()->set(index, false);
      return true;
    }
  }
  if constexpr (std::is_integral_v<T> && !std::is_same_v<T, bool>) {
    if (type == simdjson::ondemand::json_type::number) {
      std::string_view text;
      if (!readJsonNumber(value, text, error)) {
        return false;
      }
      T converted;
      if constexpr (std::is_same_v<T, int8_t> || std::is_same_v<T, int16_t>) {
        // Flink parses TINYINT and SMALLINT from the literal text.
        if (!functions::flinksql::castStringToInteger(text, converted)) {
          return error.failConversionFmt(
              "Invalid or out of range JSON integer '{}'", text);
        }
      } else if constexpr (std::is_same_v<T, int64_t>) {
        if (!parseJsonBigInt(text, converted)) {
          return error.failConversion(simdjson::NUMBER_OUT_OF_RANGE);
        }
      } else {
        // Flink truncates fractional values toward zero for INTEGER.
        double number;
        if (!functions::flinksql::castStringToFloatingPoint(text, number) ||
            !std::isfinite(number)) {
          return error.failConversion(simdjson::NUMBER_OUT_OF_RANGE);
        }
        if (number > static_cast<double>(std::numeric_limits<T>::max()) ||
            number < static_cast<double>(std::numeric_limits<T>::min())) {
          return error.failConversionFmt(
              "JSON number {} is out of range", number);
        }
        converted = static_cast<T>(number);
      }
      vec->asFlatVector<T>()->set(index, converted);
      return true;
    }
  }
  if constexpr (std::is_floating_point_v<T>) {
    if (type == simdjson::ondemand::json_type::number) {
      std::string_view text;
      if (!readJsonNumber(value, text, error)) {
        return false;
      }
      // Java's floating point parser returns infinity for a valid literal
      // whose magnitude exceeds the target type's finite range.
      T out;
      if (functions::flinksql::castStringToFloatingPoint(text, out)) {
        vec->asFlatVector<T>()->set(index, out);
        return true;
      }
      return error.failConversionFmt(
          "Invalid or out of range JSON number '{}'", text);
    }
  }
  return failFieldRead(value, code, error);
}

template <typename T>
FOLLY_ALWAYS_INLINE bool writeNumber(
    JSONValue& e,
    size_t index,
    VectorPtr& vec,
    ParseError& error) {
  auto native = [&]() {
    if constexpr (std::is_same_v<T, bool>) {
      return e.get_bool();
    } else if constexpr (std::is_integral_v<T>) {
      return e.get_int64();
    } else {
      return e.get_double();
    }
  }();
  if (const auto code = native.error(); FOLLY_UNLIKELY(code)) {
    return writeNumberFallback<T>(code, e, index, vec, error);
  }
  const auto number = std::move(native).value_unsafe();
  if constexpr (std::is_integral_v<T> && !std::is_same_v<T, bool>) {
    if (FOLLY_UNLIKELY(
            number < std::numeric_limits<T>::min() ||
            number > std::numeric_limits<T>::max())) {
      return error.failConversionFmt("JSON number {} is out of range", number);
    }
  }
  vec->asFlatVector<T>()->set(index, static_cast<T>(number));
  return true;
}

bool writeJsonContainer(
    JSONValue& value,
    vector_size_t index,
    FlatVector<StringView>& vector,
    ParseError& error);

/// Use Flink-style scalar coercion and compact JSON text for containers.
inline bool writeVarchar(
    JSONValue& value,
    size_t index,
    VectorPtr& vec,
    ParseError& error) {
  simdjson::ondemand::json_type type;
  VELOX_SJ_ASSIGN(type, value.type(), error);
  std::string_view text;
  switch (type) {
    case simdjson::ondemand::json_type::null: {
      bool isNull;
      VELOX_SJ_ASSIGN(isNull, value.is_null(), error);
      if (!isNull) {
        return error.fail(simdjson::TAPE_ERROR);
      }
      vec->setNull(index, true);
      return true;
    }
    case simdjson::ondemand::json_type::string:
      VELOX_SJ_ASSIGN(text, value.get_string(), error);
      break;
    case simdjson::ondemand::json_type::boolean: {
      bool boolean;
      VELOX_SJ_ASSIGN(boolean, value.get_bool(), error);
      text = boolean ? std::string_view("true") : std::string_view("false");
      break;
    }
    case simdjson::ondemand::json_type::number:
      if (!readJsonNumber(value, text, error)) {
        return false;
      }
      break;
    case simdjson::ondemand::json_type::array:
    case simdjson::ondemand::json_type::object: {
      return writeJsonContainer(
          value, index, *vec->asFlatVector<StringView>(), error);
    }
  }
  error.writeString(*vec->asFlatVector<StringView>(), index, StringView(text));
  return true;
}

FOLLY_ALWAYS_INLINE bool writeScalar(
    FieldDispatch dispatch,
    JSONValue& e,
    size_t index,
    VectorPtr& vec,
    ParseError& error) {
  switch (dispatch) {
    case FieldDispatch::kBool:
      return writeNumber<bool>(e, index, vec, error);
    case FieldDispatch::kTinyInt:
      return writeNumber<int8_t>(e, index, vec, error);
    case FieldDispatch::kSmallInt:
      return writeNumber<int16_t>(e, index, vec, error);
    case FieldDispatch::kInteger:
      return writeNumber<int32_t>(e, index, vec, error);
    case FieldDispatch::kBigInt:
      return writeNumber<int64_t>(e, index, vec, error);
    case FieldDispatch::kReal:
      return writeNumber<float>(e, index, vec, error);
    case FieldDispatch::kDouble:
      return writeNumber<double>(e, index, vec, error);
    case FieldDispatch::kVarchar:
      return writeVarchar(e, index, vec, error);
    case FieldDispatch::kComplex:
      break;
  }
  return error.fail("Unsupported scalar JSON dispatch");
}

} // namespace detail

/// Typed JSON field deserializers for simdjson ondemand.
/// Must not throw while an ondemand document/value/iterator is live; failures
/// return false and fill ParseError. The record deserializer throws only after
/// ondemand objects are destroyed.
struct StreamJSONDeserializer {
 public:
  virtual ~StreamJSONDeserializer() = default;

  static const std::shared_ptr<StreamJSONDeserializer> create(
      const TypePtr& type);

  virtual bool deserialize(
      JSONValue& e,
      size_t index,
      VectorPtr& vec,
      ParseError& error) = 0;
};

namespace detail {

FOLLY_ALWAYS_INLINE bool writeValue(
    FieldDispatch dispatch,
    JSONValue& e,
    size_t index,
    VectorPtr& vec,
    const std::shared_ptr<StreamJSONDeserializer>& complex,
    ParseError& error) {
  const auto mark = error.appendedVectors.size();
  bool written;
  if (FOLLY_LIKELY(dispatch != FieldDispatch::kComplex)) {
    written = writeScalar(dispatch, e, index, vec, error);
  } else {
    bool isNull;
    VELOX_SJ_ASSIGN(isNull, e.is_null(), error);
    if (isNull) {
      vec->setNull(index, true);
      return true;
    }
    written = complex->deserialize(e, index, vec, error);
  }
  // Successful writes update the null flag in their destination vector.
  if (FOLLY_LIKELY(written)) {
    return true;
  }
  if (!error.ignoreConversionErrors || !error.conversionFailure) {
    return false;
  }
  error.rollbackAppends(mark);
  error.clear();
  vec->setNull(index, true);
  return true;
}


} // namespace detail

struct StreamStringDeserializer : public StreamJSONDeserializer {
 public:
  bool deserialize(
      JSONValue& e,
      size_t index,
      VectorPtr& vec,
      ParseError& error) override {
    return detail::writeVarchar(e, index, vec, error);
  }
};

struct StreamTimestampDeserializer : public StreamJSONDeserializer {
 public:
  bool deserialize(
      JSONValue& e,
      size_t index,
      VectorPtr& vec,
      ParseError& error) override {
    std::string_view s;
    if (!detail::takeFieldValue(e.get_string(), e, s, error)) {
      return false;
    }
    const auto result = util::fromTimestampString(
        s.data(), s.size(), util::TimestampParseMode::kLegacyCast);
    if (!result.hasValue()) {
      return error.failConversionFmt(
          "error while parse timestamp: {}", result.error().message());
    }
    vec->asFlatVector<Timestamp>()->set(index, result.value());
    return true;
  }
};

struct StreamRowDeserializer : public StreamJSONDeserializer {
 public:
  static constexpr size_t kLinearLookupThreshold = 8;

  StreamRowDeserializer(
      const std::vector<std::string>& fieldNames,
      const std::vector<TypePtr>& fieldTypes,
      const std::vector<std::shared_ptr<StreamJSONDeserializer>>& deserializers)
      : fieldNames_(fieldNames),
        fieldTypes_(fieldTypes),
        deserializers_(deserializers),
        useMap_(fieldNames.size() > kLinearLookupThreshold) {
    dispatches_.reserve(fieldTypes_.size());
    for (const auto& fieldType : fieldTypes_) {
      dispatches_.push_back(detail::classifyField(fieldType));
    }
    seen_.resize(fieldNames_.size(), 0);
    if (useMap_) {
      fieldIndices_.reserve(fieldNames_.size());
      for (size_t i = 0; i < fieldNames_.size(); ++i) {
        fieldIndices_.emplace(fieldNames_[i], i);
      }
    }
  }

  bool deserialize(
      JSONValue& e,
      size_t index,
      VectorPtr& vec,
      ParseError& error) override {
    auto* rowVector = static_cast<RowVector*>(vec.get());
    std::vector<VectorPtr>& rowFields = rowVector->children();
    JSONRow row;
    if (!detail::takeFieldValue(e.get_object(), e, row, error)) {
      return false;
    }
    std::fill(seen_.begin(), seen_.end(), 0);
    for (auto field : row) {
      std::string_view key;
      VELOX_SJ_ASSIGN(key, field.unescaped_key(true), error);
      JSONValue v;
      VELOX_SJ_ASSIGN(v, field.value(), error);
      size_t i = 0;
      if (!findField(key, i)) {
        if (FOLLY_UNLIKELY(!detail::validateSkippedValue(v, error))) {
          return false;
        }
        continue;
      }
      seen_[i] = 1;
      if (!detail::writeValue(
              dispatches_[i],
              v,
              index,
              rowFields[i],
              deserializers_[i],
              error)) {
        return false;
      }
    }
    for (size_t i = 0; i < seen_.size(); ++i) {
      if (!seen_[i]) {
        rowFields[i]->setNull(index, true);
      }
    }
    if (rowVector->isNullAt(index)) {
      rowVector->setNull(index, false);
    }
    return true;
  }

 private:
  FOLLY_ALWAYS_INLINE bool findField(std::string_view key, size_t& index) const {
    if (FOLLY_LIKELY(!useMap_)) {
      for (size_t i = 0; i < fieldNames_.size(); ++i) {
        if (fieldNames_[i] == key) {
          index = i;
          return true;
        }
      }
      return false;
    }
    const auto it = fieldIndices_.find(key);
    if (it == fieldIndices_.end()) {
      return false;
    }
    index = it->second;
    return true;
  }

  std::vector<std::string> fieldNames_;
  std::vector<TypePtr> fieldTypes_;
  std::vector<std::shared_ptr<StreamJSONDeserializer>> deserializers_;
  std::vector<detail::FieldDispatch> dispatches_;
  folly::F14FastMap<std::string_view, size_t> fieldIndices_;
  folly::small_vector<uint8_t, 32> seen_;
  bool useMap_{false};
};

template <typename T>
struct StreamNumberDeserializer : StreamJSONDeserializer {
  bool deserialize(
      JSONValue& e,
      size_t index,
      VectorPtr& vec,
      ParseError& error) override {
    return detail::writeNumber<T>(e, index, vec, error);
  }
};

template <typename T>
struct StreamDecimalDeserializer : StreamJSONDeserializer {
  explicit StreamDecimalDeserializer(const TypePtr& type) {
    std::tie(precision_, scale_) = getDecimalPrecisionScale(*type);
  }

  bool deserialize(
      JSONValue& e,
      size_t index,
      VectorPtr& vec,
      ParseError& error) override {
    std::string_view text;
    simdjson::ondemand::json_type type;
    if (!detail::take(e.type(), type, error)) {
      return false;
    }
    if (type == simdjson::ondemand::json_type::string) {
      if (!detail::take(e.get_string(), text, error)) {
        return false;
      }
    } else if (type != simdjson::ondemand::json_type::number) {
      return detail::failFieldRead(e, simdjson::INCORRECT_TYPE, error);
    } else if (!detail::readJsonNumber(e, text, error)) {
      return false;
    }
    std::optional<T> unscaled;
    const auto status = functions::flinksql::castStringToDecimal(
        text, precision_, scale_, unscaled);
    if (!status.ok()) {
      return error.failConversionFmt(
          "Invalid JSON decimal '{}': {}", text, status.message());
    }
    if (unscaled.has_value()) {
      vec->asFlatVector<T>()->set(index, *unscaled);
    } else {
      vec->setNull(index, true);
    }
    return true;
  }

 private:
  uint8_t precision_;
  uint8_t scale_;
};

struct StreamBinaryDeserializer : StreamJSONDeserializer {
  bool deserialize(
      JSONValue& e,
      size_t index,
      VectorPtr& vec,
      ParseError& error) override {
    std::string_view encoded;
    if (!detail::takeFieldValue(e.get_string(), e, encoded, error)) {
      return false;
    }
    try {
      std::string bytes = folly::base64Decode(encoded);
      error.writeString(
          *vec->asFlatVector<StringView>(), index, StringView(bytes));
      return true;
    } catch (const folly::base64_decode_error& ex) {
      return error.failConversionFmt("Invalid JSON binary: {}", ex.what());
    }
  }
};

struct StreamDateDeserializer : StreamJSONDeserializer {
  bool deserialize(
      JSONValue& e,
      size_t index,
      VectorPtr& vec,
      ParseError& error) override {
    std::string_view text;
    if (!detail::takeFieldValue(e.get_string(), e, text, error)) {
      return false;
    }
    const auto result = functions::flinksql::castStringToDate(text);
    if (!result.hasValue()) {
      return error.failConversionFmt(
          "Invalid JSON date '{}': {}", text, result.error().message());
    }
    vec->asFlatVector<int32_t>()->set(index, result.value());
    return true;
  }
};

struct StreamArrayDeserializer : StreamJSONDeserializer {
  StreamArrayDeserializer(
      TypePtr elementType,
      std::shared_ptr<StreamJSONDeserializer> elementDeserializer)
      : elementType_(std::move(elementType)),
        elementDispatch_(detail::classifyField(elementType_)),
        elementDeserializer_(std::move(elementDeserializer)) {}

  bool deserialize(
      JSONValue& e,
      size_t index,
      VectorPtr& vec,
      ParseError& error) override {
    auto* array = static_cast<ArrayVector*>(vec.get());
    auto& elements = array->elements();
    const auto offset = elements->size();
    JSONArray jsonArray;
    if (!detail::takeFieldValue(e.get_array(), e, jsonArray, error)) {
      return false;
    }
    size_t elementCount = 0;
    VELOX_SJ_ASSIGN(elementCount, jsonArray.count_elements(), error);
    error.recordAppend(*elements);
    elements->resize(offset + static_cast<vector_size_t>(elementCount));
    vector_size_t count = 0;
    for (auto result : jsonArray) {
      JSONValue element;
      if (!detail::take(result, element, error) ||
          !detail::writeValue(
              elementDispatch_,
              element,
              offset + count,
              elements,
              elementDeserializer_,
              error)) {
        if (!error.ignoreConversionErrors) {
          elements->resize(offset);
        }
        return false;
      }
      ++count;
    }
    VELOX_DCHECK_EQ(count, static_cast<vector_size_t>(elementCount));
    array->setOffsetAndSize(index, offset, count);
    array->setNull(index, false);
    return true;
  }

 private:
  TypePtr elementType_;
  detail::FieldDispatch elementDispatch_;
  std::shared_ptr<StreamJSONDeserializer> elementDeserializer_;
};

struct StreamMapDeserializer : StreamJSONDeserializer {
  StreamMapDeserializer(
      TypePtr keyType,
      TypePtr valueType,
      std::shared_ptr<StreamJSONDeserializer> valueDeserializer)
      : keyType_(std::move(keyType)),
        valueDispatch_(detail::classifyField(valueType)),
        valueDeserializer_(std::move(valueDeserializer)) {
    switch (keyType_->kind()) {
      case TypeKind::BOOLEAN:
      case TypeKind::TINYINT:
      case TypeKind::SMALLINT:
      case TypeKind::INTEGER:
      case TypeKind::BIGINT:
      case TypeKind::REAL:
      case TypeKind::DOUBLE:
      case TypeKind::VARCHAR:
      case TypeKind::VARBINARY:
      case TypeKind::TIMESTAMP:
        break;
      case TypeKind::HUGEINT:
        VELOX_USER_CHECK(
            keyType_->isLongDecimal(),
            "Unsupported JSON map key: {}",
            keyType_);
        break;
      default:
        VELOX_USER_FAIL("Unsupported JSON map key: {}", keyType_);
    }
  }

  bool deserialize(
      JSONValue& e,
      size_t index,
      VectorPtr& vec,
      ParseError& error) override {
    auto* map = static_cast<MapVector*>(vec.get());
    auto& keys = map->mapKeys();
    auto& values = map->mapValues();
    const auto offset = keys->size();
    JSONRow jsonObject;
    if (!detail::takeFieldValue(e.get_object(), e, jsonObject, error)) {
      return false;
    }
    size_t fieldCount = 0;
    VELOX_SJ_ASSIGN(fieldCount, jsonObject.count_fields(), error);
    const auto mark = error.appendedVectors.size();
    error.recordAppend(*keys);
    error.recordAppend(*values);
    keys->resize(offset + static_cast<vector_size_t>(fieldCount));
    values->resize(offset + static_cast<vector_size_t>(fieldCount));
    const auto rollback = [&]() {
      if (!error.ignoreConversionErrors) {
        keys->resize(offset);
        values->resize(offset);
      }
      return false;
    };
    vector_size_t count = 0;
    bool invalidKey = false;
    folly::F14FastMap<uint64_t, folly::small_vector<vector_size_t, 4>> keyIndices;
    for (auto field : jsonObject) {
      std::string_view key;
      JSONValue value;
      if (!detail::take(field.unescaped_key(true), key, error) ||
          !detail::take(field.value(), value, error)) {
        return rollback();
      }
      const auto candidate = offset + count;
      if (invalidKey || !writeKey(key, candidate, keys, error)) {
        if (!invalidKey) {
          if (!error.ignoreConversionErrors || !error.conversionFailure) {
            return rollback();
          }
          // Velox also supports typed map keys. A failed key cannot be null,
          // so null the map after checking the remaining entries for bad JSON.
          invalidKey = true;
          error.clear();
        }
        if (!detail::validateSkippedValue(value, error)) {
          return rollback();
        }
        continue;
      }
      const auto hash = keys->hashValueAt(candidate);
      auto valueIndex = candidate;
      auto& bucket = keyIndices[hash];
      for (auto existing : bucket) {
        if (keys->equalValueAt(keys.get(), candidate, existing)) {
          valueIndex = existing;
          break;
        }
      }
      if (valueIndex == candidate) {
        bucket.push_back(candidate);
        ++count;
      }
      if (!detail::writeValue(
              valueDispatch_,
              value,
              valueIndex,
              values,
              valueDeserializer_,
              error)) {
        return rollback();
      }
    }
    if (invalidKey) {
      error.rollbackAppends(mark);
      count = 0;
    } else {
      keys->resize(offset + count);
      values->resize(offset + count);
    }
    map->setOffsetAndSize(index, offset, count);
    map->setNull(index, invalidKey);
    return true;
  }

 private:
  template <typename T>
  static bool parseNumber(
      std::string_view text,
      T& value,
      ParseError& error) {
    const auto [end, ec] =
        std::from_chars(text.data(), text.data() + text.size(), value);
    if (ec != std::errc{} || end != text.data() + text.size()) {
      return error.failConversionFmt("Invalid JSON map key '{}'", text);
    }
    return true;
  }

  template <typename T>
  static bool writeDecimalKey(
      std::string_view text,
      vector_size_t index,
      VectorPtr& keys,
      const TypePtr& type,
      ParseError& error) {
    const auto [precision, scale] = getDecimalPrecisionScale(*type);
    std::optional<T> unscaled;
    const auto status =
        functions::flinksql::castStringToDecimal(text, precision, scale, unscaled);
    if (!status.ok()) {
      return error.failConversionFmt(
          "Invalid JSON map key '{}': {}", text, status.message());
    }
    // Unlike values, map keys cannot be null after a precision overflow.
    if (!unscaled.has_value()) {
      return error.failConversionFmt("JSON map key '{}' is out of range", text);
    }
    keys->asFlatVector<T>()->set(index, *unscaled);
    return true;
  }

  bool writeKey(
      std::string_view key,
      vector_size_t index,
      VectorPtr& keys,
      ParseError& error) const {
    switch (keyType_->kind()) {
      case TypeKind::BOOLEAN:
        if (key != "true" && key != "false") {
          return error.failConversionFmt("Invalid JSON map key '{}'", key);
        }
        keys->asFlatVector<bool>()->set(index, key == "true");
        return true;
      case TypeKind::TINYINT:
      case TypeKind::SMALLINT:
      case TypeKind::INTEGER:
      case TypeKind::BIGINT: {
        if (keyType_->isDate()) {
          const auto result = functions::flinksql::castStringToDate(key);
          if (!result.hasValue()) {
            return error.failConversionFmt("Invalid JSON map key '{}'", key);
          }
          keys->asFlatVector<int32_t>()->set(index, result.value());
        } else if (keyType_->isShortDecimal()) {
          return writeDecimalKey<int64_t>(key, index, keys, keyType_, error);
        } else {
          int64_t number = 0;
          if (!parseNumber(key, number, error)) {
            return false;
          }
          switch (keyType_->kind()) {
            case TypeKind::TINYINT:
              if (number < std::numeric_limits<int8_t>::min() ||
                  number > std::numeric_limits<int8_t>::max()) {
                return error.failConversionFmt(
                    "JSON map key '{}' is out of range", key);
              }
              keys->asFlatVector<int8_t>()->set(index, number);
              break;
            case TypeKind::SMALLINT:
              if (number < std::numeric_limits<int16_t>::min() ||
                  number > std::numeric_limits<int16_t>::max()) {
                return error.failConversionFmt(
                    "JSON map key '{}' is out of range", key);
              }
              keys->asFlatVector<int16_t>()->set(index, number);
              break;
            case TypeKind::INTEGER:
              if (number < std::numeric_limits<int32_t>::min() ||
                  number > std::numeric_limits<int32_t>::max()) {
                return error.failConversionFmt(
                    "JSON map key '{}' is out of range", key);
              }
              keys->asFlatVector<int32_t>()->set(index, number);
              break;
            default:
              keys->asFlatVector<int64_t>()->set(index, number);
          }
        }
        return true;
      }
      case TypeKind::REAL: {
        float value = 0;
        if (!parseNumber(key, value, error)) {
          return false;
        }
        keys->asFlatVector<float>()->set(index, value);
        return true;
      }
      case TypeKind::DOUBLE: {
        double value = 0;
        if (!parseNumber(key, value, error)) {
          return false;
        }
        keys->asFlatVector<double>()->set(index, value);
        return true;
      }
      case TypeKind::VARCHAR:
        error.writeString(
            *keys->asFlatVector<StringView>(), index, StringView(key));
        return true;
      case TypeKind::VARBINARY: {
        try {
          const auto bytes = folly::base64Decode(key);
          error.writeString(
              *keys->asFlatVector<StringView>(), index, StringView(bytes));
          return true;
        } catch (const folly::base64_decode_error& ex) {
          return error.failConversionFmt(
              "Invalid JSON map key '{}': {}", key, ex.what());
        }
      }
      case TypeKind::TIMESTAMP: {
        const auto result = util::fromTimestampString(
            key.data(), key.size(), util::TimestampParseMode::kLegacyCast);
        if (!result.hasValue()) {
          return error.failConversionFmt("Invalid JSON map key '{}'", key);
        }
        keys->asFlatVector<Timestamp>()->set(index, result.value());
        return true;
      }
      case TypeKind::HUGEINT:
        return writeDecimalKey<int128_t>(key, index, keys, keyType_, error);
      default:
        return error.fail("Unsupported JSON map key type");
    }
  }

  TypePtr keyType_;
  detail::FieldDispatch valueDispatch_;
  std::shared_ptr<StreamJSONDeserializer> valueDeserializer_;
};

/// JSON record deserializer using simdjson ondemand. Parse failures throw only
/// after ondemand objects are destroyed, unless ignoreParseErrors is set.
/// Rejects trailing JSON after the root value. Uses Flink SQL cast rules for
/// string forms of numbers, dates, and decimals.
class StreamJSONRecordDeserializer : public RecordDeserializer {
 public:
  StreamJSONRecordDeserializer(
      const RowTypePtr& outputType,
      memory::MemoryPool* memoryPool,
      bool ignoreParseErrors = false)
      : RecordDeserializer(outputType, memoryPool, ignoreParseErrors),
        deserializer_(std::static_pointer_cast<StreamRowDeserializer>(
            StreamJSONDeserializer::create(outputType))),
        parser_(std::make_shared<simdjson::ondemand::parser>()),
        parseError_(ignoreParseErrors) {
    VELOX_CHECK_NOT_NULL(
        deserializer_,
        "Stream JSON deserializer expects ROW output type, got {}",
        outputType->toString());
  }

  // Keep base 4-arg deserialize visible; otherwise the 3-arg override hides it
  // for calls on the concrete StreamJSONRecordDeserializer type.
  using RecordDeserializer::deserialize;

  bool deserialize(
      const std::string& message,
      const size_t index,
      VectorPtr& vec) override;

 private:
  bool deserializeImpl(
      const std::string& message,
      size_t index,
      VectorPtr& vec);

  void ensureJsonBuffer(size_t messageSize);

  std::shared_ptr<StreamRowDeserializer> deserializer_;
  std::shared_ptr<simdjson::ondemand::parser> parser_;
  BufferPtr jsonBuffer_;
  ParseError parseError_;
};

} // namespace facebook::velox::connector::format
