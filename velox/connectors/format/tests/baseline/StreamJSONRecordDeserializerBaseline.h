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

#include <folly/Likely.h>
#include <folly/base64.h>
#include <folly/container/F14Map.h>
#include <folly/small_vector.h>
#include <charconv>
#include <limits>
#include <tuple>
#include <type_traits>
#include <typeinfo>
#include <fmt/format.h>
#include "simdjson.h"
#include "velox/expression/CastExpr.h"
#include "velox/type/StringView.h"
#include "velox/type/Timestamp.h"
#include "velox/type/TimestampConversion.h"
#include "velox/type/Type.h"

namespace facebook::velox::connector::format::baseline {

using facebook::velox::connector::format::RecordDeserializer;

using JSONDoc = simdjson::ondemand::document;
using JSONValue = simdjson::ondemand::value;
using JSONRow = simdjson::ondemand::object;
using JSONArray = simdjson::ondemand::array;

struct StreamJSONDeserializerBaseline;

/// Lightweight parse error for the ondemand success path: store error_code
/// only; materialize messages at the outer boundary after document destroy.
struct ParseError {
  simdjson::error_code ec{simdjson::SUCCESS};
  bool failed{false};
  // Filled only on non-simdjson failures; success path never touches it.
  std::string message;

  FOLLY_ALWAYS_INLINE bool ok() const noexcept {
    return !failed;
  }

  FOLLY_ALWAYS_INLINE void clear() {
    ec = simdjson::SUCCESS;
    failed = false;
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

  template <typename... A>
  FOLLY_ALWAYS_INLINE bool failFmt(fmt::format_string<A...> f, A&&... a) {
    if (FOLLY_LIKELY(!failed)) {
      failed = true;
      message = fmt::format(f, std::forward<A>(a)...);
    }
    return false;
  }

  std::string toString() const {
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
FOLLY_ALWAYS_INLINE bool writeInt(
    JSONValue& e,
    size_t index,
    VectorPtr& vec,
    ParseError& error) {
  int64_t number = 0;
  if (!take(e.get_int64(), number, error)) {
    return false;
  }
  if constexpr (!std::is_same_v<T, int64_t>) {
    if (FOLLY_UNLIKELY(
            number < std::numeric_limits<T>::min() ||
            number > std::numeric_limits<T>::max())) {
      return error.failFmt("JSON number {} is out of range", number);
    }
  }
  vec->asFlatVector<T>()->set(index, static_cast<T>(number));
  return true;
}

FOLLY_ALWAYS_INLINE bool writeScalar(
    FieldDispatch dispatch,
    JSONValue& e,
    size_t index,
    VectorPtr& vec,
    ParseError& error) {
  switch (dispatch) {
    case FieldDispatch::kBool: {
      bool value = false;
      if (!take(e.get_bool(), value, error)) {
        return false;
      }
      vec->asFlatVector<bool>()->set(index, value);
      return true;
    }
    case FieldDispatch::kTinyInt:
      return writeInt<int8_t>(e, index, vec, error);
    case FieldDispatch::kSmallInt:
      return writeInt<int16_t>(e, index, vec, error);
    case FieldDispatch::kInteger:
      return writeInt<int32_t>(e, index, vec, error);
    case FieldDispatch::kBigInt:
      return writeInt<int64_t>(e, index, vec, error);
    case FieldDispatch::kReal: {
      double value = 0;
      if (!take(e.get_double(), value, error)) {
        return false;
      }
      vec->asFlatVector<float>()->set(index, static_cast<float>(value));
      return true;
    }
    case FieldDispatch::kDouble: {
      double value = 0;
      if (!take(e.get_double(), value, error)) {
        return false;
      }
      vec->asFlatVector<double>()->set(index, value);
      return true;
    }
    case FieldDispatch::kVarchar: {
      std::string_view s;
      if (!take(e.get_string(), s, error)) {
        return false;
      }
      vec->asFlatVector<StringView>()->set(
          index, StringView(s.data(), s.size()));
      return true;
    }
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
struct StreamJSONDeserializerBaseline {
 public:
  virtual ~StreamJSONDeserializerBaseline() = default;

  static const std::shared_ptr<StreamJSONDeserializerBaseline> create(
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
    const std::shared_ptr<StreamJSONDeserializerBaseline>& complex,
    ParseError& error) {
  if (FOLLY_LIKELY(dispatch != FieldDispatch::kComplex)) {
    return writeScalar(dispatch, e, index, vec, error);
  }
  return complex->deserialize(e, index, vec, error);
}


} // namespace detail

struct StreamStringDeserializerBaseline : public StreamJSONDeserializerBaseline {
 public:
  bool deserialize(
      JSONValue& e,
      size_t index,
      VectorPtr& vec,
      ParseError& error) override {
    std::string_view s;
    if (!detail::take(e.get_string(), s, error)) {
      return false;
    }
    vec->asFlatVector<StringView>()->set(index, StringView(s.data(), s.size()));
    return true;
  }
};

struct StreamTimestampDeserializerBaseline : public StreamJSONDeserializerBaseline {
 public:
  bool deserialize(
      JSONValue& e,
      size_t index,
      VectorPtr& vec,
      ParseError& error) override {
    std::string_view s;
    if (!detail::take(e.get_string(), s, error)) {
      return false;
    }
    const auto result = util::fromTimestampString(
        s.data(), s.size(), util::TimestampParseMode::kLegacyCast);
    if (!result.hasValue()) {
      return error.failFmt(
              "error while parse timestamp: {}", result.error().message());
    }
    vec->asFlatVector<Timestamp>()->set(index, result.value());
    return true;
  }
};

struct StreamRowDeserializerBaseline : public StreamJSONDeserializerBaseline {
 public:
  static constexpr size_t kLinearLookupThreshold = 8;

  StreamRowDeserializerBaseline(
      const std::vector<std::string>& fieldNames,
      const std::vector<TypePtr>& fieldTypes,
      const std::vector<std::shared_ptr<StreamJSONDeserializerBaseline>>& deserializers)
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
    VELOX_SJ_ASSIGN(row, e.get_object(), error);
    std::fill(seen_.begin(), seen_.end(), 0);
    for (auto field : row) {
      std::string_view key;
      VELOX_SJ_ASSIGN(key, field.unescaped_key(true), error);
      size_t i = 0;
      if (!findField(key, i)) {
        continue;
      }
      seen_[i] = 1;
      JSONValue v;
      VELOX_SJ_ASSIGN(v, field.value(), error);
      simdjson::ondemand::json_type jsonType;
      VELOX_SJ_ASSIGN(jsonType, v.type(), error);
      if (jsonType == simdjson::ondemand::json_type::null) {
        rowFields[i]->setNull(index, true);
        continue;
      }
      rowFields[i]->setNull(index, false);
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
  std::vector<std::shared_ptr<StreamJSONDeserializerBaseline>> deserializers_;
  std::vector<detail::FieldDispatch> dispatches_;
  folly::F14FastMap<std::string_view, size_t> fieldIndices_;
  folly::small_vector<uint8_t, 32> seen_;
  bool useMap_{false};
};

template <typename T>
struct StreamNumberDeserializerBaseline : StreamJSONDeserializerBaseline {
  bool deserialize(
      JSONValue& e,
      size_t index,
      VectorPtr& vec,
      ParseError& error) override {
    if constexpr (std::is_same_v<T, bool>) {
      bool value = false;
      if (!detail::take(e.get_bool(), value, error)) {
        return false;
      }
      vec->asFlatVector<T>()->set(index, value);
    } else if constexpr (std::is_floating_point_v<T>) {
      double value = 0;
      if (!detail::take(e.get_double(), value, error)) {
        return false;
      }
      vec->asFlatVector<T>()->set(index, static_cast<T>(value));
    } else {
      int64_t number = 0;
      if (!detail::take(e.get_int64(), number, error)) {
        return false;
      }
      if (number < std::numeric_limits<T>::min() ||
          number > std::numeric_limits<T>::max()) {
        return error.failFmt("JSON number {} is out of range", number);
      }
      vec->asFlatVector<T>()->set(index, static_cast<T>(number));
    }
    return true;
  }
};

template <typename T>
struct StreamDecimalDeserializerBaseline : StreamJSONDeserializerBaseline {
  explicit StreamDecimalDeserializerBaseline(const TypePtr& type) {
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
    } else {
      text = e.raw_json_token();
      const auto last = text.find_last_not_of(" \t\r\n");
      if (last != std::string_view::npos) {
        text = text.substr(0, last + 1);
      }
    }
    T unscaled;
    const auto status = exec::detail::toDecimalValue(
        StringView(text.data(), text.size()), precision_, scale_, unscaled);
    if (!status.ok()) {
      return error.failFmt(
              "Invalid JSON decimal '{}': {}", text, status.message());
    }
    vec->asFlatVector<T>()->set(index, unscaled);
    return true;
  }

 private:
  uint8_t precision_;
  uint8_t scale_;
};

struct StreamBinaryDeserializerBaseline : StreamJSONDeserializerBaseline {
  bool deserialize(
      JSONValue& e,
      size_t index,
      VectorPtr& vec,
      ParseError& error) override {
    std::string_view encoded;
    if (!detail::take(e.get_string(), encoded, error)) {
      return false;
    }
    try {
      std::string bytes = folly::base64Decode(encoded);
      vec->asFlatVector<StringView>()->set(
          index, StringView(bytes.data(), bytes.size()));
      return true;
    } catch (const std::exception& ex) {
      return error.failFmt("Invalid JSON binary: {}", ex.what());
    }
  }
};

struct StreamDateDeserializerBaseline : StreamJSONDeserializerBaseline {
  bool deserialize(
      JSONValue& e,
      size_t index,
      VectorPtr& vec,
      ParseError& error) override {
    std::string_view text;
    if (!detail::take(e.get_string(), text, error)) {
      return false;
    }
    const auto result = util::fromDateString(
        text.data(), text.size(), util::ParseMode::kPrestoCast);
    if (!result.hasValue()) {
      return error.failFmt(
              "Invalid JSON date '{}': {}", text, result.error().message());
    }
    vec->asFlatVector<int32_t>()->set(index, result.value());
    return true;
  }
};

struct StreamArrayDeserializerBaseline : StreamJSONDeserializerBaseline {
  StreamArrayDeserializerBaseline(
      TypePtr elementType,
      std::shared_ptr<StreamJSONDeserializerBaseline> elementDeserializer)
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
    VELOX_SJ_ASSIGN(jsonArray, e.get_array(), error);
    size_t elementCount = 0;
    VELOX_SJ_ASSIGN(elementCount, jsonArray.count_elements(), error);
    elements->resize(offset + static_cast<vector_size_t>(elementCount));
    vector_size_t count = 0;
    for (auto result : jsonArray) {
      JSONValue element;
      if (!detail::take(result, element, error)) {
        elements->resize(offset);
        return false;
      }
      simdjson::ondemand::json_type jsonType;
      if (!detail::take(element.type(), jsonType, error)) {
        elements->resize(offset);
        return false;
      }
      if (jsonType == simdjson::ondemand::json_type::null) {
        elements->setNull(offset + count, true);
      } else if (!detail::writeValue(
                     elementDispatch_,
                     element,
                     offset + count,
                     elements,
                     elementDeserializer_,
                     error)) {
        elements->resize(offset);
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
  std::shared_ptr<StreamJSONDeserializerBaseline> elementDeserializer_;
};

struct StreamMapDeserializerBaseline : StreamJSONDeserializerBaseline {
  StreamMapDeserializerBaseline(
      TypePtr keyType,
      TypePtr valueType,
      std::shared_ptr<StreamJSONDeserializerBaseline> valueDeserializer)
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
    VELOX_SJ_ASSIGN(jsonObject, e.get_object(), error);
    size_t fieldCount = 0;
    VELOX_SJ_ASSIGN(fieldCount, jsonObject.count_fields(), error);
    keys->resize(offset + static_cast<vector_size_t>(fieldCount));
    values->resize(offset + static_cast<vector_size_t>(fieldCount));
    vector_size_t count = 0;
    folly::F14FastMap<uint64_t, folly::small_vector<vector_size_t, 4>> keyIndices;
    for (auto field : jsonObject) {
      std::string_view key;
      if (!detail::take(field.unescaped_key(true), key, error)) {
        keys->resize(offset);
        values->resize(offset);
        return false;
      }
      const auto candidate = offset + count;
      if (!writeKey(key, candidate, keys, error)) {
        keys->resize(offset);
        values->resize(offset);
        return false;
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
      JSONValue value;
      if (!detail::take(field.value(), value, error)) {
        keys->resize(offset);
        values->resize(offset);
        return false;
      }
      simdjson::ondemand::json_type jsonType;
      if (!detail::take(value.type(), jsonType, error)) {
        keys->resize(offset);
        values->resize(offset);
        return false;
      }
      if (jsonType == simdjson::ondemand::json_type::null) {
        values->setNull(valueIndex, true);
      } else {
        values->setNull(valueIndex, false);
        if (!detail::writeValue(
                valueDispatch_,
                value,
                valueIndex,
                values,
                valueDeserializer_,
                error)) {
          keys->resize(offset);
          values->resize(offset);
          return false;
        }
      }
    }
    keys->resize(offset + count);
    values->resize(offset + count);
    map->setOffsetAndSize(index, offset, count);
    map->setNull(index, false);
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
      return error.failFmt("Invalid JSON map key '{}'", text);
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
    T unscaled;
    const auto status = exec::detail::toDecimalValue(
        StringView(text.data(), text.size()), precision, scale, unscaled);
    if (!status.ok()) {
      return error.failFmt(
              "Invalid JSON map key '{}': {}", text, status.message());
    }
    keys->asFlatVector<T>()->set(index, unscaled);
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
          return error.failFmt("Invalid JSON map key '{}'", key);
        }
        keys->asFlatVector<bool>()->set(index, key == "true");
        return true;
      case TypeKind::TINYINT:
      case TypeKind::SMALLINT:
      case TypeKind::INTEGER:
      case TypeKind::BIGINT: {
        if (keyType_->isDate()) {
          const auto result = util::fromDateString(
              key.data(), key.size(), util::ParseMode::kPrestoCast);
          if (!result.hasValue()) {
            return error.failFmt("Invalid JSON map key '{}'", key);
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
                return error.failFmt("JSON map key '{}' is out of range", key);
              }
              keys->asFlatVector<int8_t>()->set(index, number);
              break;
            case TypeKind::SMALLINT:
              if (number < std::numeric_limits<int16_t>::min() ||
                  number > std::numeric_limits<int16_t>::max()) {
                return error.failFmt("JSON map key '{}' is out of range", key);
              }
              keys->asFlatVector<int16_t>()->set(index, number);
              break;
            case TypeKind::INTEGER:
              if (number < std::numeric_limits<int32_t>::min() ||
                  number > std::numeric_limits<int32_t>::max()) {
                return error.failFmt("JSON map key '{}' is out of range", key);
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
        keys->asFlatVector<StringView>()->set(
            index, StringView(key.data(), key.size()));
        return true;
      case TypeKind::VARBINARY: {
        try {
          const auto bytes = folly::base64Decode(key);
          keys->asFlatVector<StringView>()->set(
              index, StringView(bytes.data(), bytes.size()));
          return true;
        } catch (const std::exception& ex) {
          return error.failFmt("Invalid JSON map key '{}': {}", key, ex.what());
        }
      }
      case TypeKind::TIMESTAMP: {
        const auto result = util::fromTimestampString(
            key.data(), key.size(), util::TimestampParseMode::kLegacyCast);
        if (!result.hasValue()) {
          return error.failFmt("Invalid JSON map key '{}'", key);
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
  std::shared_ptr<StreamJSONDeserializerBaseline> valueDeserializer_;
};

/// JSON record deserializer using simdjson ondemand. Parse failures throw only
/// after ondemand objects are destroyed, unless ignoreParseErrors is set.
class StreamJSONRecordDeserializerBaseline : public RecordDeserializer {
 public:
  StreamJSONRecordDeserializerBaseline(
      const RowTypePtr& outputType,
      memory::MemoryPool* memoryPool,
      bool ignoreParseErrors = false)
      : RecordDeserializer(outputType, memoryPool, ignoreParseErrors),
        deserializer_(std::static_pointer_cast<StreamRowDeserializerBaseline>(
            StreamJSONDeserializerBaseline::create(outputType))),
        parser_(std::make_shared<simdjson::ondemand::parser>()) {
    VELOX_CHECK_NOT_NULL(
        deserializer_,
        "Stream JSON deserializer expects ROW output type, got {}",
        outputType->toString());
  }

  // Keep base 4-arg deserialize visible; otherwise the 3-arg override hides it
  // for calls on the concrete StreamJSONRecordDeserializerBaseline type.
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

  std::shared_ptr<StreamRowDeserializerBaseline> deserializer_;
  std::shared_ptr<simdjson::ondemand::parser> parser_;
  BufferPtr jsonBuffer_;
  ParseError parseError_;
};

} // namespace facebook::velox::connector::format::baseline
