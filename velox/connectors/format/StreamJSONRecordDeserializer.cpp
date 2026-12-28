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

#include "velox/connectors/format/StreamJSONRecordDeserializer.h"

#include <folly/String.h>
#include <folly/json.h>
#include <cstring>
#include <iterator>

#include "velox/buffer/Buffer.h"
#include "velox/common/base/Exceptions.h"

namespace facebook::velox::connector::format {
namespace {

std::string logPreview(std::string_view text) {
  constexpr size_t kMaxPreviewBytes = 256;
  auto preview = folly::cEscape<std::string>(text.substr(0, kMaxPreviewBytes));
  if (text.size() > kMaxPreviewBytes) {
    preview.append("...");
  }
  return preview;
}

bool containsDecimal(const Type& type) {
  if (type.isDecimal()) {
    return true;
  }
  for (size_t i = 0; i < type.size(); ++i) {
    if (containsDecimal(*type.childAt(i))) {
      return true;
    }
  }
  return false;
}

std::string escapeUnescapedControls(std::string_view message) {
  constexpr std::string_view kHexDigits = "0123456789abcdef";
  std::string escapedMessage;
  escapedMessage.reserve(message.size());
  bool inString = false;
  bool escaped = false;
  for (const unsigned char byte : message) {
    if (inString && !escaped && byte < 0x20) {
      const char escape[] = {
          '\\', 'u', '0', '0', kHexDigits[byte >> 4], kHexDigits[byte & 0xf]};
      escapedMessage.append(escape, sizeof(escape));
      continue;
    }
    escapedMessage.push_back(byte);
    if (!escaped && byte == '"') {
      inString = !inString;
    }
    escaped = inString && !escaped && byte == '\\';
  }
  return escapedMessage;
}

void appendJsonString(std::string_view text, std::string& out) {
  for (const unsigned char byte : text) {
    if (byte < 0x20 || byte == '"' || byte == '\\') {
      folly::json::escapeString(text, out, {});
      return;
    }
  }
  out.push_back('"');
  out.append(text);
  out.push_back('"');
}

bool appendBigDecimal(std::string_view text, std::string& out) {
  const bool negative = text.front() == '-';
  if (negative) {
    text.remove_prefix(1);
  }

  const auto exponentStart = text.find_first_of("eE");
  int32_t exponent = 0;
  if (exponentStart != std::string_view::npos) {
    auto exponentText = text.substr(exponentStart + 1);
    if (exponentText.front() == '+') {
      exponentText.remove_prefix(1);
    }
    const auto end = exponentText.data() + exponentText.size();
    if (std::from_chars(exponentText.data(), end, exponent).ec != std::errc{}) {
      return false;
    }
    text = text.substr(0, exponentStart);
  }

  const auto decimalPoint = text.find('.');
  std::string digits(text.substr(0, decimalPoint));
  int64_t scale = -static_cast<int64_t>(exponent);
  if (decimalPoint != std::string_view::npos) {
    const auto fraction = text.substr(decimalPoint + 1);
    scale += static_cast<int64_t>(fraction.size());
    digits.append(fraction);
  }
  using ScaleLimits = std::numeric_limits<int32_t>;
  if (scale < ScaleLimits::min() || scale > ScaleLimits::max()) {
    return false;
  }

  // Jackson strips trailing zeros before calling BigDecimal.toString().
  const auto first = digits.find_first_not_of('0');
  if (first == std::string::npos) {
    out.push_back('0');
    return true;
  }
  const auto last = digits.find_last_not_of('0');
  scale -= static_cast<int64_t>(digits.size() - last - 1);
  if (scale < ScaleLimits::min()) {
    return false;
  }
  const auto coefficient =
      std::string_view(digits).substr(first, last - first + 1);
  const auto wholeDigits = static_cast<int64_t>(coefficient.size()) - scale;

  if (negative) {
    out.push_back('-');
  }
  // BigDecimal uses plain notation for nonnegative scales when the adjusted
  // exponent is at least -6.
  if (scale >= 0 && wholeDigits >= -5) {
    if (wholeDigits <= 0) {
      out.append("0.");
      out.append(-wholeDigits, '0');
      out.append(coefficient);
    } else {
      out.append(coefficient.substr(0, wholeDigits));
      if (scale != 0) {
        out.push_back('.');
        out.append(coefficient.substr(wholeDigits));
      }
    }
  } else {
    out.push_back(coefficient.front());
    if (coefficient.size() > 1) {
      out.push_back('.');
      out.append(coefficient.substr(1));
    }
    fmt::format_to(std::back_inserter(out), "E{:+}", wholeDigits - 1);
  }
  return true;
}

bool appendJsonValue(
    JSONValue& value,
    std::string& out,
    ParseError& error,
    bool& decimalOutOfRange);

bool appendJsonObject(
    JSONValue& value,
    std::string& out,
    ParseError& error,
    bool& decimalOutOfRange) {
  JSONRow object;
  if (!detail::take(value.get_object(), object, error)) {
    return false;
  }

  // Record offsets into the output, since recursive writes can reallocate it.
  // Only objects with duplicate keys need to rebuild their serialized fields.
  struct Field {
    std::string_view key;
    size_t begin;
    size_t end;
  };
  constexpr size_t kLinearLookupLimit = 8;
  folly::small_vector<Field, kLinearLookupLimit> fields;
  folly::F14FastMap<std::string_view, size_t> indices;
  const auto objectStart = out.size();
  out.push_back('{');
  bool duplicate = false;
  for (auto field : object) {
    std::string_view key;
    JSONValue child;
    if (!detail::take(field.unescaped_key(true), key, error) ||
        !detail::take(field.value(), child, error)) {
      return false;
    }

    size_t index = fields.size();
    if (fields.size() < kLinearLookupLimit) {
      for (size_t i = 0; i < fields.size(); ++i) {
        if (fields[i].key == key) {
          index = i;
          break;
        }
      }
    } else {
      if (indices.empty()) {
        indices.reserve(kLinearLookupLimit * 2);
        for (size_t i = 0; i < fields.size(); ++i) {
          indices.emplace(fields[i].key, i);
        }
      }
      index = indices.try_emplace(key, fields.size()).first->second;
    }

    const bool replacesLast =
        index < fields.size() && fields[index].end == out.size();
    if (replacesLast) {
      out.resize(fields[index].begin);
    } else if (!fields.empty()) {
      out.push_back(',');
    }
    const auto begin = out.size();
    appendJsonString(key, out);
    out.push_back(':');
    if (!appendJsonValue(child, out, error, decimalOutOfRange)) {
      return false;
    }
    if (index == fields.size()) {
      fields.push_back({key, begin, out.size()});
    } else {
      // Keep the original field position and use the last value, as Jackson
      // does.
      duplicate |= !replacesLast;
      fields[index] = {key, begin, out.size()};
    }
  }

  if (duplicate) {
    std::string uniqueFields;
    for (size_t i = 0; i < fields.size(); ++i) {
      if (i != 0) {
        uniqueFields.push_back(',');
      }
      const auto& field = fields[i];
      uniqueFields.append(out, field.begin, field.end - field.begin);
    }
    out.resize(objectStart + 1);
    out.append(uniqueFields);
  }
  out.push_back('}');
  return true;
}

bool appendJsonArray(
    JSONValue& value,
    std::string& out,
    ParseError& error,
    bool& decimalOutOfRange) {
  JSONArray array;
  if (!detail::take(value.get_array(), array, error)) {
    return false;
  }
  out.push_back('[');
  bool first = true;
  for (auto element : array) {
    if (!first) {
      out.push_back(',');
    }
    first = false;
    JSONValue child;
    if (!detail::take(std::move(element), child, error) ||
        !appendJsonValue(child, out, error, decimalOutOfRange)) {
      return false;
    }
  }
  out.push_back(']');
  return true;
}

bool appendJsonValue(
    JSONValue& value,
    std::string& out,
    ParseError& error,
    bool& decimalOutOfRange) {
  if (value.current_depth() >=
      static_cast<int32_t>(simdjson::DEFAULT_MAX_DEPTH)) {
    return error.fail(simdjson::DEPTH_ERROR);
  }
  using JsonType = simdjson::ondemand::json_type;
  JsonType type;
  if (!detail::take(value.type(), type, error)) {
    return false;
  }
  switch (type) {
    case JsonType::object:
      return appendJsonObject(value, out, error, decimalOutOfRange);
    case JsonType::array:
      return appendJsonArray(value, out, error, decimalOutOfRange);
    case JsonType::string: {
      std::string_view text;
      if (!detail::take(value.get_string(), text, error)) {
        return false;
      }
      appendJsonString(text, out);
      return true;
    }
    case JsonType::number: {
      std::string_view text;
      if (!detail::readJsonNumber(value, text, error)) {
        return false;
      }
      if (text.find_first_of(".eE") == std::string_view::npos) {
        out.append(text == "-0" ? "0" : text);
      } else {
        double number;
        if (value.get_double().get(number) != simdjson::SUCCESS &&
            !functions::flinksql::castStringToFloatingPoint(text, number)) {
          return error.failConversion(simdjson::NUMBER_OUT_OF_RANGE);
        }
        if (!std::isfinite(number)) {
          appendJsonString(
              functions::flinksql::javaDoubleToString(number), out);
        } else if (error.useBigDecimalForFloats) {
          decimalOutOfRange |= !appendBigDecimal(text, out);
        } else {
          out.append(functions::flinksql::javaDoubleToString(number));
        }
      }
      return true;
    }
    case JsonType::boolean: {
      bool boolean;
      if (!detail::take(value.get_bool(), boolean, error)) {
        return false;
      }
      out.append(boolean ? "true" : "false");
      return true;
    }
    case JsonType::null: {
      bool isNull;
      if (!detail::take(value.is_null(), isNull, error) || !isNull) {
        return error.fail(simdjson::TAPE_ERROR);
      }
      out.append("null");
      return true;
    }
  }
  return error.fail(simdjson::TAPE_ERROR);
}

} // namespace

bool detail::writeJsonContainer(
    JSONValue& value,
    vector_size_t index,
    FlatVector<StringView>& vector,
    ParseError& error) {
  auto& text = error.containerText;
  text.clear();
  bool decimalOutOfRange = false;
  if (!appendJsonValue(value, text, error, decimalOutOfRange)) {
    return false;
  }
  // Finish validating the container before allowing ignore mode to null it.
  if (decimalOutOfRange) {
    return error.failConversion(simdjson::NUMBER_OUT_OF_RANGE);
  }
  error.writeString(vector, index, StringView(text));
  return true;
}

const std::shared_ptr<StreamJSONDeserializer> StreamJSONDeserializer::create(
    const TypePtr& type) {
  const TypeKind kind = type->kind();
  if (kind == TypeKind::BOOLEAN) {
    return std::make_shared<StreamNumberDeserializer<bool>>();
  } else if (kind == TypeKind::TINYINT) {
    return std::make_shared<StreamNumberDeserializer<int8_t>>();
  } else if (kind == TypeKind::SMALLINT) {
    return std::make_shared<StreamNumberDeserializer<int16_t>>();
  } else if (kind == TypeKind::REAL) {
    return std::make_shared<StreamNumberDeserializer<float>>();
  } else if (kind == TypeKind::DOUBLE) {
    return std::make_shared<StreamNumberDeserializer<double>>();
  } else if (kind == TypeKind::VARBINARY) {
    return std::make_shared<StreamBinaryDeserializer>();
  } else if (kind == TypeKind::INTEGER) {
    if (type->isDate()) {
      return std::make_shared<StreamDateDeserializer>();
    }
    return std::make_shared<StreamNumberDeserializer<int32_t>>();
  } else if (kind == TypeKind::BIGINT) {
    if (type->isShortDecimal()) {
      return std::make_shared<StreamDecimalDeserializer<int64_t>>(type);
    }
    return std::make_shared<StreamNumberDeserializer<int64_t>>();
  } else if (kind == TypeKind::HUGEINT) {
    if (type->isLongDecimal()) {
      return std::make_shared<StreamDecimalDeserializer<int128_t>>(type);
    }
    return std::make_shared<StreamHugeIntDeserializer>();
  } else if (kind == TypeKind::VARCHAR) {
    return std::make_shared<StreamStringDeserializer>();
  } else if (kind == TypeKind::TIMESTAMP) {
    return std::make_shared<StreamTimestampDeserializer>();
  } else if (kind == TypeKind::ROW) {
    const RowTypePtr rowType = std::dynamic_pointer_cast<const RowType>(type);
    const std::vector<std::string> fieldNames = rowType->names();
    const std::vector<TypePtr> fieldTypes = rowType->children();
    std::vector<std::shared_ptr<StreamJSONDeserializer>> deserializers;
    for (const auto& fieldType : fieldTypes) {
      deserializers.emplace_back(create(fieldType));
    }
    return std::make_shared<StreamRowDeserializer>(
        fieldNames, fieldTypes, deserializers);
  } else if (kind == TypeKind::ARRAY) {
    const auto elementType = type->childAt(0);
    return std::make_shared<StreamArrayDeserializer>(
        elementType, create(elementType));
  } else if (kind == TypeKind::MAP) {
    return std::make_shared<StreamMapDeserializer>(
        type->childAt(0), type->childAt(1), create(type->childAt(1)));
  } else {
    VELOX_FAIL("The type is not supported: {}", type);
  }
}

StreamJSONRecordDeserializer::StreamJSONRecordDeserializer(
    const RowTypePtr& outputType,
    memory::MemoryPool* memoryPool,
    bool ignoreParseErrors)
    : RecordDeserializer(outputType, memoryPool, ignoreParseErrors),
      deserializer_(std::static_pointer_cast<StreamRowDeserializer>(
          StreamJSONDeserializer::create(outputType))),
      parser_(std::make_shared<simdjson::ondemand::parser>()),
      parseError_(ignoreParseErrors, containsDecimal(*outputType)) {
  VELOX_CHECK_NOT_NULL(
      deserializer_,
      "Stream JSON deserializer expects ROW output type, got {}",
      outputType->toString());
}

void StreamJSONRecordDeserializer::ensureJsonBuffer(size_t messageSize) {
  const size_t needed = messageSize + simdjson::SIMDJSON_PADDING;
  if (!jsonBuffer_) {
    jsonBuffer_ = AlignedBuffer::allocate<char>(needed, memoryPool_);
  } else if (jsonBuffer_->capacity() < needed) {
    AlignedBuffer::reallocate<char>(&jsonBuffer_, needed);
  } else {
    jsonBuffer_->setSize(needed);
  }
}

simdjson::padded_string_view StreamJSONRecordDeserializer::prepareJsonBuffer(
    std::string_view message) {
  ensureJsonBuffer(message.size());
  char* data = jsonBuffer_->asMutable<char>();
  memcpy(data, message.data(), message.size());
  memset(data + message.size(), 0, simdjson::SIMDJSON_PADDING);
  return simdjson::padded_string_view(
      data, message.size(), jsonBuffer_->size());
}

bool StreamJSONRecordDeserializer::deserialize(
    const std::string& message,
    const size_t index,
    VectorPtr& vec) {
  if (message.empty()) {
    return false;
  }

  // Throw only after ondemand objects are gone.
  const bool ok = deserializeImpl(message, index, vec);
  if (!ok && !ignoreParseErrors_) {
    VELOX_USER_FAIL("Failed to deserialize JSON: {}", parseError_.toString());
  }
  return ok;
}

bool StreamJSONRecordDeserializer::deserializeImpl(
    const std::string& message,
    const size_t index,
    VectorPtr& vec) {
  parseError_.clear();

  {
    simdjson::ondemand::document doc;
    auto ec = parser_->iterate(prepareJsonBuffer(message)).get(doc);
    if (FOLLY_UNLIKELY(ec == simdjson::UNESCAPED_CHARS)) {
      // Flink's Jackson parser allows raw control bytes inside strings.
      const auto escaped = escapeUnescapedControls(message);
      ec = parser_->iterate(prepareJsonBuffer(escaped)).get(doc);
    }
    if (FOLLY_UNLIKELY(ec != simdjson::SUCCESS)) {
      parseError_.fail(ec);
    } else {
      JSONValue value;
      ec = doc.get_value().get(value);
      if (FOLLY_UNLIKELY(ec != simdjson::SUCCESS)) {
        parseError_.fail(ec);
      } else if (
          deserializer_->deserialize(value, index, vec, parseError_) &&
          !doc.at_end()) {
        parseError_.fail(simdjson::TRAILING_CONTENT);
      }
    }
  } // destroy ondemand document before any throw

  if (FOLLY_LIKELY(parseError_.ok())) {
    parseError_.appendedVectors.clear();
    return true;
  }

  // A later field can reject a row after preceding nested fields have grown
  // their backing vectors. The connector will reuse this same output index.
  parseError_.rollbackAppends(0);
  LOG(WARNING) << "Failed to deserialize record (" << message.size()
               << " bytes): " << logPreview(message)
               << ", error: " << logPreview(parseError_.toString());
  if (ignoreParseErrors_) {
    ++deserializeFailed_;
  }
  return false;
}

} // namespace facebook::velox::connector::format
