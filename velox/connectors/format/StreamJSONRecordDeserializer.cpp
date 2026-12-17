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

#include "velox/buffer/Buffer.h"
#include "velox/common/base/Exceptions.h"

namespace facebook::velox::connector::format {
namespace {

struct StreamHugeIntDeserializer : StreamJSONDeserializer {
  bool deserialize(
      JSONValue& e,
      size_t index,
      VectorPtr& vec,
      ParseError& error) override {
    int64_t value;
    if (!detail::takeFieldValue(e.get_int64(), e, value, error)) {
      return false;
    }
    vec->asFlatVector<int128_t>()->set(index, static_cast<int128_t>(value));
    return true;
  }
};

std::string logPreview(std::string_view text) {
  constexpr size_t kMaxPreviewBytes = 256;
  auto preview = folly::cEscape<std::string>(text.substr(0, kMaxPreviewBytes));
  if (text.size() > kMaxPreviewBytes) {
    preview.append("...");
  }
  return preview;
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

bool appendJsonValue(JSONValue& value, std::string& out, ParseError& error);

bool appendJsonObject(JSONValue& value, std::string& out, ParseError& error) {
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
    if (!appendJsonValue(child, out, error)) {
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

bool appendJsonArray(JSONValue& value, std::string& out, ParseError& error) {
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
        !appendJsonValue(child, out, error)) {
      return false;
    }
  }
  out.push_back(']');
  return true;
}

bool appendJsonValue(JSONValue& value, std::string& out, ParseError& error) {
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
      return appendJsonObject(value, out, error);
    case JsonType::array:
      return appendJsonArray(value, out, error);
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
        const auto numberText = functions::flinksql::javaDoubleToString(number);
        if (std::isfinite(number)) {
          out.append(numberText);
        } else {
          appendJsonString(numberText, out);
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
  if (!appendJsonValue(value, text, error)) {
    return false;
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

bool StreamJSONRecordDeserializer::deserialize(
    const std::string& message,
    const size_t index,
    VectorPtr& vec) {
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
  ensureJsonBuffer(message.size());
  char* data = jsonBuffer_->asMutable<char>();
  if (!message.empty()) {
    memcpy(data, message.data(), message.size());
  }
  memset(data + message.size(), 0, simdjson::SIMDJSON_PADDING);
  const simdjson::padded_string_view jsonPadded(
      data, message.size(), message.size() + simdjson::SIMDJSON_PADDING);

  {
    simdjson::ondemand::document doc;
    auto ec = parser_->iterate(jsonPadded).get(doc);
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
