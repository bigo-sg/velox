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

} // namespace

bool detail::writeCompactJson(
    std::string_view text,
    vector_size_t index,
    FlatVector<StringView>& vector,
    ParseError& error) {
  char inlineBytes[StringView::kInlineSize];
  char* output = inlineBytes;
  Buffer* buffer = nullptr;
  size_t offset = 0;
  if (text.size() > sizeof(inlineBytes)) {
    buffer = vector.getBufferWithSpace(text.size());
    offset = buffer->size();
    output = buffer->asMutable<char>() + offset;
  }

  // The caller has validated the subtree. Only strip whitespace outside
  // strings, preserving the spelling of keys and values.
  size_t size;
  if (const auto code =
          simdjson::minify(text.data(), text.size(), output, size);
      FOLLY_UNLIKELY(code)) {
    return error.fail(code);
  }
  const StringView compact(output, size);
  if (!compact.isInline()) {
    buffer->setSize(offset + size);
  }
  vector.setNoCopy(index, compact);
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
      } else if (deserializer_->deserialize(value, index, vec, parseError_) &&
                 !doc.at_end()) {
        parseError_.fail(simdjson::TRAILING_CONTENT);
      }
    }
  } // destroy ondemand document before any throw

  if (FOLLY_LIKELY(parseError_.ok())) {
    return true;
  }

  LOG(WARNING) << "Failed to deserialize record (" << message.size()
               << " bytes): " << logPreview(message)
               << ", error: " << logPreview(parseError_.toString());
  if (ignoreParseErrors_) {
    ++deserializeFailed_;
  }
  return false;
}

} // namespace facebook::velox::connector::format
