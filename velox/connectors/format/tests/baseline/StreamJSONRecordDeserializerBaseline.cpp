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

#include "velox/connectors/format/tests/baseline/StreamJSONRecordDeserializerBaseline.h"

#include <cstring>

#include "velox/buffer/Buffer.h"
#include "velox/common/base/Exceptions.h"

namespace facebook::velox::connector::format::baseline {

const std::shared_ptr<StreamJSONDeserializerBaseline> StreamJSONDeserializerBaseline::create(
    const TypePtr& type) {
  const TypeKind kind = type->kind();
  if (kind == TypeKind::BOOLEAN) {
    return std::make_shared<StreamNumberDeserializerBaseline<bool>>();
  } else if (kind == TypeKind::TINYINT) {
    return std::make_shared<StreamNumberDeserializerBaseline<int8_t>>();
  } else if (kind == TypeKind::SMALLINT) {
    return std::make_shared<StreamNumberDeserializerBaseline<int16_t>>();
  } else if (kind == TypeKind::REAL) {
    return std::make_shared<StreamNumberDeserializerBaseline<float>>();
  } else if (kind == TypeKind::DOUBLE) {
    return std::make_shared<StreamNumberDeserializerBaseline<double>>();
  } else if (kind == TypeKind::VARBINARY) {
    return std::make_shared<StreamBinaryDeserializerBaseline>();
  } else if (kind == TypeKind::INTEGER) {
    if (type->isDate()) {
      return std::make_shared<StreamDateDeserializerBaseline>();
    }
    return std::make_shared<StreamNumberDeserializerBaseline<int32_t>>();
  } else if (kind == TypeKind::BIGINT) {
    if (type->isShortDecimal()) {
      return std::make_shared<StreamDecimalDeserializerBaseline<int64_t>>(type);
    }
    return std::make_shared<StreamNumberDeserializerBaseline<int64_t>>();
  } else if (kind == TypeKind::HUGEINT) {
    if (type->isLongDecimal()) {
      return std::make_shared<StreamDecimalDeserializerBaseline<int128_t>>(type);
    }
    VELOX_FAIL("The type is not supported: {}", type);
  } else if (kind == TypeKind::VARCHAR) {
    return std::make_shared<StreamStringDeserializerBaseline>();
  } else if (kind == TypeKind::TIMESTAMP) {
    return std::make_shared<StreamTimestampDeserializerBaseline>();
  } else if (kind == TypeKind::ROW) {
    const RowTypePtr rowType = std::dynamic_pointer_cast<const RowType>(type);
    const std::vector<std::string> fieldNames = rowType->names();
    const std::vector<TypePtr> fieldTypes = rowType->children();
    std::vector<std::shared_ptr<StreamJSONDeserializerBaseline>> deserializers;
    for (const auto& fieldType : fieldTypes) {
      deserializers.emplace_back(create(fieldType));
    }
    return std::make_shared<StreamRowDeserializerBaseline>(
        fieldNames, fieldTypes, deserializers);
  } else if (kind == TypeKind::ARRAY) {
    const auto elementType = type->childAt(0);
    return std::make_shared<StreamArrayDeserializerBaseline>(
        elementType, create(elementType));
  } else if (kind == TypeKind::MAP) {
    return std::make_shared<StreamMapDeserializerBaseline>(
        type->childAt(0), type->childAt(1), create(type->childAt(1)));
  } else {
    VELOX_FAIL("The type is not supported: {}", type);
  }
}

void StreamJSONRecordDeserializerBaseline::ensureJsonBuffer(size_t messageSize) {
  const size_t needed = messageSize + simdjson::SIMDJSON_PADDING;
  if (!jsonBuffer_) {
    jsonBuffer_ = AlignedBuffer::allocate<char>(needed, memoryPool_);
  } else if (jsonBuffer_->capacity() < needed) {
    AlignedBuffer::reallocate<char>(&jsonBuffer_, needed);
  } else {
    jsonBuffer_->setSize(needed);
  }
}

bool StreamJSONRecordDeserializerBaseline::deserialize(
    const std::string& message,
    const size_t index,
    VectorPtr& vec) {
  // Throw only after ondemand objects are gone.
  // The 4-arg RecordDeserializer::deserialize delegates here, so failing with
  // ignoreParseErrors_ == false still throws on the Kafka/Pulsar next() path.
  const bool ok = deserializeImpl(message, index, vec);
  if (!ok && !ignoreParseErrors_) {
    VELOX_USER_FAIL("Failed to deserialize JSON: {}", parseError_.toString());
  }
  return ok;
}

bool StreamJSONRecordDeserializerBaseline::deserializeImpl(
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
      } else {
        deserializer_->deserialize(value, index, vec, parseError_);
      }
    }
  } // destroy ondemand document before any throw

  if (FOLLY_LIKELY(parseError_.ok())) {
    return true;
  }

  LOG(WARNING) << "Failed to deserialize record: " << message
               << " , error: " << parseError_.toString();
  if (ignoreParseErrors_) {
    ++deserializeFailed_;
  }
  return false;
}

} // namespace facebook::velox::connector::format::baseline
