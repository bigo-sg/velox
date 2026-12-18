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

#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <type_traits>
#include <vector>

#include "velox/common/base/Exceptions.h"
#include "velox/common/memory/MemoryPool.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/KeyTypeSupport.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::stateful {

/// Column-wise key codec shared by every key space of one logical key
/// schema: one length-prefixed component per key column, each a null flag
/// byte followed by the per-type value serializer's payload (the framing
/// of SharedPtrSerializer). The bytes carry the column values only. The
/// heap's key ops encode a heap key space row through it and decode into the
/// one-row column vectors its restore door probes with; a byte-keyed
/// index encodes each probed row's key columns through it and decodes
/// them back when a key column is read. Snapshot / restore and the
/// byte-keyed probe path; the heap hot path compares rows directly.
class KeyColumnCodec {
 public:
  KeyColumnCodec(const std::vector<TypePtr>& keyTypes, memory::MemoryPool* pool)
      : keyTypes_(keyTypes), pool_(pool) {
    // Unsupported key column types fail here, at construction, rather
    // than midway through an encoding or a decoding.
    checkStateKeyTypes(keyTypes_);
    columnSerializers_.reserve(keyTypes_.size());
    for (const auto& type : keyTypes_) {
      columnSerializers_.push_back(createSerializer(type, false, pool_));
    }
  }

  const std::vector<TypePtr>& keyTypes() const {
    return keyTypes_;
  }

  /// The logical key schema: the key column types, independent of the
  /// backend's physical format. A backend's key schema id is its format
  /// plus this.
  std::string logicalSchemaId() const {
    std::string schema;
    for (const auto& keyType : keyTypes_) {
      if (!schema.empty()) {
        schema += ",";
      }
      schema += keyType->toString();
    }
    return "(" + schema + ")";
  }

  /// Encodes key column 'column' of row 'row' of 'keyColumns' (one vector
  /// per key column, the probe input's key view).
  std::string encodeFromColumns(
      size_t column,
      const std::vector<VectorPtr>& keyColumns,
      vector_size_t row,
      size_t vectorIndex = std::numeric_limits<size_t>::max()) const {
    // 'column' is the key column (its type); 'vectorIndex' is where its
    // vector sits in 'keyColumns' - the same by default, except for the
    // one-vector-at-a-time container path below.
    const size_t vector = vectorIndex == std::numeric_limits<size_t>::max()
        ? column
        : vectorIndex;
    switch (keyTypes_[column]->kind()) {
#define VELOX_STATEFUL_KEY_COLUMN(KIND)                        \
  case TypeKind::KIND: {                                       \
    using D = TypeTraits<TypeKind::KIND>::NativeType;          \
    return encodeColumnValue<D>(                               \
        column, keyColumns[vector]->as<FlatVector<D>>(), row); \
  }
      VELOX_STATEFUL_KEY_COLUMN(BOOLEAN)
      VELOX_STATEFUL_KEY_COLUMN(TINYINT)
      VELOX_STATEFUL_KEY_COLUMN(SMALLINT)
      VELOX_STATEFUL_KEY_COLUMN(INTEGER)
      VELOX_STATEFUL_KEY_COLUMN(BIGINT)
      VELOX_STATEFUL_KEY_COLUMN(HUGEINT)
      VELOX_STATEFUL_KEY_COLUMN(REAL)
      VELOX_STATEFUL_KEY_COLUMN(DOUBLE)
      VELOX_STATEFUL_KEY_COLUMN(VARCHAR)
      VELOX_STATEFUL_KEY_COLUMN(VARBINARY)
      VELOX_STATEFUL_KEY_COLUMN(TIMESTAMP)
#undef VELOX_STATEFUL_KEY_COLUMN
      default:
        VELOX_NYI(
            "State key column type {} is not supported yet",
            keyTypes_[column]->kindName());
    }
  }

  /// Encodes every key column of row 'row' of 'keyColumns' into 'bytes',
  /// in key column order.
  void encodeRow(
      const std::vector<VectorPtr>& keyColumns,
      vector_size_t row,
      std::string& bytes) const {
    CheckpointWriter writer(bytes);
    for (size_t i = 0; i < keyTypes_.size(); ++i) {
      writer.writeBytes(encodeFromColumns(i, keyColumns, row));
    }
  }

  /// Encodes every key column of a heap key space row through the container's
  /// extractColumn, in key column order.
  std::string encodeContainerRow(const char* row, exec::RowContainer* container)
      const {
    std::string bytes;
    CheckpointWriter writer(bytes);
    const char* rowPtr = row;
    for (size_t i = 0; i < keyTypes_.size(); ++i) {
      auto values = BaseVector::create(keyTypes_[i], 1, pool_);
      container->extractColumn(&rowPtr, 1, static_cast<int32_t>(i), values);
      std::vector<VectorPtr> one{values};
      writer.writeBytes(encodeFromColumns(i, one, 0, /*vectorIndex=*/0));
    }
    return bytes;
  }

  /// Decodes the key columns of one key into one-row vectors, in key
  /// column order; 'bytes' must hold exactly one encoded key.
  std::vector<VectorPtr> decodeToColumns(std::string_view bytes) const {
    CheckpointReader reader(bytes.data(), bytes.size());
    std::vector<VectorPtr> keyColumns;
    keyColumns.reserve(keyTypes_.size());
    for (size_t i = 0; i < keyTypes_.size(); ++i) {
      auto column = BaseVector::create(keyTypes_[i], 1, pool_);
      setColumn(i, reader.readBytes(), 0, column);
      keyColumns.push_back(std::move(column));
    }
    VELOX_CHECK(reader.atEnd(), "Corrupt checkpoint: trailing bytes in a key");
    return keyColumns;
  }

  /// Reads key column 'column' of one decoded key vector ('bytes' of one
  /// key) into 'result[rowOffset]' - the extractColumn shape.
  void decodeColumnInto(
      std::string_view bytes,
      size_t column,
      vector_size_t resultOffset,
      const VectorPtr& result) const {
    CheckpointReader reader(bytes.data(), bytes.size());
    for (size_t i = 0; i <= column; ++i) {
      auto component = reader.readBytes();
      if (i == column) {
        setColumn(column, component, resultOffset, result);
      }
    }
  }

 private:
  template <typename D>
  std::string encodeColumnValue(
      size_t column,
      const FlatVector<D>* flat,
      vector_size_t row) const {
    if (flat->isNullAt(row)) {
      return std::string(1, static_cast<char>(0));
    }
    auto serializer =
        std::static_pointer_cast<TypeSerializer<D>>(columnSerializers_[column]);
    auto value = flat->valueAt(row);
    if constexpr (std::is_floating_point_v<D>) {
      // Persisted key bytes must follow the grouping equality rules when a
      // later batch probes an equivalent key with a different bit pattern.
      if (value == 0) {
        value = 0;
      } else if (std::isnan(value)) {
        value = std::numeric_limits<D>::quiet_NaN();
      }
    }
    return std::string(1, static_cast<char>(1)) + serializer->serialize(value);
  }

  /// Writes key column 'column' decoded from 'bytes' into row 'row' of
  /// 'values'.
  void setColumn(
      size_t column,
      std::string_view bytes,
      vector_size_t row,
      const VectorPtr& values) const {
    switch (keyTypes_[column]->kind()) {
#define VELOX_STATEFUL_KEY_COLUMN(KIND)               \
  case TypeKind::KIND: {                              \
    using D = TypeTraits<TypeKind::KIND>::NativeType; \
    setColumnAs<D>(column, bytes, row, values);       \
    return;                                           \
  }
      VELOX_STATEFUL_KEY_COLUMN(BOOLEAN)
      VELOX_STATEFUL_KEY_COLUMN(TINYINT)
      VELOX_STATEFUL_KEY_COLUMN(SMALLINT)
      VELOX_STATEFUL_KEY_COLUMN(INTEGER)
      VELOX_STATEFUL_KEY_COLUMN(BIGINT)
      VELOX_STATEFUL_KEY_COLUMN(HUGEINT)
      VELOX_STATEFUL_KEY_COLUMN(REAL)
      VELOX_STATEFUL_KEY_COLUMN(DOUBLE)
      VELOX_STATEFUL_KEY_COLUMN(VARCHAR)
      VELOX_STATEFUL_KEY_COLUMN(VARBINARY)
      VELOX_STATEFUL_KEY_COLUMN(TIMESTAMP)
#undef VELOX_STATEFUL_KEY_COLUMN
      default:
        VELOX_NYI(
            "State key column type {} is not supported yet",
            keyTypes_[column]->kindName());
    }
  }

  template <typename D>
  void setColumnAs(
      size_t column,
      std::string_view bytes,
      vector_size_t row,
      const VectorPtr& values) const {
    VELOX_CHECK(
        !bytes.empty(), "Corrupt checkpoint: missing key column null flag");
    // The framing is strict: a flag is 0 (null) or 1 (value), a null is the
    // flag byte alone, a fixed-width value is exactly its width. Anything
    // else is corrupt bytes, and corrupt bytes must not resolve to a key -
    // a flag silently read as null, or a payload read short or long, would
    // change which key an entry lands on.
    const char flag = bytes[0];
    VELOX_CHECK(
        flag == 0 || flag == 1,
        "Corrupt checkpoint: key column null flag must be 0 or 1, got {}",
        static_cast<int>(flag));
    auto* flat = values->as<FlatVector<D>>();
    if (flag == 0) {
      VELOX_CHECK_EQ(
          bytes.size(),
          1,
          "Corrupt checkpoint: {} bytes follow a null key column flag",
          bytes.size() - 1);
      flat->setNull(row, true);
      return;
    }
    const size_t width = payloadWidth(keyTypes_[column]->kind());
    if (width != 0) {
      VELOX_CHECK_EQ(
          bytes.size() - 1,
          width,
          "Corrupt checkpoint: key column of type {} must carry a payload of {} bytes, got {}",
          keyTypes_[column]->kindName(),
          width,
          bytes.size() - 1);
    }
    auto serializer =
        std::static_pointer_cast<TypeSerializer<D>>(columnSerializers_[column]);
    // FlatVector::set copies non-inline strings out of the checkpoint
    // buffer, so the borrowed StringView is safe here.
    flat->set(row, serializer->deserialize(bytes.substr(1)));
  }

  /// The payload width of a non-null component of 'kind' in this codec's
  /// framing; 0 for the variable-width kinds (any byte string is a value).
  static size_t payloadWidth(TypeKind kind) {
    switch (kind) {
      case TypeKind::BOOLEAN:
      case TypeKind::TINYINT:
        return 1;
      case TypeKind::SMALLINT:
        return 2;
      case TypeKind::INTEGER:
      case TypeKind::REAL:
        return 4;
      case TypeKind::BIGINT:
      case TypeKind::DOUBLE:
        return 8;
      case TypeKind::HUGEINT:
        return 16;
      case TypeKind::TIMESTAMP:
        // ValueSerializer<Timestamp>: the raw seconds and nanos, 8 + 4.
        return 12;
      case TypeKind::VARCHAR:
      case TypeKind::VARBINARY:
        return 0;
      default:
        VELOX_NYI("State key column type {} is not supported yet", kind);
    }
  }

  const std::vector<TypePtr> keyTypes_;
  memory::MemoryPool* pool_;
  std::vector<TypeSerializerPtr> columnSerializers_;
};

} // namespace facebook::velox::stateful
