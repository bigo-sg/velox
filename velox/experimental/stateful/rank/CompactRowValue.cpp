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
#include "velox/experimental/stateful/rank/CompactRowValue.h"

#include <algorithm>

#include "velox/common/base/Exceptions.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/SimpleVector.h"

namespace facebook::velox::stateful {

namespace {

// Writes 'value' into the fixed-width slot of a sort key value.
template <typename T>
void storeFixed(uint8_t* fixed, const T& value) {
  static_assert(sizeof(T) <= 16);
  ::memcpy(fixed, &value, sizeof(T));
}

// Reads a fixed-width value of type T back out of a sort key value.
template <typename T>
T loadFixed(const uint8_t* fixed) {
  T value;
  ::memcpy(&value, fixed, sizeof(T));
  return value;
}

int compareSortKeyValues(
    const SortKeyValue& lhs,
    const SortKeyValue& rhs,
    const TypePtr& type);

// Compares the floating-point values of one channel pair the way Flink's
// generated comparator does (GenerateUtils: `left > right ? 1 : left <
// right ? -1 : 0`): neither comparison holds for a NaN on either side, so
// a NaN compares equal to every value - another NaN and any ordinary
// number alike. REAL and DOUBLE share the one code path (FLOAT | DOUBLE).
template <typename T>
int compareFloatingPoint(T left, T right) {
  return left > right ? 1 : left < right ? -1 : 0;
}

// Compares two nested (ROW or ARRAY) values of 'type' the way Flink's
// generated comparator compares a nested field: every nested level is a
// fresh ascending order with the default null direction (SortUtil
// .getNullDefaultOrder(true) under NullCollation.LOW: a null sorts
// first), independent of the channel's top-level sort flags. A ROW
// compares field by field in field order; an ARRAY compares element by
// element up to the shorter length, then by length. A nested scalar
// compares through its own ascending order.
int compareNestedValues(
    const SortKeyValue& lhs,
    const SortKeyValue& rhs,
    const TypePtr& type) {
  if (lhs.isNull || rhs.isNull) {
    if (lhs.isNull && rhs.isNull) {
      return 0;
    }
    return lhs.isNull ? -1 : 1;
  }
  switch (type->kind()) {
    case TypeKind::ROW: {
      const auto& rowType = type->asRow();
      for (size_t i = 0; i < rowType.size(); ++i) {
        const int result = compareNestedValues(
            lhs.children[i], rhs.children[i], rowType.childAt(i));
        if (result != 0) {
          return result;
        }
      }
      return 0;
    }
    case TypeKind::ARRAY: {
      const auto& elementType = type->asArray().elementType();
      const size_t minLength =
          std::min(lhs.children.size(), rhs.children.size());
      for (size_t i = 0; i < minLength; ++i) {
        const int result =
            compareNestedValues(lhs.children[i], rhs.children[i], elementType);
        if (result != 0) {
          return result;
        }
      }
      return lhs.children.size() < rhs.children.size() ? -1
          : lhs.children.size() > rhs.children.size()  ? 1
                                                       : 0;
    }
    default:
      return compareSortKeyValues(lhs, rhs, type);
  }
}

// The sort key value of one column at one row (the null flag first, then
// the native value; a nested value keeps its fields / elements as child
// values). The row of a nested value is addressed through the decoded
// column's mapping (an identity for a plain nested column, the dictionary
// or constant mapping otherwise), and every child is read through this
// same rule.
SortKeyValue extractSortKeyValue(
    const DecodedVector& column,
    const TypePtr& type,
    vector_size_t row) {
  SortKeyValue value;
  value.isNull = column.isNullAt(row);
  if (value.isNull) {
    return value;
  }
  auto* fixed = value.fixed.data();
  switch (type->kind()) {
    case TypeKind::BOOLEAN:
      storeFixed(fixed, column.valueAt<bool>(row));
      break;
    case TypeKind::TINYINT:
      storeFixed(fixed, column.valueAt<int8_t>(row));
      break;
    case TypeKind::SMALLINT:
      storeFixed(fixed, column.valueAt<int16_t>(row));
      break;
    case TypeKind::INTEGER:
      // DATE is an INTEGER-kind column.
      storeFixed(fixed, column.valueAt<int32_t>(row));
      break;
    case TypeKind::BIGINT:
      // DECIMAL(p <= 18) is a BIGINT-kind column.
      storeFixed(fixed, column.valueAt<int64_t>(row));
      break;
    case TypeKind::HUGEINT:
      // DECIMAL(p > 18) is a HUGEINT-kind column.
      storeFixed(fixed, column.valueAt<int128_t>(row));
      break;
    case TypeKind::REAL:
      storeFixed(fixed, column.valueAt<float>(row));
      break;
    case TypeKind::DOUBLE:
      storeFixed(fixed, column.valueAt<double>(row));
      break;
    case TypeKind::TIMESTAMP:
      // The row value stores the micros; the sort key carries the same
      // precision on both sides of a comparison.
      storeFixed(fixed, column.valueAt<Timestamp>(row).toMicros());
      break;
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY: {
      const auto string = column.valueAt<StringView>(row);
      value.bytes.assign(string.data(), string.size());
      break;
    }
    case TypeKind::ROW: {
      const auto& rowType = type->asRow();
      const auto* rows = column.base()->as<RowVector>();
      const auto baseRow = column.index(row);
      value.children.reserve(rowType.size());
      for (size_t i = 0; i < rowType.size(); ++i) {
        DecodedVector field;
        field.decode(*rows->childAt(i));
        value.children.push_back(
            extractSortKeyValue(field, rowType.childAt(i), baseRow));
      }
      break;
    }
    case TypeKind::ARRAY: {
      const auto& elementType = type->asArray().elementType();
      const auto* arrays = column.base()->as<ArrayVector>();
      const auto baseRow = column.index(row);
      DecodedVector elements;
      elements.decode(*arrays->elements());
      const auto end = arrays->offsetAt(baseRow) + arrays->sizeAt(baseRow);
      value.children.reserve(arrays->sizeAt(baseRow));
      for (auto i = arrays->offsetAt(baseRow); i < end; ++i) {
        value.children.push_back(extractSortKeyValue(elements, elementType, i));
      }
      break;
    }
    default:
      VELOX_UNSUPPORTED(
          "Unsupported sort key type kind: {}",
          mapTypeKindToName(type->kind()));
  }
  return value;
}

// Compares the values of one non-null channel pair: the ascending order of
// the channel's native type.
int compareSortKeyValues(
    const SortKeyValue& lhs,
    const SortKeyValue& rhs,
    const TypePtr& type) {
  const auto* left = lhs.fixed.data();
  const auto* right = rhs.fixed.data();
  switch (type->kind()) {
    case TypeKind::BOOLEAN:
      return SimpleVector<bool>::comparePrimitiveAsc(
          loadFixed<bool>(left), loadFixed<bool>(right));
    case TypeKind::TINYINT:
      return SimpleVector<int8_t>::comparePrimitiveAsc(
          loadFixed<int8_t>(left), loadFixed<int8_t>(right));
    case TypeKind::SMALLINT:
      return SimpleVector<int16_t>::comparePrimitiveAsc(
          loadFixed<int16_t>(left), loadFixed<int16_t>(right));
    case TypeKind::INTEGER:
      return SimpleVector<int32_t>::comparePrimitiveAsc(
          loadFixed<int32_t>(left), loadFixed<int32_t>(right));
    case TypeKind::BIGINT:
      return SimpleVector<int64_t>::comparePrimitiveAsc(
          loadFixed<int64_t>(left), loadFixed<int64_t>(right));
    case TypeKind::HUGEINT:
      return SimpleVector<int128_t>::comparePrimitiveAsc(
          loadFixed<int128_t>(left), loadFixed<int128_t>(right));
    case TypeKind::REAL:
      // Flink's generated comparator, not comparePrimitiveAsc: a NaN is
      // equal to every value instead of sorting above the numbers.
      return compareFloatingPoint(
          loadFixed<float>(left), loadFixed<float>(right));
    case TypeKind::DOUBLE:
      return compareFloatingPoint(
          loadFixed<double>(left), loadFixed<double>(right));
    case TypeKind::TIMESTAMP:
      return SimpleVector<int64_t>::comparePrimitiveAsc(
          loadFixed<int64_t>(left), loadFixed<int64_t>(right));
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY:
      // Byte lexicographic order, the order of
      // SimpleVector<StringView>::comparePrimitiveAsc.
      return lhs.bytes.compare(rhs.bytes);
    case TypeKind::ROW:
    case TypeKind::ARRAY:
      return compareNestedValues(lhs, rhs, type);
    default:
      VELOX_UNSUPPORTED(
          "Unsupported sort key type kind: {}",
          mapTypeKindToName(type->kind()));
  }
}

} // namespace

std::string CompactRowValueSerializer::schemaId() const {
  std::string schema;
  for (const auto& type : rowType_->children()) {
    if (!schema.empty()) {
      schema += ",";
    }
    schema += type->toString();
  }
  return "compact-row:v1:(" + schema + ")";
}

std::string CompactRowValueSerializer::serialize(const CompactRowValue& value) {
  return value.bytes;
}

const CompactRowValue CompactRowValueSerializer::deserialize(
    std::string_view bytes) {
  CompactRowValue value;
  value.bytes.assign(bytes.data(), bytes.size());
  return value;
}

std::shared_ptr<SharedPtrSerializer<const CompactRowValue>>
makeCompactRowValueSerializer(const RowTypePtr& rowType) {
  return std::make_shared<SharedPtrSerializer<const CompactRowValue>>(
      std::make_shared<CompactRowValueSerializer>(rowType));
}

SortKey extractSortKey(
    const std::vector<DecodedVector>& columns,
    const std::vector<column_index_t>& channels,
    vector_size_t row) {
  SortKey key;
  key.reserve(channels.size());
  for (const auto channel : channels) {
    key.push_back(extractSortKeyValue(
        columns[channel], columns[channel].base()->type(), row));
  }
  return key;
}

std::vector<SortKey> extractSortKeys(
    const RowVectorPtr& rows,
    const std::vector<column_index_t>& channels) {
  // One decoded vector per sort channel, decoded once for every row.
  std::vector<DecodedVector> columns(channels.size());
  std::vector<TypePtr> types;
  types.reserve(channels.size());
  for (size_t i = 0; i < channels.size(); ++i) {
    columns[i].decode(*rows->childAt(channels[i]));
    types.push_back(rows->childAt(channels[i])->type());
  }
  std::vector<SortKey> keys;
  keys.reserve(rows->size());
  for (vector_size_t row = 0; row < rows->size(); ++row) {
    SortKey key;
    key.reserve(channels.size());
    for (size_t i = 0; i < channels.size(); ++i) {
      key.push_back(extractSortKeyValue(columns[i], types[i], row));
    }
    keys.push_back(std::move(key));
  }
  return keys;
}

int compareSortKeys(
    const SortKey& lhs,
    const SortKey& rhs,
    const std::vector<TypePtr>& types,
    const std::vector<CompareFlags>& flags) {
  VELOX_DCHECK_EQ(
      lhs.size(), types.size(), "A sort key needs one type per channel");
  VELOX_DCHECK_EQ(
      rhs.size(), types.size(), "A sort key needs one type per channel");
  VELOX_DCHECK_EQ(
      types.size(), flags.size(), "A sort key needs one flag set per channel");
  for (size_t i = 0; i < types.size(); ++i) {
    int result;
    if (lhs[i].isNull || rhs[i].isNull) {
      // The rank sort flags leave nullHandlingMode at kNullAsValue, where
      // compareNulls always returns a value.
      const auto nulls =
          BaseVector::compareNulls(lhs[i].isNull, rhs[i].isNull, flags[i]);
      VELOX_CHECK(nulls.has_value(), "Ordering nulls is not supported");
      result = *nulls;
    } else {
      result = compareSortKeyValues(lhs[i], rhs[i], types[i]);
      // A descending channel negates its comparison result - for a nested
      // channel too (Flink negates the ascending nested comparison).
      result = flags[i].ascending ? result : -result;
    }
    if (result != 0) {
      return result;
    }
  }
  return 0;
}

CompactRowValuePtr encodeCompactRow(
    const row::CompactRow& encoder,
    std::optional<int32_t> fixedRowSize,
    vector_size_t row) {
  const int32_t size =
      fixedRowSize.has_value() ? *fixedRowSize : encoder.rowSize(row);
  // Allocated all-zero: the null bitmap of the row relies on it.
  std::string buffer(static_cast<size_t>(size), '\0');
  VELOX_CHECK_EQ(
      size,
      encoder.serialize(row, buffer.data()),
      "CompactRow row size mismatch");
  return std::make_shared<const CompactRowValue>(
      CompactRowValue{std::move(buffer)});
}

RowVectorPtr decodeCompactRows(
    const std::vector<CompactRowValuePtr>& values,
    const RowTypePtr& rowType,
    memory::MemoryPool* pool) {
  VELOX_CHECK(
      !values.empty(), "Decoding a row batch needs at least one row value");
  std::vector<std::string_view> bytes;
  bytes.reserve(values.size());
  for (const auto& value : values) {
    VELOX_CHECK_NOT_NULL(value, "A row value to decode must not be null");
    bytes.emplace_back(value->bytes);
  }
  return row::CompactRow::deserialize(bytes, rowType, pool);
}

} // namespace facebook::velox::stateful
