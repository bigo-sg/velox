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

#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "velox/common/base/CompareFlags.h"
#include "velox/common/memory/MemoryPool.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/row/CompactRow.h"
#include "velox/type/Type.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::stateful {

/// One stored row of a rank operator: the bytes row::CompactRow wrote for
/// it, self-contained (a string column's content is copied in). The row
/// value is the value of the generic state - the rank states are a
/// TypedValueState / TypedListState of it - the way Flink's rank functions
/// keep a RowData in ValueState / MapState.
struct CompactRowValue {
  std::string bytes;
};

/// The only form a row value is held in: a shared pointer to a const value,
/// by the state entry, the cache entry and the planned emissions alike. A
/// row is never modified in place - a replacement is a fresh value - and
/// the last reference releases it (there is no retire step).
using CompactRowValuePtr = std::shared_ptr<const CompactRowValue>;

/// The inner serializer of a row value: the bytes verbatim. The schema id
/// names the row type the bytes encode, so the backend refuses a checkpoint
/// written for another row type at restore.
class CompactRowValueSerializer : public TypeSerializer<const CompactRowValue> {
 public:
  explicit CompactRowValueSerializer(RowTypePtr rowType)
      : rowType_(std::move(rowType)) {}

  /// "compact-row:v1:(<column types, comma separated>)" - the version tag
  /// of the CompactRow encoding followed by the column types in order.
  /// TODO(L4): the tag is hand-written; re-check it against the CompactRow
  /// encoding whenever the velox base moves, and bump it on a change.
  std::string schemaId() const override;

  std::string serialize(const CompactRowValue& value) override;

  /// Copies the payload into a fresh value: nothing keeps a view into the
  /// checkpoint buffer.
  const CompactRowValue deserialize(std::string_view bytes) override;

 private:
  const RowTypePtr rowType_;
};

/// The serializer the rank row states are registered with: the
/// shared-pointer envelope (a null flag byte) over the row value serializer
/// of 'rowType'.
std::shared_ptr<SharedPtrSerializer<const CompactRowValue>>
makeCompactRowValueSerializer(const RowTypePtr& rowType);

/// One sort channel's value of a row.
struct SortKeyValue {
  /// True when the column is null at the row: 'fixed' and 'bytes' are then
  /// unused.
  bool isNull = true;
  /// The native value of a fixed-width column (BOOLEAN through HUGEINT,
  /// DECIMAL in both precisions, DATE, REAL, DOUBLE), memcpy'd in and out;
  /// a TIMESTAMP contributes its micros as an int64 - the precision the row
  /// value carries.
  std::array<uint8_t, 16> fixed{};
  /// The bytes of a VARCHAR or VARBINARY column.
  std::string bytes;
  /// The nested values of a ROW column (its fields, in field order) or of
  /// an ARRAY column (its elements, in index order); empty for a scalar
  /// column and for a null nested value.
  std::vector<SortKeyValue> children;
};

/// The sort key of one row: one value per sort channel, in sort order.
using SortKey = std::vector<SortKeyValue>;

/// The sort key of row 'row': the value of columns[channels[i]] at 'row'
/// for every channel i. The one extraction rule of both sides of a sort-key
/// comparison - the input row and the replayed stored row - so a row's key
/// is the same whether it was read from the input or from its row value.
/// A nested channel (ROW, ARRAY) keeps its fields / elements as child
/// values.
SortKey extractSortKey(
    const std::vector<DecodedVector>& columns,
    const std::vector<column_index_t>& channels,
    vector_size_t row);

/// The sort keys of every row of 'rows' over 'channels': each sort channel
/// is decoded once.
std::vector<SortKey> extractSortKeys(
    const RowVectorPtr& rows,
    const std::vector<column_index_t>& channels);

/// Compares two sort keys channel by channel, 'types' and 'flags' holding
/// one entry per channel: a null on either side is ordered by nullsFirst
/// alone (descending order does not move the null terminal value), two
/// values by the channel's ascending order. A REAL or DOUBLE value
/// compares the way Flink's generated comparator does (a NaN is equal to
/// every value). A nested value (ROW, ARRAY) compares through Flink's
/// nested convention - every nested level ascending with nulls first -
/// whatever the channel's own flags; a descending channel negates that
/// result. Returns <0, 0, >0.
int compareSortKeys(
    const SortKey& lhs,
    const SortKey& rhs,
    const std::vector<TypePtr>& types,
    const std::vector<CompareFlags>& flags);

/// Encodes row 'row' of 'encoder's batch into a fresh row value: the buffer
/// is sized by 'fixedRowSize' when the row type is fixed-width, else by the
/// encoder's rowSize(row); it is zero-filled (the null bitmap relies on
/// it) and filled by one serialize call, whose size must match the buffer.
CompactRowValuePtr encodeCompactRow(
    const row::CompactRow& encoder,
    std::optional<int32_t> fixedRowSize,
    vector_size_t row);

/// Decodes the row values back into one row vector of 'rowType' (output
/// k is values[k]); the strings land in the output's own buffers, so the
/// result does not refer to the values. 'values' must be non-empty and
/// hold no null pointer.
RowVectorPtr decodeCompactRows(
    const std::vector<CompactRowValuePtr>& values,
    const RowTypePtr& rowType,
    memory::MemoryPool* pool);

} // namespace facebook::velox::stateful
