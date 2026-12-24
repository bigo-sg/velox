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

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "velox/exec/RowContainer.h"
#include "velox/experimental/stateful/state/rocksdb/RocksDBStateStorage.h"
#include "velox/serializers/PrestoSerializer.h"

namespace facebook::velox::stateful {

class RocksDBAggregatingState : public RocksDBStorage<AggregatingState> {
 public:
  RocksDBAggregatingState(
      StateMeta meta,
      RocksDBEntries entries,
      const AggregatingStateDescriptor& descriptor,
      std::shared_ptr<NamespaceSerializer> nsSerializer);

  bool get(
      const StateKeyHandle& key,
      const Namespace& ns,
      const RowCallback& read) override;

  void add(
      const StateKeyHandle& key,
      const Namespace& ns,
      const RowCallback& update) override;

  void mergeNamespaces(
      const StateKeyHandle& key,
      const Namespace& target,
      folly::Range<const Namespace* const*> sources,
      const MergeOperatorColumn& mergeOperatorColumn) override;

  void rows(
      folly::Range<const StateKeyHandle*> keys,
      const Namespace& ns,
      char** outRows,
      bool* created) override;

  char* row(const StateKeyHandle& key, const Namespace& ns) override;

  void remove(const StateKeyHandle& key, const Namespace& ns) override;

  void clear() override;

  int32_t numOperatorColumns() const override;

  int64_t readOperatorColumn(const char* row, int32_t column) const override;

  void writeOperatorColumn(char* row, int32_t column, int64_t value) override;

  /// Commit staged rows together. Keep them available for retry until the
  /// database accepts the write batch, then invalidate the row handles.
  void commit();

 private:
  std::optional<std::string> latestPayload(const std::string& id);

  void checkOperatorColumn(int32_t column) const;

  /// A fresh staging row with the operator columns at their declared
  /// initial values - RowContainer does not zero plain columns, so the
  /// state writes them explicitly, before the operator's init callback
  /// runs (the callback initializes accumulators and never touches these
  /// columns).
  char* newOperatorRow();

  /// Returns every staging row to the container and forgets them.
  void eraseStagedRows();

  /// Returns staging row 'id' to the container; a miss is a no-op.
  void dropStaged(const std::string& id);

  void eraseRow(char* row);

  struct AccumulatorPayload {
    std::vector<VectorPtr> columns;
    std::vector<int64_t> operatorColumns;
  };

  AccumulatorPayload decodeRow(std::string_view payload);

  /// Rebuilds a committed entry into 'row' the way the heap state restores
  /// one: fresh accumulators through the init callback, then the
  /// intermediate columns merged in, then the operator columns
  /// backfilled; trailing bytes are refused.
  void materialize(char* row, std::string_view payload);

  void mergePayload(
      char* row,
      std::string_view payload,
      const MergeOperatorColumn& mergeOperatorColumn);

  /// The heap payload format: per accumulator [4-byte little-endian
  /// length + presto-serde bytes], then per operator column one raw
  /// 8-byte little-endian int64.
  std::string serializeRow(const char* row);

  RocksDBEntries entries_;
  std::unique_ptr<exec::RowContainer> staging_;
  AggregatingStateDescriptor::InitRowsCallback initializeRows_;
  AggregatingStateDescriptor::MergeRowCallback mergeRow_;
  serializer::presto::PrestoVectorSerde serde_;
  const serializer::presto::PrestoVectorSerde::PrestoOptions serdeOptions_{
      true,
      common::CompressionKind::CompressionKind_NONE};
  memory::MemoryPool* pool_;
  const std::vector<int64_t> operatorColumnInitialValues_;
  std::vector<int32_t> operatorColumnOffsets_;
  std::vector<int32_t> operatorColumnNullBytes_;
  std::vector<uint8_t> operatorColumnNullMasks_;
  // The staged rows by entry id; the map's order is the commit order.
  std::map<std::string, char*> staged_;
};

} // namespace facebook::velox::stateful
