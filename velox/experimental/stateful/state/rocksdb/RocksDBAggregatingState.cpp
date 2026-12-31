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
#include "velox/experimental/stateful/state/rocksdb/RocksDBAggregatingState.h"

#include <sstream>
#include <utility>

#include <folly/ScopeGuard.h>
#include <rocksdb/write_batch.h>

#include "velox/common/memory/ByteStream.h"
#include "velox/exec/Aggregate.h"
#include "velox/experimental/stateful/state/StateByteStream.h"
#include "velox/vector/BaseVector.h"

namespace facebook::velox::stateful {

RocksDBAggregatingState::RocksDBAggregatingState(
    StateMeta meta,
    RocksDBEntries entries,
    const AggregatingStateDescriptor& descriptor,
    std::shared_ptr<NamespaceSerializer> nsSerializer)
    : RocksDBStorage<AggregatingState>(std::move(nsSerializer)),
      entries_(std::move(entries)),
      staging_(
          std::make_unique<exec::RowContainer>(
              // No key columns: keys live in RocksDB and the staging
              // rows host the accumulators and the operator columns.
              std::vector<TypePtr>{},
              true,
              descriptor.accumulators(),
              descriptor.operatorColumnTypes(),
              false,
              false,
              false,
              false,
              descriptor.memoryPool())),
      initializeRows_(descriptor.initializeRows()),
      mergeRow_(descriptor.mergeRow()),
      pool_(descriptor.memoryPool()),
      operatorColumnInitialValues_(descriptor.operatorColumnInitialValues()) {
  // The accumulator wiring is the heap state's: the functions get this
  // container's allocator and their columns' offsets.
  const auto& aggregates = descriptor.aggregates();
  for (size_t i = 0; i < aggregates.size(); ++i) {
    aggregates[i]->setAllocator(&staging_->stringAllocator());
    const auto column = staging_->columnAt(static_cast<int32_t>(i));
    aggregates[i]->setOffsets(
        column.offset(),
        column.nullByte(),
        column.nullMask(),
        column.initializedByte(),
        column.initializedMask(),
        staging_->rowSizeOffset());
  }
  for (size_t i = 0; i < operatorColumnInitialValues_.size(); ++i) {
    const auto column =
        staging_->columnAt(static_cast<int32_t>(aggregates.size() + i));
    operatorColumnOffsets_.push_back(column.offset());
    operatorColumnNullBytes_.push_back(column.nullByte());
    operatorColumnNullMasks_.push_back(column.nullMask());
  }
  setMeta(std::move(meta));
}

bool RocksDBAggregatingState::get(
    const StateKeyHandle& key,
    const Namespace& ns,
    const RowCallback& read) {
  checkNamespace(ns);
  const auto id = entries_.id(ns, key);
  if (auto it = staged_.find(id); it != staged_.end()) {
    read(it->second);
    return true;
  }
  const auto payload = entries_.findById(id);
  if (!payload) {
    return false;
  }
  char* row = newOperatorRow();
  SCOPE_EXIT {
    eraseRow(row);
  };
  materialize(row, *payload);
  read(row);
  return true;
}

void RocksDBAggregatingState::add(
    const StateKeyHandle& key,
    const Namespace& ns,
    const RowCallback& update) {
  checkNamespace(ns);
  const auto id = entries_.id(ns, key);
  const auto payload = latestPayload(id);
  char* row = newOperatorRow();
  SCOPE_EXIT {
    eraseRow(row);
  };
  if (payload) {
    materialize(row, *payload);
  } else {
    initializeRows_(&row, 1);
  }
  update(row);
  entries_.putById(id, serializeRow(row));
  dropStaged(id);
}

void RocksDBAggregatingState::mergeNamespaces(
    const StateKeyHandle& key,
    const Namespace& target,
    folly::Range<const Namespace* const*> sources,
    const MergeOperatorColumn& mergeOperatorColumn) {
  checkNamespace(target);
  const auto distinctSources = distinctMergeSources(sources);
  if (distinctSources.empty()) {
    return;
  }
  const auto targetId = entries_.id(target, key);
  char* result = newOperatorRow();
  SCOPE_EXIT {
    eraseRow(result);
  };
  bool foundSource = false;
  bool targetIsSource = false;
  std::vector<std::string> removedIds;
  for (const auto* source : distinctSources) {
    auto id = entries_.id(*source, key);
    targetIsSource |= id == targetId;
    const auto payload = latestPayload(id);
    if (!payload) {
      continue;
    }
    if (foundSource) {
      mergePayload(result, *payload, mergeOperatorColumn);
    } else {
      materialize(result, *payload);
      foundSource = true;
    }
    if (id != targetId) {
      removedIds.push_back(std::move(id));
    }
  }
  if (removedIds.empty()) {
    return;
  }
  if (!targetIsSource) {
    if (const auto payload = latestPayload(targetId)) {
      mergePayload(result, *payload, mergeOperatorColumn);
    }
  }

  rocksdb::WriteBatch batch;
  entries_.addToBatch(batch, targetId, serializeRow(result));
  for (const auto& id : removedIds) {
    entries_.deleteFromBatch(batch, id);
  }
  entries_.writeBatch(batch);
  dropStaged(targetId);
  for (const auto& id : removedIds) {
    dropStaged(id);
  }
}

void RocksDBAggregatingState::rows(
    folly::Range<const StateKeyHandle*> keys,
    const Namespace& ns,
    char** outRows,
    bool* created) {
  checkNamespace(ns);
  std::map<std::string, char*> pending;
  auto cleanup = folly::makeGuard([&] {
    for (const auto& entry : pending) {
      if (entry.second) {
        eraseRow(entry.second);
      }
    }
  });
  std::vector<char*> newRows;
  for (size_t i = 0; i < keys.size(); ++i) {
    const auto id = entries_.id(ns, keys[i]);
    if (auto it = staged_.find(id); it != staged_.end()) {
      outRows[i] = it->second;
      if (created) {
        created[i] = false;
      }
      continue;
    }
    auto [it, inserted] = pending.try_emplace(id, nullptr);
    if (!inserted) {
      outRows[i] = it->second;
      if (created) {
        created[i] = false;
      }
      continue;
    }
    const auto committed = entries_.findById(id);
    char* row = newOperatorRow();
    it->second = row;
    outRows[i] = row;
    if (created) {
      created[i] = !committed.has_value();
    }
    if (!committed.has_value()) {
      newRows.push_back(row);
    } else {
      materialize(row, *committed);
    }
  }
  if (!newRows.empty()) {
    initializeRows_(newRows.data(), newRows.size());
  }
  staged_.merge(pending);
}

char* RocksDBAggregatingState::row(
    const StateKeyHandle& key,
    const Namespace& ns) {
  char* result;
  rows(folly::Range<const StateKeyHandle*>(&key, 1), ns, &result, nullptr);
  return result;
}

void RocksDBAggregatingState::remove(
    const StateKeyHandle& key,
    const Namespace& ns) {
  checkNamespace(ns);
  entries_.erase(ns, key);
  dropStaged(entries_.id(ns, key));
}

void RocksDBAggregatingState::clear() {
  entries_.clear();
  eraseStagedRows();
}

int32_t RocksDBAggregatingState::numOperatorColumns() const {
  return static_cast<int32_t>(operatorColumnOffsets_.size());
}

int64_t RocksDBAggregatingState::readOperatorColumn(
    const char* row,
    int32_t column) const {
  checkOperatorColumn(column);
  return loadOperatorColumn(row, operatorColumnOffsets_[column]);
}

void RocksDBAggregatingState::writeOperatorColumn(
    char* row,
    int32_t column,
    int64_t value) {
  checkOperatorColumn(column);
  storeOperatorColumn(
      row,
      operatorColumnOffsets_[column],
      operatorColumnNullBytes_[column],
      operatorColumnNullMasks_[column],
      value);
}

void RocksDBAggregatingState::commit() {
  if (staged_.empty()) {
    return;
  }
  rocksdb::WriteBatch batch;
  for (const auto& [id, row] : staged_) {
    entries_.addToBatch(batch, id, serializeRow(row));
  }
  entries_.writeBatch(batch);
  eraseStagedRows();
}

std::optional<std::string> RocksDBAggregatingState::latestPayload(
    const std::string& id) {
  if (auto it = staged_.find(id); it != staged_.end()) {
    return serializeRow(it->second);
  }
  return entries_.findById(id);
}

void RocksDBAggregatingState::checkOperatorColumn(int32_t column) const {
  VELOX_CHECK(
      column >= 0 &&
          column < static_cast<int32_t>(operatorColumnOffsets_.size()),
      "Operator column {} does not exist; the descriptor declared {}",
      column,
      operatorColumnOffsets_.size());
}

char* RocksDBAggregatingState::newOperatorRow() {
  char* row = staging_->newRow();
  for (size_t i = 0; i < operatorColumnInitialValues_.size(); ++i) {
    writeOperatorColumn(
        row, static_cast<int32_t>(i), operatorColumnInitialValues_[i]);
  }
  return row;
}

void RocksDBAggregatingState::eraseStagedRows() {
  std::vector<char*> rows;
  rows.reserve(staged_.size());
  for (const auto& [id, row] : staged_) {
    rows.push_back(row);
  }
  if (!rows.empty()) {
    staging_->eraseRows(folly::Range<char**>(rows.data(), rows.size()));
  }
  staged_.clear();
}

void RocksDBAggregatingState::dropStaged(const std::string& id) {
  if (auto it = staged_.find(id); it != staged_.end()) {
    eraseRow(it->second);
    staged_.erase(it);
  }
}

void RocksDBAggregatingState::eraseRow(char* row) {
  staging_->eraseRows(folly::Range<char**>(&row, 1));
}

RocksDBAggregatingState::AccumulatorPayload RocksDBAggregatingState::decodeRow(
    std::string_view payload) {
  AccumulatorPayload decoded;
  StateByteReader reader(payload.data(), payload.size());
  decoded.columns.reserve(staging_->accumulators().size());
  for (const auto& accumulator : staging_->accumulators()) {
    const auto data = reader.readBytes();
    ByteRange range{
        reinterpret_cast<uint8_t*>(const_cast<char*>(data.data())),
        static_cast<int64_t>(data.size()),
        0};
    BufferInputStream stream(std::vector<ByteRange>{{range}});
    VectorPtr column;
    serde_.deserializeSingleColumn(
        &stream, pool_, accumulator.spillType(), &column, &serdeOptions_);
    decoded.columns.push_back(std::move(column));
  }

  // Operator columns are fixed-width int64 values after the framed columns.
  decoded.operatorColumns.resize(operatorColumnOffsets_.size());
  for (auto& value : decoded.operatorColumns) {
    value = reader.readInt64();
  }
  VELOX_CHECK(
      reader.atEnd(),
      "Corrupt RocksDB state: trailing bytes in an accumulator payload");
  return decoded;
}

void RocksDBAggregatingState::materialize(char* row, std::string_view payload) {
  const auto decoded = decodeRow(payload);
  initializeRows_(&row, 1);
  mergeRow_(row, decoded.columns);
  for (int32_t i = 0; i < numOperatorColumns(); ++i) {
    writeOperatorColumn(row, i, decoded.operatorColumns[i]);
  }
}

void RocksDBAggregatingState::mergePayload(
    char* row,
    std::string_view payload,
    const MergeOperatorColumn& mergeOperatorColumn) {
  const auto decoded = decodeRow(payload);
  VELOX_CHECK(
      decoded.operatorColumns.empty() || mergeOperatorColumn,
      "Merging aggregating state with operator columns requires a column merge function");
  mergeRow_(row, decoded.columns);
  for (int32_t i = 0; i < numOperatorColumns(); ++i) {
    writeOperatorColumn(
        row,
        i,
        mergeOperatorColumn(
            i, readOperatorColumn(row, i), decoded.operatorColumns[i]));
  }
}

std::string RocksDBAggregatingState::serializeRow(const char* row) {
  char* rowPtr = const_cast<char*>(row);
  const folly::Range<char**> rows(&rowPtr, 1);
  std::string payload;
  StateByteWriter writer(payload);
  for (const auto& accumulator : staging_->accumulators()) {
    VectorPtr intermediate =
        BaseVector::create(accumulator.spillType(), rows.size(), pool_);
    accumulator.extractForSpill(rows, intermediate);
    std::ostringstream output;
    serde_.serializeSingleColumn(intermediate, &serdeOptions_, pool_, &output);
    writer.writeBytes(output.str());
  }
  for (size_t i = 0; i < operatorColumnOffsets_.size(); ++i) {
    writer.writeInt64(readOperatorColumn(row, static_cast<int32_t>(i)));
  }
  return payload;
}

} // namespace facebook::velox::stateful
