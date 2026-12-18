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

#include <algorithm>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include <folly/ScopeGuard.h>
#include <rocksdb/db.h>
#include <rocksdb/merge_operator.h>
#include <rocksdb/write_batch.h>

#include "velox/common/memory/ByteStream.h"
#include "velox/exec/Aggregate.h"
#include "velox/exec/RowContainer.h"
#include "velox/experimental/stateful/state/State.h"
#include "velox/experimental/stateful/state/rocksdb/RocksDBStateKeySpace.h"
#include "velox/serializers/PrestoSerializer.h"

namespace facebook::velox::stateful {

/// A state entry is addressed by its operator, state name, key group,
/// serialized namespace and complete serialized key. Only bytes are kept in
/// RocksDB and in the aggregation write batch; key handles stay batch scoped.
class RocksDBEntries {
 public:
  RocksDBEntries(
      rocksdb::DB& db,
      rocksdb::ColumnFamilyHandle& columnFamily,
      const rocksdb::ReadOptions& readOptions,
      const rocksdb::WriteOptions& writeOptions,
      std::string_view operatorId,
      const StateMeta& meta,
      std::shared_ptr<RocksDBStateKeySpace> keySpace,
      std::shared_ptr<NamespaceSerializer> nsSerializer,
      uint32_t startKeyGroup,
      uint32_t numKeyGroups)
      : db_(db),
        columnFamily_(columnFamily),
        readOptions_(readOptions),
        writeOptions_(writeOptions),
        keySpace_(std::move(keySpace)),
        nsSerializer_(std::move(nsSerializer)),
        startKeyGroup_(startKeyGroup),
        endKeyGroup_(startKeyGroup + numKeyGroups),
        statePrefix_("velox-keyed-state-v1") {
    CheckpointWriter writer(statePrefix_);
    writer.writeBytes(operatorId);
    writer.writeBytes(meta.name);
    // Map entries include a user key after the key and namespace.
    writer.writeUInt8(
        meta.stateKind == StateKind::MAP ? kMapEntryFormat
                                        : kKeyNamespaceFormat);
  }

  std::string id(const Namespace& ns, const StateKeyHandle& key) const {
    const auto bytes = keySpace_->keyBytes(key);
    return makeKey(key.keyGroup(), nsSerializer_->serialize(ns), bytes);
  }

  std::optional<std::string> find(
      const Namespace& ns,
      const StateKeyHandle& key) const {
    return findById(id(ns, key));
  }

  std::optional<std::string> findById(std::string_view id) const {
    std::string payload;
    auto status = db_.Get(readOptions_, &columnFamily_, slice(id), &payload);
    if (status.IsNotFound()) {
      return std::nullopt;
    }
    checkStatus(status);
    return payload;
  }

  void put(
      const Namespace& ns,
      const StateKeyHandle& key,
      std::string_view payload) {
    putById(id(ns, key), payload);
  }

  void putById(std::string_view id, std::string_view payload) {
    checkStatus(
        db_.Put(writeOptions_, &columnFamily_, slice(id), slice(payload)));
  }

  void checkListMergeOperator() const {
    const auto mergeOperator = db_.GetOptions(&columnFamily_).merge_operator;
    VELOX_CHECK(
        mergeOperator &&
            std::string_view(mergeOperator->Name()) ==
                "StringAppendTESTOperator",
        "RocksDB ListState column family '{}' requires Flink's stringappendtest merge operator",
        columnFamily_.GetName());
  }

  void merge(
      const Namespace& ns,
      const StateKeyHandle& key,
      std::string_view operand) {
    checkStatus(db_.Merge(
        writeOptions_, &columnFamily_, slice(id(ns, key)), slice(operand)));
  }

  void addToBatch(
      rocksdb::WriteBatch& batch,
      std::string_view id,
      std::string_view payload) {
    checkStatus(batch.Put(&columnFamily_, slice(id), slice(payload)));
  }

  void deleteFromBatch(rocksdb::WriteBatch& batch, std::string_view id) {
    checkStatus(batch.Delete(&columnFamily_, slice(id)));
  }

  void writeBatch(rocksdb::WriteBatch& batch) {
    checkStatus(db_.Write(writeOptions_, &batch));
  }

  void erase(const Namespace& ns, const StateKeyHandle& key) {
    eraseById(id(ns, key));
  }

  void eraseById(std::string_view id) {
    checkStatus(db_.Delete(writeOptions_, &columnFamily_, slice(id)));
  }

  template <typename Visitor>
  void forEachWithPrefix(std::string_view prefix, const Visitor& visit) const {
    auto options = readOptions_;
    options.total_order_seek = true;
    options.prefix_same_as_start = false;
    std::unique_ptr<rocksdb::Iterator> iter(
        db_.NewIterator(options, &columnFamily_));
    for (iter->Seek(slice(prefix));
         iter->Valid() && iter->key().starts_with(slice(prefix));
         iter->Next()) {
      const auto key = iter->key();
      const auto value = iter->value();
      visit(
          std::string_view(key.data(), key.size()),
          std::string_view(value.data(), value.size()));
    }
    checkStatus(iter->status());
  }

  void clear() {
    // A database or column family can be shared. Limit deletion to the
    // registered key-group range of this state.
    rocksdb::WriteBatch batch;
    for (uint32_t group = startKeyGroup_; group < endKeyGroup_; ++group) {
      auto prefix = groupPrefix(group);
      auto end = prefix;
      ++end.back();
      checkStatus(batch.DeleteRange(&columnFamily_, slice(prefix), slice(end)));
    }
    writeBatch(batch);
  }

 private:
  static constexpr uint8_t kKeyNamespaceFormat = 0;
  static constexpr uint8_t kMapEntryFormat = 1;

  static rocksdb::Slice slice(std::string_view bytes) {
    return {bytes.data(), bytes.size()};
  }

  static void checkStatus(const rocksdb::Status& status) {
    VELOX_CHECK(
        status.ok(), "RocksDB state operation failed: {}", status.ToString());
  }

  std::string groupPrefix(uint32_t group) const {
    VELOX_CHECK(
        group >= startKeyGroup_ && group < endKeyGroup_,
        "Key group {} is outside this backend's range [{}, {})",
        group,
        startKeyGroup_,
        endKeyGroup_);
    // Flink's RocksDB snapshots and rescale range operations read the
    // key group from a one- or two-byte big-endian prefix.
    std::string prefix;
    if (keySpace_->maxParallelism() > 128) {
      prefix.push_back(static_cast<char>(group >> 8));
    }
    prefix.push_back(static_cast<char>(group & 0xff));
    prefix += statePrefix_;
    return prefix;
  }

  std::string makeKey(uint32_t group, std::string_view ns, std::string_view key)
      const {
    auto bytes = groupPrefix(group);
    CheckpointWriter writer(bytes);
    writer.writeBytes(ns);
    writer.writeBytes(key);
    return bytes;
  }

  rocksdb::DB& db_;
  rocksdb::ColumnFamilyHandle& columnFamily_;
  const rocksdb::ReadOptions readOptions_;
  const rocksdb::WriteOptions writeOptions_;
  std::shared_ptr<RocksDBStateKeySpace> keySpace_;
  std::shared_ptr<NamespaceSerializer> nsSerializer_;
  const uint32_t startKeyGroup_;
  const uint32_t endKeyGroup_;
  std::string statePrefix_;
};

template <typename Storage>
class FlinkManagedRocksDBStorage : public Storage {
 protected:
  using Storage::Storage;

  void snapshotKeyGroup(int32_t, CheckpointWriter&) final {
    VELOX_UNSUPPORTED("Flink snapshots the shared RocksDB instance");
  }

  void restoreEntry(int32_t, CheckpointReader&) final {
    VELOX_UNSUPPORTED("Flink restores the shared RocksDB instance");
  }
};

class RocksDBValueStateStorage
    : public FlinkManagedRocksDBStorage<ValueStateStorage> {
 public:
  RocksDBValueStateStorage(
      StateMeta meta,
      RocksDBEntries entries,
      TypeSerializerPtr valueSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer)
      : FlinkManagedRocksDBStorage<ValueStateStorage>(std::move(nsSerializer)),
        valueSerializer_(std::move(valueSerializer)),
        entries_(std::move(entries)) {
    setMeta(std::move(meta));
  }

  /// The stored handle, nullptr on a miss.
  std::shared_ptr<const void> value(
      const StateKeyHandle& key,
      const Namespace& ns) override {
    checkNamespace(ns);
    const auto entry = entries_.find(ns, key);
    return !entry.has_value() ? nullptr
                              : valueSerializer_->deserializeTypeErased(*entry);
  }

  /// A null handle clears the entry (the typed face's null update).
  void update(
      const StateKeyHandle& key,
      const Namespace& ns,
      std::shared_ptr<const void> value) override {
    checkNamespace(ns);
    if (value == nullptr) {
      entries_.erase(ns, key);
      return;
    }
    entries_.put(ns, key, valueSerializer_->serializeTypeErased(value));
  }

  void remove(const StateKeyHandle& key, const Namespace& ns) override {
    checkNamespace(ns);
    entries_.erase(ns, key);
  }

  void clear() override {
    entries_.clear();
  }

 private:
  const TypeSerializerPtr valueSerializer_;
  RocksDBEntries entries_;
};

/// Each Put or Merge supplies an element count followed by framed elements.
/// Flink's merge operator joins those segments with commas, allowing existing
/// single-segment lists to receive new merge operands.
class RocksDBListStateStorage
    : public FlinkManagedRocksDBStorage<ListStateStorage> {
 public:
  using List = std::vector<std::shared_ptr<const void>>;

  RocksDBListStateStorage(
      StateMeta meta,
      RocksDBEntries entries,
      TypeSerializerPtr elementSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer)
      : FlinkManagedRocksDBStorage<ListStateStorage>(std::move(nsSerializer)),
        elementSerializer_(std::move(elementSerializer)),
        entries_(std::move(entries)) {
    entries_.checkListMergeOperator();
    setMeta(std::move(meta));
  }

  List get(const StateKeyHandle& key, const Namespace& ns) override {
    checkNamespace(ns);
    const auto entry = entries_.find(ns, key);
    return !entry.has_value() ? List{} : decode(*entry);
  }

  void add(
      const StateKeyHandle& key,
      const Namespace& ns,
      std::shared_ptr<const void> value) override {
    checkNamespace(ns);
    std::string operand;
    CheckpointWriter writer(operand);
    writer.writeInt32(1);
    writer.writeBytes(elementSerializer_->serializeTypeErased(value));
    entries_.merge(ns, key, operand);
  }

  void update(const StateKeyHandle& key, const Namespace& ns, List values)
      override {
    checkNamespace(ns);
    if (values.empty()) {
      entries_.erase(ns, key);
      return;
    }
    entries_.put(ns, key, encode(values));
  }

  void remove(const StateKeyHandle& key, const Namespace& ns) override {
    checkNamespace(ns);
    entries_.erase(ns, key);
  }

  void clear() override {
    entries_.clear();
  }

 private:
  List decode(const std::string& payload) const {
    List list;
    if (payload.empty()) {
      return list;
    }
    CheckpointReader reader(payload.data(), payload.size());
    for (;;) {
      const auto size = reader.readInt32();
      VELOX_CHECK_GE(size, 0, "Corrupt RocksDB list: negative segment size");
      for (int32_t i = 0; i < size; ++i) {
        list.push_back(
            elementSerializer_->deserializeTypeErased(reader.readBytes()));
      }
      if (reader.atEnd()) {
        return list;
      }
      // The separator is only read between segments. Element bytes can
      // contain arbitrary bytes, including commas.
      VELOX_CHECK_EQ(
          reader.readUInt8(),
          static_cast<uint8_t>(','),
          "Corrupt RocksDB list: invalid merge separator");
    }
  }

  std::string encode(const List& list) const {
    std::string payload;
    CheckpointWriter writer(payload);
    VELOX_CHECK_LE(list.size(), std::numeric_limits<int32_t>::max());
    writer.writeInt32(static_cast<int32_t>(list.size()));
    for (const auto& element : list) {
      writer.writeBytes(elementSerializer_->serializeTypeErased(element));
    }
    return payload;
  }

  const TypeSerializerPtr elementSerializer_;
  RocksDBEntries entries_;
};

/// Each user key is appended to the (key, namespace) prefix. RocksDB stores
/// the serialized user value under that composite key.
class RocksDBMapStateStorage
    : public FlinkManagedRocksDBStorage<MapStateStorage> {
 public:
  using UserKey = std::shared_ptr<const void>;
  using UserValue = std::shared_ptr<const void>;

  RocksDBMapStateStorage(
      StateMeta meta,
      RocksDBEntries entries,
      TypeSerializerPtr userKeySerializer,
      TypeSerializerPtr userValueSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer)
      : FlinkManagedRocksDBStorage<MapStateStorage>(std::move(nsSerializer)),
        userKeySerializer_(std::move(userKeySerializer)),
        userValueSerializer_(std::move(userValueSerializer)),
        entries_(std::move(entries)) {
    setMeta(std::move(meta));
  }

  std::optional<UserValue> get(
      const StateKeyHandle& key,
      const Namespace& ns,
      const UserKey& userKey) override {
    checkNamespace(ns);
    const auto entry = entries_.findById(entryId(key, ns, userKey));
    if (!entry.has_value()) {
      return std::nullopt;
    }
    return userValueSerializer_->deserializeTypeErased(*entry);
  }

  void put(
      const StateKeyHandle& key,
      const Namespace& ns,
      UserKey userKey,
      UserValue value) override {
    checkNamespace(ns);
    entries_.putById(
        entryId(key, ns, userKey),
        userValueSerializer_->serializeTypeErased(value));
  }

  std::vector<std::pair<UserKey, UserValue>> entries(
      const StateKeyHandle& key,
      const Namespace& ns) override {
    checkNamespace(ns);
    const auto prefix = entries_.id(ns, key);
    std::vector<std::pair<UserKey, UserValue>> result;
    entries_.forEachWithPrefix(
        prefix, [&](std::string_view id, std::string_view value) {
          result.emplace_back(
              userKeySerializer_->deserializeTypeErased(
                  id.substr(prefix.size())),
              userValueSerializer_->deserializeTypeErased(value));
        });
    std::sort(result.begin(), result.end(), [&](const auto& a, const auto& b) {
      return userKeySerializer_->lessTypeErased(a.first, b.first);
    });
    return result;
  }

  void remove(
      const StateKeyHandle& key,
      const Namespace& ns,
      const UserKey& userKey) override {
    checkNamespace(ns);
    entries_.eraseById(entryId(key, ns, userKey));
  }

  void clear() override {
    entries_.clear();
  }

 private:
  std::string entryId(
      const StateKeyHandle& key,
      const Namespace& ns,
      const UserKey& userKey) const {
    auto id = entries_.id(ns, key);
    id += serializeUserKey(userKey);
    return id;
  }

  std::string serializeUserKey(const UserKey& userKey) const {
    // Match the heap map's equality for signed zero.
    const auto type = userKeySerializer_->runtimeType();
    if (type == typeid(float) && restoreTypeRef<float>(userKey) == 0) {
      static const auto zero = eraseType(0.0f);
      return userKeySerializer_->serializeTypeErased(zero);
    }
    if (type == typeid(double) && restoreTypeRef<double>(userKey) == 0) {
      static const auto zero = eraseType(0.0);
      return userKeySerializer_->serializeTypeErased(zero);
    }
    return userKeySerializer_->serializeTypeErased(userKey);
  }

  const TypeSerializerPtr userKeySerializer_;
  const TypeSerializerPtr userValueSerializer_;
  RocksDBEntries entries_;
};

class RocksDBAggregatingState
    : public FlinkManagedRocksDBStorage<AggregatingState> {
 public:
  RocksDBAggregatingState(
      StateMeta meta,
      RocksDBEntries entries,
      const AggregatingStateDescriptor& descriptor,
      std::shared_ptr<NamespaceSerializer> nsSerializer)
      : FlinkManagedRocksDBStorage<AggregatingState>(std::move(nsSerializer)),
        entries_(std::move(entries)),
        staging_(std::make_unique<exec::RowContainer>(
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

  bool get(
      const StateKeyHandle& key,
      const Namespace& ns,
      const RowCallback& read) override {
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

  void add(
      const StateKeyHandle& key,
      const Namespace& ns,
      const RowCallback& update) override {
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

  void mergeNamespaces(
      const StateKeyHandle& key,
      const Namespace& target,
      folly::Range<const Namespace* const*> sources,
      const MergeOperatorColumn& mergeOperatorColumn) override {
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

  void rows(
      folly::Range<const StateKeyHandle*> keys,
      const Namespace& ns,
      char** outRows,
      bool* created) override {
    checkNamespace(ns);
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
      const auto committed = entries_.findById(id);
      char* row = newOperatorRow();
      staged_.emplace(id, row);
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
  }

  char* row(const StateKeyHandle& key, const Namespace& ns) override {
    char* result;
    rows(folly::Range<const StateKeyHandle*>(&key, 1), ns, &result, nullptr);
    return result;
  }

  void remove(const StateKeyHandle& key, const Namespace& ns) override {
    checkNamespace(ns);
    entries_.erase(ns, key);
    dropStaged(entries_.id(ns, key));
  }

  void clear() override {
    entries_.clear();
    eraseStagedRows();
  }

  int32_t numOperatorColumns() const override {
    return static_cast<int32_t>(operatorColumnOffsets_.size());
  }

  int64_t readOperatorColumn(const char* row, int32_t column) const override {
    checkOperatorColumn(column);
    return *reinterpret_cast<const int64_t*>(
        row + operatorColumnOffsets_[column]);
  }

  void writeOperatorColumn(char* row, int32_t column, int64_t value) override {
    checkOperatorColumn(column);
    *reinterpret_cast<int64_t*>(row + operatorColumnOffsets_[column]) = value;
    // An operator column is never null: the write makes it non-null.
    bits::clearBit(
        row + operatorColumnNullBytes_[column],
        operatorColumnNullMasks_[column]);
  }

  /// Commit staged rows together. Keep them available for retry until the
  /// database accepts the write batch, then invalidate the row handles.
  void commit() {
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

 private:
  std::optional<std::string> latestPayload(const std::string& id) {
    if (auto it = staged_.find(id); it != staged_.end()) {
      return serializeRow(it->second);
    }
    return entries_.findById(id);
  }

  void checkOperatorColumn(int32_t column) const {
    VELOX_CHECK(
        column >= 0 &&
            column < static_cast<int32_t>(operatorColumnOffsets_.size()),
        "Operator column {} does not exist; the descriptor declared {}",
        column,
        operatorColumnOffsets_.size());
  }

  /// A fresh staging row with the operator columns at their declared
  /// initial values - RowContainer does not zero plain columns, so the
  /// state writes them explicitly, before the operator's init callback
  /// runs (the callback initializes accumulators and never touches these
  /// columns).
  char* newOperatorRow() {
    char* row = staging_->newRow();
    for (size_t i = 0; i < operatorColumnInitialValues_.size(); ++i) {
      writeOperatorColumn(
          row, static_cast<int32_t>(i), operatorColumnInitialValues_[i]);
    }
    return row;
  }

  /// Returns every staging row to the container and forgets them.
  void eraseStagedRows() {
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

  /// Returns staging row 'id' to the container; a miss is a no-op.
  void dropStaged(const std::string& id) {
    if (auto it = staged_.find(id); it != staged_.end()) {
      eraseRow(it->second);
      staged_.erase(it);
    }
  }

  void eraseRow(char* row) {
    staging_->eraseRows(folly::Range<char**>(&row, 1));
  }

  struct AccumulatorPayload {
    std::vector<VectorPtr> columns;
    std::vector<int64_t> operatorColumns;
  };

  AccumulatorPayload decodeRow(std::string_view payload) {
    AccumulatorPayload decoded;
    CheckpointReader reader(payload.data(), payload.size());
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
          &stream, pool_, accumulator.spillType(), &column, nullptr);
      decoded.columns.push_back(std::move(column));
    }

    // Operator columns are fixed-width int64 values after the framed columns.
    decoded.operatorColumns.resize(operatorColumnOffsets_.size());
    for (auto& value : decoded.operatorColumns) {
      value = reader.readInt64();
    }
    VELOX_CHECK(
        reader.atEnd(),
        "Corrupt checkpoint: trailing bytes in an accumulator payload");
    return decoded;
  }

  /// Rebuilds a committed entry into 'row' the way the heap state restores
  /// one: fresh accumulators through the init callback, then the
  /// intermediate columns merged in, then the operator columns
  /// backfilled; trailing bytes are refused.
  void materialize(char* row, std::string_view payload) {
    const auto decoded = decodeRow(payload);
    initializeRows_(&row, 1);
    mergeRow_(row, decoded.columns);
    for (int32_t i = 0; i < numOperatorColumns(); ++i) {
      writeOperatorColumn(row, i, decoded.operatorColumns[i]);
    }
  }

  void mergePayload(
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

  /// The heap payload format: per accumulator [4-byte little-endian
  /// length + presto-serde bytes], then per operator column one raw
  /// 8-byte little-endian int64.
  std::string serializeRow(const char* row) {
    char* rowPtr = const_cast<char*>(row);
    const folly::Range<char**> rows(&rowPtr, 1);
    std::string payload;
    CheckpointWriter writer(payload);
    for (const auto& accumulator : staging_->accumulators()) {
      VectorPtr intermediate =
          BaseVector::create(accumulator.spillType(), rows.size(), pool_);
      accumulator.extractForSpill(rows, intermediate);
      std::ostringstream output;
      serde_.serializeSingleColumn(intermediate, nullptr, pool_, &output);
      writer.writeBytes(output.str());
    }
    for (size_t i = 0; i < operatorColumnOffsets_.size(); ++i) {
      payload +=
          littleEndianBytes(readOperatorColumn(row, static_cast<int32_t>(i)));
    }
    return payload;
  }

  RocksDBEntries entries_;
  std::unique_ptr<exec::RowContainer> staging_;
  AggregatingStateDescriptor::InitRowsCallback initializeRows_;
  AggregatingStateDescriptor::MergeRowCallback mergeRow_;
  serializer::presto::PrestoVectorSerde serde_;
  memory::MemoryPool* pool_;
  const std::vector<int64_t> operatorColumnInitialValues_;
  std::vector<int32_t> operatorColumnOffsets_;
  std::vector<int32_t> operatorColumnNullBytes_;
  std::vector<uint8_t> operatorColumnNullMasks_;
  // The staged rows by entry id; the map's order is the commit order.
  std::map<std::string, char*> staged_;
};

} // namespace facebook::velox::stateful
