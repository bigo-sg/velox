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
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <rocksdb/db.h>
#include <rocksdb/merge_operator.h>
#include <rocksdb/write_batch.h>

#include "velox/experimental/stateful/state/State.h"
#include "velox/experimental/stateful/state/StateByteStream.h"
#include "velox/experimental/stateful/state/rocksdb/RocksDBStateKeySpace.h"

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
      std::string_view flinkOperatorId,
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
        statePrefix_(
            operatorId.empty() ? "velox-keyed-state-v1"
                               : "velox-operator-keyed-state-v1"),
        entryFormat_(
            meta.stateKind == StateKind::MAP ? kMapEntryFormat
                                             : kKeyNamespaceFormat),
        registeredGroups_(numKeyGroups, false) {
    StateByteWriter writer(statePrefix_);
    writer.writeBytes(flinkOperatorId);
    if (!operatorId.empty()) {
      writer.writeBytes(operatorId);
    }
    writer.writeBytes(meta.name);
    if (meta.stateKind == StateKind::LIST) {
      checkListMergeOperator();
    }
    StateByteWriter schema(schemaPayload_);
    schema.writeUInt8(kSchemaVersion);
    schema.writeUInt8(static_cast<uint8_t>(meta.stateKind));
    schema.writeUInt32(keySpace_->maxParallelism());
    schema.writeBytes(keySpace_->keySerializer()->schemaId());
    schema.writeUInt32(meta.namespaceKind);
    schema.writeBytes(meta.namespaceType.schemaId);
    schema.writeBytes(meta.namespaceKeySchemaId);
    schema.writeBytes(meta.valueSchemaId);
    schema.writeUInt32(meta.valueTypes.size());
    for (const auto& type : meta.valueTypes) {
      schema.writeBytes(type.schemaId);
    }
    if (meta.stateKind == StateKind::MAP) {
      schema.writeBytes(meta.mapKeyEqualitySchemaId);
      schema.writeUInt8(meta.canonicalMapKeyEncoding);
    }
    schemaRegistration_ = acquireSchemaRegistration(meta.name);
    validateSchema(meta.name);
  }

  std::string id(const Namespace& ns, const StateKeyHandle& key) const {
    const auto bytes = keySpace_->keyBytes(key);
    return makeKey(key.keyGroup(), nsSerializer_->serializeKey(ns), bytes);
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
    ensureSchema(id);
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
    const auto entry = id(ns, key);
    ensureSchema(entry);
    checkStatus(
        db_.Merge(writeOptions_, &columnFamily_, slice(entry), slice(operand)));
  }

  void addToBatch(
      rocksdb::WriteBatch& batch,
      std::string_view id,
      std::string_view payload) {
    ensureSchema(id);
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
      if (!visit(
              std::string_view(key.data(), key.size()),
              std::string_view(value.data(), value.size()))) {
        break;
      }
    }
    checkStatus(iter->status());
  }

  void clear() {
    // A database or column family can be shared. Limit deletion to the
    // registered key-group range of this state.
    rocksdb::WriteBatch batch;
    for (uint32_t group = startKeyGroup_; group < endKeyGroup_; ++group) {
      auto prefix = groupPrefix(group);
      prefix.push_back(entryFormat_);
      auto end = prefix;
      ++end.back();
      checkStatus(batch.DeleteRange(&columnFamily_, slice(prefix), slice(end)));
    }
    writeBatch(batch);
  }

 private:
  static constexpr uint8_t kKeyNamespaceFormat = 0;
  static constexpr uint8_t kMapEntryFormat = 1;
  static constexpr uint8_t kSchemaFormat = 2;
  static constexpr uint8_t kSchemaVersion = 1;

  struct SchemaRegistration {
    const rocksdb::DB* db;
    uint32_t columnFamilyId;
    std::string statePrefix;
    std::string schema;
  };

  std::shared_ptr<const SchemaRegistration> acquireSchemaRegistration(
      const std::string& stateName) const {
    // RocksDB allows one writable DB instance per path. Keep live storages
    // for the same state on a shared schema even before any group is written.
    static std::mutex mutex;
    static std::vector<std::weak_ptr<const SchemaRegistration>> registrations;
    const std::lock_guard<std::mutex> lock(mutex);
    registrations.erase(
        std::remove_if(
            registrations.begin(),
            registrations.end(),
            [](const auto& registration) { return registration.expired(); }),
        registrations.end());
    const auto columnFamilyId = columnFamily_.GetID();
    for (const auto& weak : registrations) {
      if (const auto active = weak.lock(); active && active->db == &db_ &&
          active->columnFamilyId == columnFamilyId &&
          active->statePrefix == statePrefix_) {
        VELOX_CHECK(
            active->schema == schemaPayload_,
            "Incompatible RocksDB schema for state '{}' already open in this database",
            stateName);
        return active;
      }
    }
    auto registration = std::make_shared<const SchemaRegistration>(
        SchemaRegistration{&db_, columnFamilyId, statePrefix_, schemaPayload_});
    registrations.push_back(registration);
    return registration;
  }

  static rocksdb::Slice slice(std::string_view bytes) {
    return {bytes.data(), bytes.size()};
  }

  static void checkStatus(const rocksdb::Status& status) {
    VELOX_CHECK(
        status.ok(), "RocksDB state operation failed: {}", status.ToString());
  }

  void validateSchema(const std::string& stateName) {
    auto options = readOptions_;
    options.total_order_seek = true;
    options.prefix_same_as_start = false;
    std::unique_ptr<rocksdb::Iterator> iter(
        db_.NewIterator(options, &columnFamily_));
    for (uint32_t group = startKeyGroup_; group < endKeyGroup_; ++group) {
      const auto prefix = groupPrefix(group);
      auto schemaKey = prefix;
      schemaKey.push_back(kSchemaFormat);
      if (const auto stored = findById(schemaKey)) {
        VELOX_CHECK(
            *stored == schemaPayload_,
            "Incompatible RocksDB schema for state '{}' in key group {}",
            stateName,
            group);
        registeredGroups_[group - startKeyGroup_] = true;
        continue;
      }
      iter->Seek(slice(prefix));
      checkStatus(iter->status());
      VELOX_CHECK(
          !iter->Valid() || !iter->key().starts_with(slice(prefix)),
          "Missing RocksDB schema for existing state '{}' in key group {}",
          stateName,
          group);
    }
  }

  void ensureSchema(std::string_view id) {
    // The Flink key-group prefix lets the metadata move with its state when
    // Flink restores a different key-group range. Record it before the first
    // write in a group so a failed write can leave a schema but no data.
    size_t group = static_cast<uint8_t>(id.front());
    const bool wideGroup = keySpace_->maxParallelism() > 128;
    if (wideGroup) {
      group = (group << 8) | static_cast<uint8_t>(id[1]);
    }
    if (!registeredGroups_[group - startKeyGroup_]) {
      std::string schemaKey(
          id.substr(0, (wideGroup ? 2 : 1) + statePrefix_.size()));
      schemaKey.push_back(kSchemaFormat);
      checkStatus(db_.Put(
          writeOptions_,
          &columnFamily_,
          slice(schemaKey),
          slice(schemaPayload_)));
      registeredGroups_[group - startKeyGroup_] = true;
    }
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
    StateByteWriter writer(bytes);
    writer.writeUInt8(entryFormat_);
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
  const uint8_t entryFormat_;
  std::string schemaPayload_;
  std::vector<bool> registeredGroups_;
  std::shared_ptr<const SchemaRegistration> schemaRegistration_;
};

template <typename Storage>
class RocksDBStorage : public Storage {
 protected:
  using Storage::Storage;

  void snapshotKeyGroup(int32_t, CheckpointWriter&) final {
    VELOX_UNSUPPORTED("Flink snapshots the shared RocksDB instance");
  }

  void restoreEntry(int32_t, CheckpointReader&) final {
    VELOX_UNSUPPORTED("Flink restores the shared RocksDB instance");
  }
};

class RocksDBValueStateStorage : public RocksDBStorage<ValueStateStorage> {
 public:
  RocksDBValueStateStorage(
      StateMeta meta,
      RocksDBEntries entries,
      TypeSerializerPtr valueSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer)
      : RocksDBStorage<ValueStateStorage>(std::move(nsSerializer)),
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
class RocksDBListStateStorage : public RocksDBStorage<ListStateStorage> {
 public:
  using List = std::vector<std::shared_ptr<const void>>;

  RocksDBListStateStorage(
      StateMeta meta,
      RocksDBEntries entries,
      TypeSerializerPtr elementSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer)
      : RocksDBStorage<ListStateStorage>(std::move(nsSerializer)),
        elementSerializer_(std::move(elementSerializer)),
        entries_(std::move(entries)) {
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
    StateByteWriter writer(operand);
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
    StateByteReader reader(payload.data(), payload.size());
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
    StateByteWriter writer(payload);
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
class RocksDBMapStateStorage : public RocksDBStorage<MapStateStorage> {
 public:
  using UserKey = std::shared_ptr<const void>;
  using UserValue = std::shared_ptr<const void>;

  const TypeSerializerPtr& userKeySerializer() const override {
    return userKeySerializer_;
  }

  RocksDBMapStateStorage(
      StateMeta meta,
      RocksDBEntries entries,
      TypeSerializerPtr userKeySerializer,
      TypeSerializerPtr userValueSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer)
      : RocksDBStorage<MapStateStorage>(std::move(nsSerializer)),
        userKeySerializer_(std::move(userKeySerializer)),
        userValueSerializer_(std::move(userValueSerializer)),
        entries_(std::move(entries)),
        canonicalUserKeys_(meta.canonicalMapKeyEncoding) {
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
              canonicalUserKeys_ ? userKeySerializer_->deserializeCanonicalKey(
                                       id.substr(prefix.size()))
                                 : userKeySerializer_->deserializeTypeErased(
                                       id.substr(prefix.size())),
              userValueSerializer_->deserializeTypeErased(value));
          return true;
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
    auto prefix = entries_.id(ns, key);
    if (canonicalUserKeys_) {
      prefix += userKeySerializer_->serializeCanonicalKey(userKey);
    } else {
      std::optional<std::string> match;
      entries_.forEachWithPrefix(
          prefix, [&](std::string_view id, std::string_view) {
            const auto storedKey = userKeySerializer_->deserializeTypeErased(
                id.substr(prefix.size()));
            if (userKeySerializer_->lessTypeErased(storedKey, userKey) ||
                userKeySerializer_->lessTypeErased(userKey, storedKey)) {
              return true;
            }
            match.emplace(id);
            return false;
          });
      if (match) {
        return std::move(*match);
      }
      prefix += userKeySerializer_->serializeTypeErased(userKey);
    }
    return prefix;
  }

  const TypeSerializerPtr userKeySerializer_;
  const TypeSerializerPtr userValueSerializer_;
  RocksDBEntries entries_;
  const bool canonicalUserKeys_;
};

} // namespace facebook::velox::stateful
