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
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <folly/Range.h>
#include <folly/ScopeGuard.h>

#include "velox/common/base/Exceptions.h"
#include "velox/common/memory/ByteStream.h"
#include "velox/exec/Aggregate.h"
#include "velox/exec/RowContainer.h"
#include "velox/exec/VectorHasher.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/KeyColumnCodec.h"
#include "velox/experimental/stateful/state/KeyedStateBackend.h"
#include "velox/experimental/stateful/state/Namespace.h"
#include "velox/experimental/stateful/state/NamespaceSerializer.h"
#include "velox/experimental/stateful/state/State.h"
#include "velox/experimental/stateful/state/StateDescriptor.h"
#include "velox/experimental/stateful/state/StateKeyHandle.h"
#include "velox/experimental/stateful/state/StateKeySpace.h"
#include "velox/experimental/stateful/state/StateRegistry.h"
#include "velox/serializers/PrestoSerializer.h"
#include "velox/type/Type.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::stateful {

/// A second key space for the contract suite: keys addressed by encoded
/// bytes, sharing nothing with the heap's key space. Every key is still a
/// StateKeyHandle, so the typed states, the registry and the operator code are
/// the same as on the heap - only the ops behind the handle differ. This is
/// the shape a RocksDB backend's key space will have (its handles will be
/// views into a per-batch encoding buffer); here the encoded bytes are
/// interned for the backend's life, which keeps the double simple. Test
/// only: no RocksDB, no spill, no reclaim (keys are never retired).
///
/// The physical key is the key columns encoded column-wise (KeyColumnCodec,
/// the same bytes the heap writes into a checkpoint), interned in a set
/// whose node addresses are stable, so a handle is a pointer into the set.
/// The hash and key group come from the same stable hasher chain the heap
/// uses, so a key's group is the same under both backends.
class ByteKeyOps : public StateKeyOps {
 public:
  ByteKeyOps(
      std::vector<TypePtr> keyTypes,
      uint32_t maxParallelism,
      memory::MemoryPool* pool)
      : keyTypes_(std::move(keyTypes)),
        maxParallelism_(maxParallelism),
        pool_(pool),
        codec_(keyTypes_, pool) {
    for (auto i = 0; i < keyTypes_.size(); ++i) {
      hashers_.push_back(exec::VectorHasher::create(keyTypes_[i], i));
    }
  }

  const std::vector<TypePtr>& keyTypes() const {
    return keyTypes_;
  }

  /// Interns 'bytes' and returns the key over it. The key group is
  /// recomputed from the decoded columns, as the heap's restore door does.
  StateKeyHandle intern(std::string bytes) const {
    const auto& stored = *keys_.insert(std::move(bytes)).first;
    return keyOf(&stored);
  }

  /// The key over an interned byte string: hash from the stable chain over
  /// the decoded columns.
  StateKeyHandle keyOf(const std::string* bytes) const {
    if (keyTypes_.empty()) {
      // Global state: the one key, in key group 0 as under the heap.
      return StateKeyHandle(this, bytes, 0, 0);
    }
    const auto columns = codec_.decodeToColumns(*bytes);
    const auto keyInput = std::make_shared<RowVector>(
        pool_,
        ROW(makeNames(keyTypes_.size()), std::vector<TypePtr>(keyTypes_)),
        BufferPtr(nullptr),
        1,
        std::vector<VectorPtr>(columns));
    SelectivityVector rows(1);
    raw_vector<uint64_t> hashes;
    hashes.resize(1);
    for (auto i = 0; i < hashers_.size(); ++i) {
      hashers_[i]->decode(*keyInput->childAt(i), rows);
      hashers_[i]->hash(rows, i > 0, hashes);
    }
    return StateKeyHandle(
        this,
        bytes,
        hashes[0],
        static_cast<uint32_t>(hashes[0] % maxParallelism_));
  }

  /// Encodes row 'row' of the probe input's key columns into this key
  /// space's bytes (the codec's column-wise framing).
  std::string encodeColumns(
      const std::vector<VectorPtr>& keyColumns,
      vector_size_t row) const {
    std::string bytes;
    codec_.encodeRow(keyColumns, row, bytes);
    return bytes;
  }

  // StateKeyOps:
  bool equalHandles(const void* lhs, const void* rhs) const override {
    return *static_cast<const std::string*>(lhs) ==
        *static_cast<const std::string*>(rhs);
  }

  std::string serialize(const void* handle) const override {
    return *static_cast<const std::string*>(handle);
  }

  StateKeyHandle deserialize(std::string_view bytes) const override {
    // The bytes are this key space's own encoding: interned as is.
    return intern(std::string(bytes));
  }

  void extractKeyColumn(
      folly::Range<const StateKeyHandle*> keys,
      folly::Range<const vector_size_t*> rowNumbers,
      column_index_t keyColumn,
      vector_size_t resultOffset,
      const VectorPtr& result) const override {
    if (keyTypes_.empty()) {
      // Global state has no key columns to read back.
      return;
    }
    for (auto rowNumber : rowNumbers) {
      VELOX_CHECK(
          rowNumber < static_cast<vector_size_t>(keys.size()),
          "extractKeyColumn position {} is past the end of the keys ({})",
          rowNumber,
          keys.size());
    }
    // One decoded key per requested position: the column's one-row vector
    // is copied into the result at the position's row.
    for (size_t i = 0; i < rowNumbers.size(); ++i) {
      const auto rowNumber = rowNumbers[i];
      if (rowNumber < 0) {
        // A negative position writes null, as RowContainer::extractColumn
        // does.
        result->setNull(resultOffset + i, true);
        continue;
      }
      const auto& key = keys[rowNumber];
      VELOX_CHECK(
          key.ops() == this,
          "extractKeyColumn received a key of another key space");
      const auto columns = codec_.decodeToColumns(
          *static_cast<const std::string*>(key.handle()));
      result->copy(columns[keyColumn].get(), resultOffset + i, 0, 1);
    }
  }

 private:
  static std::vector<std::string> makeNames(size_t n) {
    std::vector<std::string> names;
    for (auto i = 0; i < n; ++i) {
      names.push_back("c" + std::to_string(i));
    }
    return names;
  }

  const std::vector<TypePtr> keyTypes_;
  const uint32_t maxParallelism_;
  memory::MemoryPool* pool_;
  const KeyColumnCodec codec_;
  std::vector<std::unique_ptr<exec::VectorHasher>> hashers_;
  // The interned key bytes; set nodes are stable, so a handle (a pointer
  // into the set) stays valid for the ops' lifetime.
  mutable std::set<std::string> keys_;
};

/// The byte-keyed key space: probe encodes the batch's key columns into
/// bytes (the codec) and interns the distinct ones, deduping by bytes. No
/// key table, no refcounts: the interned bytes live as long as the backend.
class ByteKeySpace : public StateKeySpace {
 public:
  ByteKeySpace(
      std::vector<TypePtr> keyTypes,
      uint32_t maxParallelism,
      memory::MemoryPool* pool)
      : ops_(std::make_unique<ByteKeyOps>(
            std::move(keyTypes),
            maxParallelism,
            pool)),
        maxParallelism_(maxParallelism),
        keySerializer_(std::make_unique<StateKeySerializer>(
            ops_.get(),
            "bytes" + codecLogicalSchema())) {}

  void probe(
      vector_size_t numInput,
      std::vector<VectorPtr> keyColumns,
      ProbeResult& out) override {
    out.clear();
    out.numInput = numInput;
    if (ops_->keyTypes().empty()) {
      // Global state: the one empty key.
      if (numInput > 0) {
        out.distinctKeys.push_back(ops_->intern(std::string()));
        out.repRow.push_back(0);
      }
      out.distinctOf.assign(numInput, 0);
      return;
    }
    std::unordered_map<std::string, vector_size_t> bytesToDistinct;
    out.distinctOf.resize(numInput);
    for (vector_size_t row = 0; row < numInput; ++row) {
      const auto bytes = ops_->encodeColumns(keyColumns, row);
      auto [iter, inserted] =
          bytesToDistinct.emplace(bytes, out.distinctKeys.size());
      if (inserted) {
        out.distinctKeys.push_back(ops_->intern(std::move(bytes)));
        out.repRow.push_back(row);
      }
      out.distinctOf[row] = iter->second;
    }
  }

  void extractKeyColumn(
      folly::Range<const StateKeyHandle*> keys,
      folly::Range<const vector_size_t*> rowNumbers,
      column_index_t keyColumn,
      vector_size_t resultOffset,
      const VectorPtr& result) override {
    ops_->extractKeyColumn(keys, rowNumbers, keyColumn, resultOffset, result);
  }

  std::vector<TypePtr> keyTypes() const override {
    return ops_->keyTypes();
  }

  uint32_t maxParallelism() const override {
    return maxParallelism_;
  }

  const StateKeyOps* ops() const override {
    return ops_.get();
  }

  std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer() override {
    return keySerializer_;
  }

 private:
  std::string codecLogicalSchema() {
    std::string joined;
    for (const auto& keyType : ops_->keyTypes()) {
      if (!joined.empty()) {
        joined += ",";
      }
      joined += keyType->toString();
    }
    return "(" + joined + ")";
  }

  std::unique_ptr<ByteKeyOps> ops_;
  const uint32_t maxParallelism_;
  std::shared_ptr<StateKeySerializer> keySerializer_;
};

/// The committed entry of a byte-keyed storage: the namespace bytes, the
/// key (an interned StateKeyHandle) and the payload. The key group rides on
/// the key, so the per-key-group snapshot needs no extra tag.
struct ByteEntry {
  std::string ns;
  StateKeyHandle key;
  std::string payload;
};

/// The committed entries of one byte-keyed storage, by entry id (the
/// length-prefixed namespace bytes followed by the key bytes): the
/// storage's StateStorage plane - per-key-group snapshot, per-entry
/// restore - runs over this map, writing the heap entry frames (namespace,
/// key, payload) and reading them back through the key space's serializer,
/// which interns the restored key. The payload is the storage's own
/// business; this class never looks into it.
class ByteEntries {
 public:
  ByteEntries(
      std::shared_ptr<ByteKeySpace> index,
      std::shared_ptr<NamespaceSerializer> nsSerializer)
      : index_(std::move(index)),
        keySerializer_(index_->keySerializer()),
        nsSerializer_(std::move(nsSerializer)) {}

  /// The committed entry of (ns, key), or nullptr on a miss.
  const ByteEntry* find(const Namespace& ns, const StateKeyHandle& key) const {
    return findById(idOf(nsSerializer_->serialize(ns), key));
  }

  const ByteEntry* findById(const std::string& id) const {
    const auto it = entries_.find(id);
    return it == entries_.end() ? nullptr : &it->second;
  }

  /// Stores 'payload' under (ns, key); an earlier entry is replaced, as a
  /// StateMap's put replaces.
  void
  put(const Namespace& ns, const StateKeyHandle& key, std::string payload) {
    const auto nsBytes = nsSerializer_->serialize(ns);
    entries_[idOf(nsBytes, key)] = ByteEntry{nsBytes, key, std::move(payload)};
  }

  /// Drops the entry of (ns, key); a miss is a no-op.
  void erase(const Namespace& ns, const StateKeyHandle& key) {
    entries_.erase(idOf(nsSerializer_->serialize(ns), key));
  }

  void clear() {
    entries_.clear();
  }

  /// The id of an entry: its length-prefixed namespace bytes, then its key
  /// bytes, so no namespace bytes can run into the key's.
  static std::string idOf(
      const std::string& nsBytes,
      const StateKeyHandle& key) {
    return littleEndianBytes(static_cast<uint32_t>(nsBytes.size())) + nsBytes +
        *static_cast<const std::string*>(key.handle());
  }

  void snapshotKeyGroup(int32_t keyGroupId, CheckpointWriter& writer) const {
    const auto countPosition = writer.writeInt32Placeholder();
    int32_t entryCount = 0;
    for (const auto& [id, entry] : entries_) {
      if (entry.key.keyGroup() != static_cast<uint32_t>(keyGroupId)) {
        continue;
      }
      writeEntryFrames(
          writer,
          entry.ns,
          keySerializer_->serialize(entry.key),
          entry.payload);
      ++entryCount;
    }
    writer.patchInt32(countPosition, entryCount);
  }

  /// Reads one entry and stores it under its (namespace, key); a duplicate
  /// key overwrites the earlier entry, as in Flink. The key group is
  /// cross-checked against the block label. Returns the stored entry.
  ByteEntry& restoreEntry(int32_t keyGroupId, CheckpointReader& reader) {
    const auto frames = readEntryFrames(reader);
    const auto key = keySerializer_->deserialize(frames.key);
    checkEntryKeyGroup(key, keyGroupId);
    const std::string ns(frames.ns);
    auto& entry = entries_[idOf(ns, key)];
    entry = ByteEntry{ns, key, std::string(frames.payload)};
    return entry;
  }

 private:
  // Keeps the key space alive as long as the entries hold handles into
  // it: the interned key bytes live in the key space's ops.
  std::shared_ptr<ByteKeySpace> index_;
  std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer_;
  std::shared_ptr<NamespaceSerializer> nsSerializer_;
  // Committed entries by id; the map's order is the snapshot order.
  std::map<std::string, ByteEntry> entries_;
};

/// Value storage over the byte map: the payload is the erased value's
/// serialized bytes.
class ByteValueStateStorage : public ValueStateStorage {
 public:
  ByteValueStateStorage(
      StateMeta meta,
      std::shared_ptr<ByteKeySpace> index,
      TypeSerializerPtr valueSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer)
      : ValueStateStorage(nsSerializer),
        valueSerializer_(std::move(valueSerializer)),
        entries_(std::move(index), std::move(nsSerializer)) {
    setMeta(std::move(meta));
  }

  /// The stored handle, nullptr on a miss.
  std::shared_ptr<const void> value(
      const StateKeyHandle& key,
      const Namespace& ns) override {
    checkNamespace(ns);
    const auto* entry = entries_.find(ns, key);
    return entry == nullptr
        ? nullptr
        : valueSerializer_->deserializeTypeErased(entry->payload);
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

  // StateStorage:
  void snapshotKeyGroup(int32_t keyGroupId, CheckpointWriter& writer) override {
    entries_.snapshotKeyGroup(keyGroupId, writer);
  }

  void restoreEntry(int32_t keyGroupId, CheckpointReader& reader) override {
    entries_.restoreEntry(keyGroupId, reader);
  }

 private:
  const TypeSerializerPtr valueSerializer_;
  ByteEntries entries_;
};

/// List storage: the payload is the heap list payload (count + framed
/// elements).
class ByteListStateStorage : public ListStateStorage {
 public:
  using List = std::vector<std::shared_ptr<const void>>;

  ByteListStateStorage(
      StateMeta meta,
      std::shared_ptr<ByteKeySpace> index,
      TypeSerializerPtr elementSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer)
      : ListStateStorage(nsSerializer),
        elementSerializer_(std::move(elementSerializer)),
        entries_(std::move(index), std::move(nsSerializer)) {
    setMeta(std::move(meta));
  }

  List get(const StateKeyHandle& key, const Namespace& ns) override {
    checkNamespace(ns);
    const auto* entry = entries_.find(ns, key);
    return entry == nullptr ? List{} : decode(entry->payload);
  }

  void add(
      const StateKeyHandle& key,
      const Namespace& ns,
      std::shared_ptr<const void> value) override {
    checkNamespace(ns);
    const auto* entry = entries_.find(ns, key);
    List list = entry == nullptr ? List{} : decode(entry->payload);
    list.push_back(std::move(value));
    entries_.put(ns, key, encode(list));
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

  // StateStorage:
  void snapshotKeyGroup(int32_t keyGroupId, CheckpointWriter& writer) override {
    entries_.snapshotKeyGroup(keyGroupId, writer);
  }

  void restoreEntry(int32_t keyGroupId, CheckpointReader& reader) override {
    entries_.restoreEntry(keyGroupId, reader);
  }

 private:
  List decode(const std::string& payload) const {
    List list;
    if (payload.empty()) {
      return list;
    }
    CheckpointReader reader(payload.data(), payload.size());
    const auto size = reader.readInt32();
    VELOX_CHECK_GE(size, 0, "Corrupt checkpoint: negative list size {}", size);
    list.reserve(size);
    for (int32_t i = 0; i < size; ++i) {
      list.push_back(
          elementSerializer_->deserializeTypeErased(reader.readBytes()));
    }
    VELOX_CHECK(
        reader.atEnd(), "Corrupt checkpoint: trailing bytes in a list payload");
    return list;
  }

  std::string encode(const List& list) const {
    std::string payload;
    CheckpointWriter writer(payload);
    writer.writeInt32(static_cast<int32_t>(list.size()));
    for (const auto& element : list) {
      writer.writeBytes(elementSerializer_->serializeTypeErased(element));
    }
    return payload;
  }

  const TypeSerializerPtr elementSerializer_;
  ByteEntries entries_;
};

/// Map storage: the payload is the heap map payload (count + framed UK/UV
/// pairs, in the UK serializer's order).
class ByteMapStateStorage : public MapStateStorage {
 public:
  using UserKey = std::shared_ptr<const void>;
  using UserValue = std::shared_ptr<const void>;

  /// The user-key order of the stored map: the user key serializer's.
  struct ErasedLess {
    explicit ErasedLess(TypeSerializerPtr serializer)
        : serializer_(std::move(serializer)) {}
    bool operator()(const UserKey& a, const UserKey& b) const {
      return serializer_->lessTypeErased(a, b);
    }
    const TypeSerializerPtr serializer_;
  };

  using Map = std::map<UserKey, UserValue, ErasedLess>;

  const TypeSerializerPtr& userKeySerializer() const override {
    return userKeySerializer_;
  }

  ByteMapStateStorage(
      StateMeta meta,
      std::shared_ptr<ByteKeySpace> index,
      TypeSerializerPtr userKeySerializer,
      TypeSerializerPtr userValueSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer)
      : MapStateStorage(nsSerializer),
        userKeySerializer_(std::move(userKeySerializer)),
        userValueSerializer_(std::move(userValueSerializer)),
        entries_(std::move(index), std::move(nsSerializer)) {
    setMeta(std::move(meta));
  }

  std::optional<UserValue> get(
      const StateKeyHandle& key,
      const Namespace& ns,
      const UserKey& userKey) override {
    checkNamespace(ns);
    const auto* entry = entries_.find(ns, key);
    if (entry == nullptr) {
      return std::nullopt;
    }
    const auto map = decode(entry->payload);
    const auto it = map.find(userKey);
    return it == map.end() ? std::nullopt
                           : std::optional<UserValue>(it->second);
  }

  void put(
      const StateKeyHandle& key,
      const Namespace& ns,
      UserKey userKey,
      UserValue value) override {
    checkNamespace(ns);
    const auto* entry = entries_.find(ns, key);
    auto map =
        entry == nullptr ? decode(std::string()) : decode(entry->payload);
    map[std::move(userKey)] = std::move(value);
    entries_.put(ns, key, encode(map));
  }

  std::vector<std::pair<UserKey, UserValue>> entries(
      const StateKeyHandle& key,
      const Namespace& ns) override {
    checkNamespace(ns);
    const auto* entry = entries_.find(ns, key);
    if (entry == nullptr) {
      return {};
    }
    auto map = decode(entry->payload);
    return {map.begin(), map.end()};
  }

  void remove(
      const StateKeyHandle& key,
      const Namespace& ns,
      const UserKey& userKey) override {
    checkNamespace(ns);
    const auto* entry = entries_.find(ns, key);
    if (entry == nullptr) {
      return;
    }
    auto map = decode(entry->payload);
    map.erase(userKey);
    if (map.empty()) {
      entries_.erase(ns, key);
    } else {
      entries_.put(ns, key, encode(map));
    }
  }

  void clear() override {
    entries_.clear();
  }

  // StateStorage:
  void snapshotKeyGroup(int32_t keyGroupId, CheckpointWriter& writer) override {
    entries_.snapshotKeyGroup(keyGroupId, writer);
  }

  void restoreEntry(int32_t keyGroupId, CheckpointReader& reader) override {
    entries_.restoreEntry(keyGroupId, reader);
  }

 private:
  Map decode(const std::string& payload) const {
    Map map{ErasedLess(userKeySerializer_)};
    if (payload.empty()) {
      return map;
    }
    CheckpointReader reader(payload.data(), payload.size());
    const auto size = reader.readInt32();
    VELOX_CHECK_GE(size, 0, "Corrupt checkpoint: negative map size {}", size);
    for (int32_t i = 0; i < size; ++i) {
      // Read the key bytes and the value bytes in two sequenced statements:
      // the reader is stateful, and emplacing two deserializeTypeErased(
      // reader.readBytes()) calls in one expression leaves their evaluation
      // order to the compiler. A value-first order (as x86_64 GCC chooses)
      // reads every pair swapped, corrupting the map.
      const auto keyBytes = reader.readBytes();
      const auto valueBytes = reader.readBytes();
      map.emplace(
          userKeySerializer_->deserializeTypeErased(keyBytes),
          userValueSerializer_->deserializeTypeErased(valueBytes));
    }
    VELOX_CHECK(
        reader.atEnd(), "Corrupt checkpoint: trailing bytes in a map payload");
    return map;
  }

  std::string encode(const Map& map) const {
    std::string payload;
    CheckpointWriter writer(payload);
    writer.writeInt32(static_cast<int32_t>(map.size()));
    for (const auto& [userKey, userValue] : map) {
      writer.writeBytes(userKeySerializer_->serializeTypeErased(userKey));
      writer.writeBytes(userValueSerializer_->serializeTypeErased(userValue));
    }
    return payload;
  }

  const TypeSerializerPtr userKeySerializer_;
  const TypeSerializerPtr userValueSerializer_;
  ByteEntries entries_;
};

/// Aggregating state over serialized entries: rows() stages the entries
/// an operator works on in a RowContainer (materializing a committed
/// entry back into a row, or creating a fresh row) and commit() writes the
/// staged rows back into the map and drops them. Unlike the heap state,
/// which commits in place, this makes commit() an observable step and
/// every row handle handed out before a commit() invalid after it - the
/// two properties the backend contract test pins. The payload bytes are
/// the heap format (per accumulator one [length + presto-serde bytes]
/// frame, then per operator column one raw int64), the row layout and the
/// restore path (fresh accumulators, intermediates merged in, operator
/// columns backfilled, trailing bytes refused) the heap state's. Void
/// namespace only.
class ByteAggregatingState : public AggregatingState {
 public:
  ByteAggregatingState(
      StateMeta meta,
      std::shared_ptr<ByteKeySpace> index,
      const AggregatingStateDescriptor& descriptor,
      std::shared_ptr<NamespaceSerializer> nsSerializer)
      : AggregatingState(std::move(nsSerializer)),
        entries_(std::move(index), nsSerializer_),
        staging_(std::make_unique<exec::RowContainer>(
            // No key columns: keys live in the entry map and the staging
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
    VELOX_CHECK_EQ(
        nsSerializer_->kind(),
        kVoidNamespaceKind,
        "The byte-keyed test backend stores aggregating state under the void namespace only");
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
    const auto id = ByteEntries::idOf(nsSerializer_->serialize(ns), key);
    if (auto it = staged_.find(id); it != staged_.end()) {
      read(it->second.row);
      return true;
    }
    const auto* entry = entries_.findById(id);
    if (!entry) {
      return false;
    }
    char* row = newOperatorRow();
    SCOPE_EXIT {
      staging_->eraseRows({&row, 1});
    };
    materialize(row, entry->payload);
    read(row);
    return true;
  }

  void add(
      const StateKeyHandle& key,
      const Namespace& ns,
      const RowCallback& update) override {
    checkNamespace(ns);
    const auto id = ByteEntries::idOf(nsSerializer_->serialize(ns), key);
    char* row = newOperatorRow();
    SCOPE_EXIT {
      staging_->eraseRows({&row, 1});
    };
    if (auto it = staged_.find(id); it != staged_.end()) {
      materialize(row, serializeRow(it->second.row));
    } else if (const auto* entry = entries_.findById(id)) {
      materialize(row, entry->payload);
    } else {
      initializeRows_(&row, 1);
    }
    update(row);
    entries_.put(ns, key, serializeRow(row));
    dropStaged(id);
  }

  void mergeNamespaces(
      const StateKeyHandle& /*key*/,
      const Namespace& target,
      folly::Range<const Namespace* const*> sources,
      const MergeOperatorColumn& /*mergeOperatorColumn*/) override {
    // Every valid source is the same void namespace as the target.
    checkNamespace(target);
    for (const auto* source : sources) {
      if (source) {
        checkNamespace(*source);
      }
    }
  }

  void rows(
      folly::Range<const StateKeyHandle*> keys,
      const Namespace& ns,
      char** outRows,
      bool* created) override {
    checkNamespace(ns);
    const auto nsBytes = nsSerializer_->serialize(ns);
    std::vector<char*> newRows;
    for (size_t i = 0; i < keys.size(); ++i) {
      const auto id = ByteEntries::idOf(nsBytes, keys[i]);
      if (auto it = staged_.find(id); it != staged_.end()) {
        outRows[i] = it->second.row;
        if (created) {
          created[i] = false;
        }
        continue;
      }
      const auto* committed = entries_.findById(id);
      char* row = newOperatorRow();
      staged_[id] = StagedRow{keys[i], row};
      outRows[i] = row;
      if (created) {
        created[i] = committed == nullptr;
      }
      if (committed == nullptr) {
        newRows.push_back(row);
      } else {
        materialize(row, committed->payload);
      }
    }
    if (!newRows.empty()) {
      initializeRows_(newRows.data(), newRows.size());
    }
  }

  char* row(const StateKeyHandle& key, const Namespace& ns) override {
    checkNamespace(ns);
    const auto id = ByteEntries::idOf(nsSerializer_->serialize(ns), key);
    if (auto it = staged_.find(id); it != staged_.end()) {
      return it->second.row;
    }
    const auto* committed = entries_.findById(id);
    char* row = newOperatorRow();
    staged_[id] = StagedRow{key, row};
    if (committed == nullptr) {
      initializeRows_(&row, 1);
    } else {
      materialize(row, committed->payload);
    }
    return row;
  }

  void remove(const StateKeyHandle& key, const Namespace& ns) override {
    checkNamespace(ns);
    entries_.erase(ns, key);
    dropStaged(ByteEntries::idOf(nsSerializer_->serialize(ns), key));
  }

  void clear() override {
    eraseStagedRows();
    entries_.clear();
  }

  int32_t numOperatorColumns() const override {
    return static_cast<int32_t>(operatorColumnOffsets_.size());
  }

  int64_t readOperatorColumn(const char* row, int32_t column) const override {
    checkOperatorColumn(column);
    return loadOperatorColumn(row, operatorColumnOffsets_[column]);
  }

  void writeOperatorColumn(char* row, int32_t column, int64_t value) override {
    checkOperatorColumn(column);
    storeOperatorColumn(
        row,
        operatorColumnOffsets_[column],
        operatorColumnNullBytes_[column],
        operatorColumnNullMasks_[column],
        value);
  }

  /// Writes the staged rows into the entry map and drops the staging rows:
  /// from here on the entries live in committed form, and every handle
  /// handed out before is invalid.
  void commit() {
    for (const auto& [id, staged] : staged_) {
      entries_.put(VoidNamespace{}, staged.key, serializeRow(staged.row));
    }
    eraseStagedRows();
  }

  // StateStorage: the snapshot and restore planes write and read the
  // committed map; the backend commits before it walks the states.
  void snapshotKeyGroup(int32_t keyGroupId, CheckpointWriter& writer) override {
    entries_.snapshotKeyGroup(keyGroupId, writer);
  }

  void restoreEntry(int32_t keyGroupId, CheckpointReader& reader) override {
    entries_.restoreEntry(keyGroupId, reader);
  }

 private:
  /// A row handed out by rows() / row() and not yet committed: the key it
  /// belongs to (a committed entry's key lives in its ByteEntry) and the
  /// staging row itself.
  struct StagedRow {
    StateKeyHandle key;
    char* row;
  };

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
    for (const auto& [id, staged] : staged_) {
      rows.push_back(staged.row);
    }
    if (!rows.empty()) {
      staging_->eraseRows(folly::Range<char**>(rows.data(), rows.size()));
    }
    staged_.clear();
  }

  /// Returns staging row 'id' to the container; a miss is a no-op.
  void dropStaged(const std::string& id) {
    if (auto it = staged_.find(id); it != staged_.end()) {
      char* row = it->second.row;
      staging_->eraseRows(folly::Range<char**>(&row, 1));
      staged_.erase(it);
    }
  }

  /// Rebuilds a committed entry into 'row' the way the heap state restores
  /// one: fresh accumulators through the init callback, then the
  /// intermediate columns merged in, then the operator columns
  /// backfilled; trailing bytes are refused.
  void materialize(char* row, const std::string& payload) {
    std::vector<VectorPtr> columns;
    size_t offset = 0;
    for (const auto& accumulator : staging_->accumulators()) {
      VELOX_CHECK_LE(
          offset + sizeof(uint32_t),
          payload.size(),
          "Corrupt checkpoint: truncated accumulator column frame");
      const auto size =
          littleEndianValue<uint32_t>(payload.substr(offset, sizeof(uint32_t)));
      offset += sizeof(uint32_t);
      VELOX_CHECK_LE(
          offset + size,
          payload.size(),
          "Corrupt checkpoint: truncated accumulator column frame");
      const auto data = payload.substr(offset, size);
      offset += size;
      ByteRange range{
          reinterpret_cast<uint8_t*>(const_cast<char*>(data.data())),
          static_cast<int64_t>(size),
          0};
      BufferInputStream stream(std::vector<ByteRange>{{range}});
      VectorPtr column;
      serde_.deserializeSingleColumn(
          &stream, pool_, accumulator.spillType(), &column, nullptr);
      columns.push_back(std::move(column));
    }
    std::vector<int64_t> operatorColumns(operatorColumnOffsets_.size());
    for (auto& value : operatorColumns) {
      VELOX_CHECK_LE(
          offset + sizeof(int64_t),
          payload.size(),
          "Corrupt checkpoint: truncated operator column frame");
      value =
          littleEndianValue<int64_t>(payload.substr(offset, sizeof(int64_t)));
      offset += sizeof(int64_t);
    }
    VELOX_CHECK_EQ(
        offset,
        payload.size(),
        "Corrupt checkpoint: trailing bytes in an accumulator payload");
    initializeRows_(&row, 1);
    mergeRow_(row, columns);
    for (size_t i = 0; i < operatorColumns.size(); ++i) {
      writeOperatorColumn(row, static_cast<int32_t>(i), operatorColumns[i]);
    }
  }

  /// The heap payload format: per accumulator [4-byte little-endian
  /// length + presto-serde bytes], then per operator column one raw
  /// 8-byte little-endian int64.
  std::string serializeRow(const char* row) {
    char* rowPtr = const_cast<char*>(row);
    const folly::Range<char**> rows(&rowPtr, 1);
    std::string payload;
    for (const auto& accumulator : staging_->accumulators()) {
      VectorPtr intermediate =
          BaseVector::create(accumulator.spillType(), rows.size(), pool_);
      accumulator.extractForSpill(rows, intermediate);
      std::ostringstream output;
      serde_.serializeSingleColumn(intermediate, nullptr, pool_, &output);
      const auto bytes = output.str();
      payload += littleEndianBytes(static_cast<uint32_t>(bytes.size()));
      payload += bytes;
    }
    for (size_t i = 0; i < operatorColumnOffsets_.size(); ++i) {
      payload +=
          littleEndianBytes(readOperatorColumn(row, static_cast<int32_t>(i)));
    }
    return payload;
  }

  ByteEntries entries_;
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
  std::map<std::string, StagedRow> staged_;
};

/// The byte-keyed backend: the key space, the registry of byte storages
/// and the checkpoint plane over per-key-group blocks in the heap layout
/// (header, key schema id, schema table, one block per key group with one
/// count-headed block per state, CRC trailer), so the contract suite's
/// streams have the same shape under both backends.
class ByteKeyedStateBackend : public KeyedStateBackend {
 public:
  ByteKeyedStateBackend(
      std::vector<TypePtr> keyTypes,
      uint32_t maxParallelism,
      uint32_t startKeyGroup,
      uint32_t numKeyGroups,
      memory::MemoryPool* pool)
      : index_(std::make_shared<ByteKeySpace>(
            std::move(keyTypes),
            maxParallelism,
            pool)),
        keySerializer_(index_->keySerializer()),
        maxParallelism_(maxParallelism),
        startKeyGroup_(startKeyGroup),
        numKeyGroups_(numKeyGroups) {
    VELOX_CHECK(numKeyGroups > 0, "numKeyGroups must be greater than 0");
  }

  StateKeySpace& keySpace() override {
    return *index_;
  }

  uint32_t maxParallelism() const override {
    return maxParallelism_;
  }

  uint32_t startKeyGroup() const override {
    return startKeyGroup_;
  }

  uint32_t numKeyGroups() const override {
    return numKeyGroups_;
  }

  uint64_t skippedNonOverlappingStreams() const {
    return skippedNonOverlappingStreams_;
  }

  /// Lands every staged row of every aggregating storage: the contract's
  /// observable commit step.
  void commit() override {
    for (auto& state : registry_.statesByName()) {
      if (auto* aggregating =
              dynamic_cast<ByteAggregatingState*>(state.get())) {
        aggregating->commit();
      }
    }
  }

  /// The byte backend never retires interned keys.
  void reclaim() override {}

  // The pre-generic, fixed-type interface of the base, kept only for the
  // operators not migrated to the typed API; not a feature on this backend.
  std::shared_ptr<MapState<uint32_t, int, RowVectorPtr, int>>
  getOrCreateMapState(StateDescriptor& /*stateDescriptor*/) override {
    VELOX_NYI("getOrCreateMapState is not available on the byte-keyed backend");
  }

  std::shared_ptr<ListState<uint32_t, int64_t, RowVectorPtr>>
  getOrCreateListState(StateDescriptor& /*stateDescriptor*/) override {
    VELOX_NYI(
        "getOrCreateListState is not available on the byte-keyed backend");
  }

  std::shared_ptr<ValueState<int64_t, int64_t, RowVectorPtr>>
  getOrCreateValueState(StateDescriptor& /*stateDescriptor*/) override {
    VELOX_NYI(
        "getOrCreateValueState is not available on the byte-keyed backend");
  }

  std::shared_ptr<ValueState<uint32_t, TimeWindow, RowVectorPtr>>
  getOrCreateGroupValueState(StateDescriptor& /*stateDescriptor*/) override {
    VELOX_NYI(
        "getOrCreateGroupValueState is not available on the byte-keyed backend");
  }

  std::shared_ptr<MapState<uint32_t, int, TimeWindow, TimeWindow>>
  getOrCreateGroupMapState(StateDescriptor& /*stateDescriptor*/) override {
    VELOX_NYI(
        "getOrCreateGroupMapState is not available on the byte-keyed backend");
  }

  std::shared_ptr<MapState<uint32_t, int, uint32_t, RowVectorPtr>>
  getOrCreateRankMapState(StateDescriptor& /*stateDescriptor*/) override {
    VELOX_NYI(
        "getOrCreateRankMapState is not available on the byte-keyed backend");
  }

  std::shared_ptr<InternalTimerService<int64_t, int64_t>> createTimerService(
      Triggerable<int64_t, int64_t>* /*triggerable*/) override {
    VELOX_NYI("createTimerService is not available on the byte-keyed backend");
  }

  std::shared_ptr<InternalTimerService<int64_t, TimeWindow>>
  createGroupWindowAggTimerService(
      Triggerable<int64_t, TimeWindow>* /*triggerable*/) override {
    VELOX_NYI(
        "createGroupWindowAggTimerService is not available on the byte-keyed backend");
  }

  void notifyCheckpointComplete(int64_t /*checkpointId*/) override {}

  void notifyCheckpointAborted(int64_t /*checkpointId*/) override {}

  using KeyedStateBackend::getOrCreateListState;
  using KeyedStateBackend::getOrCreateMapState;
  using KeyedStateBackend::getOrCreateValueState;

  std::shared_ptr<AggregatingState> getOrCreateAggregatingStateStorage(
      const AggregatingStateDescriptor& descriptor,
      std::shared_ptr<NamespaceSerializer> nsSerializer) override {
    return registry_.getOrCreate<AggregatingState>(
        StateMeta::aggregating(descriptor, *nsSerializer, "presto-agg"),
        [&](const StateMeta& meta) {
          return std::make_shared<ByteAggregatingState>(
              meta, index_, descriptor, nsSerializer);
        });
  }

  std::shared_ptr<ValueStateStorage> getOrCreateValueStateStorage(
      const StateDescriptor& descriptor,
      TypeSerializerPtr valueSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer) override {
    return registry_.getOrCreate<ValueStateStorage>(
        StateMeta::value(descriptor, *nsSerializer, valueSerializer),
        [&](const StateMeta& meta) {
          return std::make_shared<ByteValueStateStorage>(
              meta, index_, valueSerializer, nsSerializer);
        });
  }

  std::shared_ptr<ListStateStorage> getOrCreateListStateStorage(
      const StateDescriptor& descriptor,
      TypeSerializerPtr elementSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer) override {
    return registry_.getOrCreate<ListStateStorage>(
        StateMeta::list(descriptor, *nsSerializer, elementSerializer),
        [&](const StateMeta& meta) {
          return std::make_shared<ByteListStateStorage>(
              meta, index_, elementSerializer, nsSerializer);
        });
  }

  std::shared_ptr<MapStateStorage> getOrCreateMapStateStorage(
      const StateDescriptor& descriptor,
      TypeSerializerPtr userKeySerializer,
      TypeSerializerPtr userValueSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer) override {
    return registry_.getOrCreate<MapStateStorage>(
        StateMeta::map(
            descriptor, *nsSerializer, userKeySerializer, userValueSerializer),
        [&](const StateMeta& meta) {
          return std::make_shared<ByteMapStateStorage>(
              meta,
              index_,
              userKeySerializer,
              userValueSerializer,
              nsSerializer);
        });
  }

  void onSnapshot(CheckpointSink& sink) override {
    commit();
    reclaim();
    const auto states = registry_.statesByName();
    std::string bytes;
    CheckpointWriter writer(bytes);
    CheckpointHeader header;
    header.flags = kCheckpointFlagLittleEndian | kCheckpointFlagCrcTrailer;
    header.maxParallelism = maxParallelism_;
    header.startKeyGroup = startKeyGroup_;
    header.numKeyGroups = numKeyGroups_;
    writeCheckpointHeader(writer, header);
    writer.writeBytes(keySerializer_->schemaId());
    writer.writeUInt32(static_cast<uint32_t>(states.size()));
    for (const auto& state : states) {
      writer.writeBytes(state->metadata().name);
      writer.writeBytes(state->metadata().namespaceType.schemaId);
      writer.writeBytes(state->metadata().valueSchemaId);
    }
    for (uint32_t keyGroup = startKeyGroup_;
         keyGroup < startKeyGroup_ + numKeyGroups_;
         ++keyGroup) {
      writer.writeUInt32(keyGroup);
      for (const auto& state : states) {
        writer.writeBytes(state->metadata().name);
        state->snapshotKeyGroup(static_cast<int32_t>(keyGroup), writer);
      }
    }
    writer.writeUInt32(checkpointCrc32(bytes));
    sink.append(bytes);
  }

  void onRestore(CheckpointSource& source) override {
    commit();
    std::string bytes;
    for (;;) {
      auto chunk = source.next(kRestoreChunkBytes);
      if (chunk.empty()) {
        break;
      }
      bytes.append(chunk.data(), chunk.size());
    }
    CheckpointReader headerReader(bytes.data(), bytes.size());
    const auto header = readCheckpointHeader(headerReader);
    size_t bodySize = bytes.size();
    if ((header.flags & kCheckpointFlagCrcTrailer) != 0) {
      VELOX_CHECK_GE(
          bytes.size(),
          kCheckpointHeaderSize + sizeof(uint32_t),
          "Corrupt checkpoint: too short for the announced CRC trailer");
      bodySize = bytes.size() - sizeof(uint32_t);
      VELOX_CHECK_EQ(
          littleEndianValue<uint32_t>(
              std::string_view(bytes.data() + bodySize, sizeof(uint32_t))),
          checkpointCrc32(std::string_view(bytes.data(), bodySize)),
          "Corrupt checkpoint: CRC-32 mismatch");
    }
    CheckpointReader reader(bytes.data(), bodySize);
    readCheckpointHeader(reader);
    VELOX_CHECK_EQ(
        header.maxParallelism,
        maxParallelism_,
        "Checkpoint maxParallelism {} does not match this backend's {}",
        header.maxParallelism,
        maxParallelism_);
    VELOX_CHECK_GT(
        header.numKeyGroups,
        0,
        "Corrupt checkpoint: non-positive key-group count");
    const uint64_t streamEndKeyGroup =
        static_cast<uint64_t>(header.startKeyGroup) + header.numKeyGroups;
    const uint64_t myStartKeyGroup = static_cast<uint64_t>(startKeyGroup_);
    const uint64_t myEndKeyGroup =
        static_cast<uint64_t>(startKeyGroup_) + numKeyGroups_;
    if (header.startKeyGroup >= myEndKeyGroup ||
        streamEndKeyGroup <= myStartKeyGroup) {
      ++skippedNonOverlappingStreams_;
      return;
    }
    const auto keySchemaId = reader.readBytes();
    VELOX_CHECK_EQ(
        keySchemaId,
        keySerializer_->schemaId(),
        "Checkpoint key schema does not match this backend's key serializer");
    const auto stateCount = reader.readUInt32();
    std::vector<std::string> stateIds;
    std::vector<std::shared_ptr<StateStorage>> statesById;
    for (uint32_t id = 0; id < stateCount; ++id) {
      const std::string stateId(reader.readBytes());
      const auto nsSchemaId = reader.readBytes();
      const auto valueSchemaId = reader.readBytes();
      auto state = registry_.find(stateId);
      VELOX_CHECK(
          state != nullptr,
          "Checkpoint contains state '{}' which is not registered; states must be registered before restore",
          stateId);
      VELOX_CHECK_EQ(
          state->metadata().namespaceType.schemaId,
          nsSchemaId,
          "Namespace schema of state '{}' changed since the checkpoint",
          stateId);
      VELOX_CHECK_EQ(
          state->metadata().valueSchemaId,
          valueSchemaId,
          "Value schema of state '{}' changed since the checkpoint",
          stateId);
      stateIds.push_back(stateId);
      statesById.push_back(std::move(state));
    }
    for (uint64_t keyGroup = header.startKeyGroup; keyGroup < streamEndKeyGroup;
         ++keyGroup) {
      VELOX_CHECK_EQ(
          reader.readUInt32(),
          keyGroup,
          "Corrupt checkpoint: key groups are not ascending");
      const bool mine = keyGroup >= myStartKeyGroup && keyGroup < myEndKeyGroup;
      for (uint32_t id = 0; id < stateCount; ++id) {
        VELOX_CHECK_EQ(
            reader.readBytes(),
            stateIds[id],
            "Corrupt checkpoint: state blocks out of schema-table order");
        const auto entryCount = reader.readInt32();
        VELOX_CHECK_GE(
            entryCount, 0, "Corrupt checkpoint: negative entry count");
        for (int32_t i = 0; i < entryCount; ++i) {
          if (mine) {
            statesById[id]->restoreEntry(
                static_cast<int32_t>(keyGroup), reader);
          } else {
            readEntryFrames(reader);
          }
        }
      }
    }
    VELOX_CHECK(reader.atEnd(), "Corrupt checkpoint: trailing bytes");
  }

  void onClose() override {
    registry_.clear();
  }

  const StateRegistry& registry() const {
    return registry_;
  }

 private:
  static constexpr size_t kRestoreChunkBytes = 4096;

  std::shared_ptr<ByteKeySpace> index_;
  std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer_;
  const uint32_t maxParallelism_;
  const uint32_t startKeyGroup_;
  const uint32_t numKeyGroups_;
  StateRegistry registry_;
  uint64_t skippedNonOverlappingStreams_{0};
};

} // namespace facebook::velox::stateful
