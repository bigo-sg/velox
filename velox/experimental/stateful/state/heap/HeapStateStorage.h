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

#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/Namespace.h"
#include "velox/experimental/stateful/state/NamespaceSerializer.h"
#include "velox/experimental/stateful/state/State.h"
#include "velox/experimental/stateful/state/heap/StateTable.h"

namespace facebook::velox::stateful {

/// The value / list / map storages on the heap backend: the engine half of
/// the three families (ValueStateStorage and its siblings in State.h).
/// Each storage holds the StateMeta it was created under (name, kind,
/// namespace and value types), lives in a StateTable keyed by (key,
/// namespace) and reports entry existence to the heap key space's lifecycle (so
/// keys whose entries are all gone are reclaimed at the batch boundary);
/// the user values are erased handles - a shared_ptr value aliases its
/// pointee, any other value is boxed (eraseType) - serialized through the
/// descriptor's serializer's type-erased methods. Every entry point runs
/// the shared namespace check. The typed half the operators call is
/// TypedValueState<N, V> and its siblings (TypedState.h).
class HeapValueStateStorage : public ValueStateStorage {
 public:
  HeapValueStateStorage(
      StateMeta meta,
      std::shared_ptr<StateTable<std::shared_ptr<const void>>> stateTable,
      TypeSerializerPtr valueSerializer,
      std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer)
      : ValueStateStorage(std::move(nsSerializer)),
        stateTable_(std::move(stateTable)),
        valueSerializer_(std::move(valueSerializer)),
        keySerializer_(std::move(keySerializer)) {
    setMeta(std::move(meta));
  }

  /// The stored handle, nullptr on a miss (the table signals a miss with a
  /// null shared_ptr).
  std::shared_ptr<const void> value(
      const StateKeyHandle& key,
      const Namespace& ns) override {
    checkNamespace(ns);
    return stateTable_->get(key, ns);
  }

  void update(
      const StateKeyHandle& key,
      const Namespace& ns,
      std::shared_ptr<const void> value) override {
    checkNamespace(ns);
    stateTable_->put(key, nsCache_.shared(ns), std::move(value));
  }

  void remove(const StateKeyHandle& key, const Namespace& ns) override {
    checkNamespace(ns);
    stateTable_->remove(key, ns);
  }

  void clear() override {
    stateTable_->clear();
    nsCache_.reset();
  }

  void snapshotKeyGroup(int32_t keyGroupId, CheckpointWriter& writer) override {
    auto& map =
        stateTable_->stateMapForKeyGroup(static_cast<uint32_t>(keyGroupId));
    // The snapshot object releases its version on destruction (also on an
    // exception mid-loop).
    auto snapshot = map.createSnapshot();
    const auto countPosition = writer.writeInt32Placeholder();
    int32_t entryCount = 0;
    for (const auto& head : snapshot.heads) {
      for (auto entry = head; entry != nullptr; entry = entry->next_) {
        // A null handle carries no state (a value written as null): it is
        // not written, so a null never reaches a deserializer.
        if (entry->state_ == nullptr) {
          continue;
        }
        writeEntryFrames(
            writer,
            nsSerializer_->serialize(*entry->namespace_),
            keySerializer_->serialize(entry->key_),
            valueSerializer_->serializeTypeErased(entry->state_));
        ++entryCount;
      }
    }
    writer.patchInt32(countPosition, entryCount);
  }

  void restoreEntry(int32_t keyGroupId, CheckpointReader& reader) override {
    const auto frames = readEntryFrames(reader);
    const auto ns = nsSerializer_->deserialize(frames.ns);
    const auto key = keySerializer_->deserialize(frames.key);
    checkEntryKeyGroup(key, keyGroupId);
    // The deserialized namespace is already the owned clone the entry
    // stores; passing it by reference would clone it a second time.
    stateTable_->put(
        key, ns, valueSerializer_->deserializeTypeErased(frames.payload));
  }

 private:
  const std::shared_ptr<StateTable<std::shared_ptr<const void>>> stateTable_;
  NamespaceCloneCache nsCache_;
  const TypeSerializerPtr valueSerializer_;
  const std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer_;
};

/// The list storage: the value is a shared vector of handles, created on
/// the first add; a missing list reads as empty, as in Flink HeapListState.
/// The checkpoint payload of one entry is the element count followed by the
/// length-prefixed serialization of each element.
class HeapListStateStorage : public ListStateStorage {
 public:
  using List = std::vector<std::shared_ptr<const void>>;

  HeapListStateStorage(
      StateMeta meta,
      std::shared_ptr<StateTable<std::shared_ptr<List>>> stateTable,
      TypeSerializerPtr elementSerializer,
      std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer)
      : ListStateStorage(std::move(nsSerializer)),
        stateTable_(std::move(stateTable)),
        elementSerializer_(std::move(elementSerializer)),
        keySerializer_(std::move(keySerializer)) {
    setMeta(std::move(meta));
  }

  std::vector<std::shared_ptr<const void>> get(
      const StateKeyHandle& key,
      const Namespace& ns) override {
    checkNamespace(ns);
    const auto current = stateTable_->get(key, ns);
    return current == nullptr ? List{} : *current;
  }

  void add(
      const StateKeyHandle& key,
      const Namespace& ns,
      std::shared_ptr<const void> value) override {
    checkNamespace(ns);
    getOrCreate(key, ns)->push_back(std::move(value));
  }

  void update(const StateKeyHandle& key, const Namespace& ns, List values)
      override {
    checkNamespace(ns);
    if (values.empty()) {
      stateTable_->remove(key, ns);
      return;
    }
    stateTable_->put(
        key, nsCache_.shared(ns), std::make_shared<List>(std::move(values)));
  }

  void remove(const StateKeyHandle& key, const Namespace& ns) override {
    checkNamespace(ns);
    stateTable_->remove(key, ns);
  }

  void clear() override {
    stateTable_->clear();
    nsCache_.reset();
  }

  void snapshotKeyGroup(int32_t keyGroupId, CheckpointWriter& writer) override {
    auto& map =
        stateTable_->stateMapForKeyGroup(static_cast<uint32_t>(keyGroupId));
    // The snapshot object releases its version on destruction (also on an
    // exception mid-loop).
    auto snapshot = map.createSnapshot();
    const auto countPosition = writer.writeInt32Placeholder();
    int32_t entryCount = 0;
    for (const auto& head : snapshot.heads) {
      for (auto entry = head; entry != nullptr; entry = entry->next_) {
        writeEntryFrames(
            writer,
            nsSerializer_->serialize(*entry->namespace_),
            keySerializer_->serialize(entry->key_),
            serializeList(entry->state_));
        ++entryCount;
      }
    }
    writer.patchInt32(countPosition, entryCount);
  }

  void restoreEntry(int32_t keyGroupId, CheckpointReader& reader) override {
    const auto frames = readEntryFrames(reader);
    const auto ns = nsSerializer_->deserialize(frames.ns);
    const auto key = keySerializer_->deserialize(frames.key);
    checkEntryKeyGroup(key, keyGroupId);
    CheckpointReader listReader(frames.payload.data(), frames.payload.size());
    const auto size = listReader.readInt32();
    VELOX_CHECK_GE(size, 0, "Corrupt checkpoint: negative list size {}", size);
    auto list = std::make_shared<List>();
    list->reserve(size);
    for (int32_t i = 0; i < size; ++i) {
      list->push_back(
          elementSerializer_->deserializeTypeErased(listReader.readBytes()));
    }
    VELOX_CHECK(
        listReader.atEnd(),
        "Corrupt checkpoint: trailing bytes in a list payload");
    stateTable_->put(key, ns, std::move(list));
  }

 private:
  std::string serializeList(const std::shared_ptr<List>& list) const {
    VELOX_CHECK_NOT_NULL(list, "Corrupt state: a stored list is null");
    std::string blob;
    CheckpointWriter listWriter(blob);
    listWriter.writeInt32(static_cast<int32_t>(list->size()));
    for (const auto& element : *list) {
      listWriter.writeBytes(elementSerializer_->serializeTypeErased(element));
    }
    return blob;
  }

  std::shared_ptr<List> getOrCreate(
      const StateKeyHandle& key,
      const Namespace& ns) {
    if (auto current = stateTable_->get(key, ns)) {
      return current;
    }
    auto fresh = std::make_shared<List>();
    stateTable_->put(key, nsCache_.shared(ns), fresh);
    return fresh;
  }

  const std::shared_ptr<StateTable<std::shared_ptr<List>>> stateTable_;
  NamespaceCloneCache nsCache_;
  const TypeSerializerPtr elementSerializer_;
  const std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer_;
};

/// The map storage: the value is a shared map from user-key handles to
/// user-value handles, ordered by the user key serializer's lessTypeErased
/// (so entries and checkpoint bytes come out in user-key order, as the
/// typed heap map state's did), created on the first put and overwritten
/// on put of an existing user key. Removing the last user entry drops the
/// stored map, so empty maps never reach a checkpoint. The checkpoint
/// payload of one entry is the user-entry count followed by the
/// length-prefixed serialization of each user key and user value.
class HeapMapStateStorage : public MapStateStorage {
 public:
  using UserKey = std::shared_ptr<const void>;
  using UserValue = std::shared_ptr<const void>;

  /// The user-key order through the serializer: as the user key type's
  /// operator< (TypeSerializer<D>::lessTypeErased), which is the order the
  /// typed std::map kept.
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

  HeapMapStateStorage(
      StateMeta meta,
      std::shared_ptr<StateTable<std::shared_ptr<Map>>> stateTable,
      TypeSerializerPtr userKeySerializer,
      TypeSerializerPtr userValueSerializer,
      std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer)
      : MapStateStorage(std::move(nsSerializer)),
        stateTable_(std::move(stateTable)),
        userKeySerializer_(std::move(userKeySerializer)),
        userValueSerializer_(std::move(userValueSerializer)),
        keySerializer_(std::move(keySerializer)) {
    setMeta(std::move(meta));
  }

  std::optional<UserValue> get(
      const StateKeyHandle& key,
      const Namespace& ns,
      const UserKey& userKey) override {
    checkNamespace(ns);
    const auto currentMap = stateTable_->get(key, ns);
    if (currentMap == nullptr) {
      return std::nullopt;
    }
    const auto it = currentMap->find(userKey);
    if (it == currentMap->end()) {
      return std::nullopt;
    }
    // Engaged even when the stored value is a null handle: the user key is
    // present, its value is null.
    return it->second;
  }

  void put(
      const StateKeyHandle& key,
      const Namespace& ns,
      UserKey userKey,
      UserValue value) override {
    checkNamespace(ns);
    (*getOrCreate(key, ns))[std::move(userKey)] = std::move(value);
  }

  std::vector<std::pair<UserKey, UserValue>> entries(
      const StateKeyHandle& key,
      const Namespace& ns) override {
    checkNamespace(ns);
    const auto currentMap = stateTable_->get(key, ns);
    if (currentMap == nullptr) {
      return {};
    }
    std::vector<std::pair<UserKey, UserValue>> result;
    result.reserve(currentMap->size());
    for (const auto& [userKey, userValue] : *currentMap) {
      result.emplace_back(userKey, userValue);
    }
    return result;
  }

  void remove(
      const StateKeyHandle& key,
      const Namespace& ns,
      const UserKey& userKey) override {
    checkNamespace(ns);
    if (auto currentMap = stateTable_->get(key, ns)) {
      currentMap->erase(userKey);
      if (currentMap->empty()) {
        // An empty map carries no state: dropping the entry keeps empty
        // maps out of the checkpoints.
        stateTable_->remove(key, ns);
      }
    }
  }

  void clear() override {
    stateTable_->clear();
    nsCache_.reset();
  }

  void snapshotKeyGroup(int32_t keyGroupId, CheckpointWriter& writer) override {
    auto& map =
        stateTable_->stateMapForKeyGroup(static_cast<uint32_t>(keyGroupId));
    // The snapshot object releases its version on destruction (also on an
    // exception mid-loop).
    auto snapshot = map.createSnapshot();
    const auto countPosition = writer.writeInt32Placeholder();
    int32_t entryCount = 0;
    for (const auto& head : snapshot.heads) {
      for (auto entry = head; entry != nullptr; entry = entry->next_) {
        writeEntryFrames(
            writer,
            nsSerializer_->serialize(*entry->namespace_),
            keySerializer_->serialize(entry->key_),
            serializeMap(entry->state_));
        ++entryCount;
      }
    }
    writer.patchInt32(countPosition, entryCount);
  }

  void restoreEntry(int32_t keyGroupId, CheckpointReader& reader) override {
    const auto frames = readEntryFrames(reader);
    const auto ns = nsSerializer_->deserialize(frames.ns);
    const auto key = keySerializer_->deserialize(frames.key);
    checkEntryKeyGroup(key, keyGroupId);
    CheckpointReader mapReader(frames.payload.data(), frames.payload.size());
    const auto size = mapReader.readInt32();
    VELOX_CHECK_GE(size, 0, "Corrupt checkpoint: negative map size {}", size);
    auto map = std::make_shared<Map>(ErasedLess(userKeySerializer_));
    for (int32_t i = 0; i < size; ++i) {
      auto userKey =
          userKeySerializer_->deserializeTypeErased(mapReader.readBytes());
      auto userValue =
          userValueSerializer_->deserializeTypeErased(mapReader.readBytes());
      map->emplace(std::move(userKey), std::move(userValue));
    }
    VELOX_CHECK(
        mapReader.atEnd(),
        "Corrupt checkpoint: trailing bytes in a map payload");
    stateTable_->put(key, ns, std::move(map));
  }

 private:
  std::string serializeMap(const std::shared_ptr<Map>& map) const {
    VELOX_CHECK_NOT_NULL(map, "Corrupt state: a stored map is null");
    std::string blob;
    CheckpointWriter mapWriter(blob);
    mapWriter.writeInt32(static_cast<int32_t>(map->size()));
    for (const auto& [userKey, userValue] : *map) {
      mapWriter.writeBytes(userKeySerializer_->serializeTypeErased(userKey));
      mapWriter.writeBytes(
          userValueSerializer_->serializeTypeErased(userValue));
    }
    return blob;
  }

  std::shared_ptr<Map> getOrCreate(
      const StateKeyHandle& key,
      const Namespace& ns) {
    if (auto currentMap = stateTable_->get(key, ns)) {
      return currentMap;
    }
    auto freshMap = std::make_shared<Map>(ErasedLess(userKeySerializer_));
    stateTable_->put(key, nsCache_.shared(ns), freshMap);
    return freshMap;
  }

  const std::shared_ptr<StateTable<std::shared_ptr<Map>>> stateTable_;
  NamespaceCloneCache nsCache_;
  const TypeSerializerPtr userKeySerializer_;
  const TypeSerializerPtr userValueSerializer_;
  const std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer_;
};

} // namespace facebook::velox::stateful
