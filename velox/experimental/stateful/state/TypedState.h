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

#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/State.h"

namespace facebook::velox::stateful {

// Pins the descriptor's serializer to the adapter's value type V and to the
// storage's serializer (both must describe the same type and encoding), the
// one-time check that makes every later restoreType<V> exact. Shared by the
// three adapters below.
template <typename V>
std::shared_ptr<TypeSerializer<V>> checkStorageSerializer(
    const TypeSerializerPtr& serializer,
    const TypeSerializerPtr& storageSerializer,
    const std::string& name) {
  const auto typed = std::dynamic_pointer_cast<TypeSerializer<V>>(serializer);
  VELOX_CHECK_NOT_NULL(
      typed, "State '{}' requires a serializer for its value type", name);
  VELOX_CHECK_EQ(
      storageSerializer->schemaId(),
      typed->schemaId(),
      "State '{}' is already registered under a different value type",
      name);
  return typed;
}

/// The operator-facing half of a value state: the typed ValueState<K, N, V>
/// over an engine's ValueStateStorage<K>. Values cross the storage as
/// erased handles (eraseType / restoreType through the descriptor's
/// serializer); the State plane is the storage's. Relevant to Flink
/// ValueState, as the typed interface is.
template <typename K, typename N, typename V>
class TypedValueState : public ValueState<K, N, V> {
 public:
  TypedValueState(
      std::shared_ptr<ValueStateStorage<K>> storage,
      TypeSerializerPtr serializer,
      const std::string& name)
      : storage_(std::move(storage)),
        serializer_(checkStorageSerializer<V>(
            serializer,
            storage_->serializer(),
            name)) {
    static_assert(
        std::is_base_of_v<Namespace, N>,
        "The namespace type of a typed state must be a Namespace subclass");
    // The StringView serializer's deserialize() returns a view borrowing the
    // checkpoint buffer (a documented contract); a view stored into a
    // long-lived storage would dangle once the buffer is released.
    if constexpr (std::is_same_v<V, StringView>) {
      VELOX_FAIL(
          "StringView cannot be stored in a long-lived state container; "
          "use std::string until a copying implementation lands");
    }
  }

  /// V is a nullable pointer type (raw or smart): a miss reads as null.
  V value(const K& key, const N& ns) override {
    const auto handle = storage_->value(key, ns);
    return handle ? restoreType<V>(handle) : V{};
  }

  void update(const K& key, const N& ns, const V& value) override {
    storage_->update(key, ns, eraseType(value));
  }

  void remove(const K& key, const N& ns) override {
    storage_->remove(key, ns);
  }

  void clear() override {
    storage_->clear();
  }

  void snapshotKeyGroup(int32_t keyGroupId, CheckpointWriter& writer) override {
    storage_->snapshotKeyGroup(keyGroupId, writer);
  }

  void restoreEntry(int32_t keyGroupId, CheckpointReader& reader) override {
    storage_->restoreEntry(keyGroupId, reader);
  }

  std::string namespaceSchemaId() const override {
    return storage_->namespaceSchemaId();
  }

  std::string valueSchemaId() const override {
    return storage_->valueSchemaId();
  }

 private:
  const std::shared_ptr<ValueStateStorage<K>> storage_;
  const std::shared_ptr<TypeSerializer<V>> serializer_;
};

/// The typed ListState<K, N, T> over an engine's ListStateStorage<K>.
template <typename K, typename N, typename T>
class TypedListState : public ListState<K, N, T> {
 public:
  TypedListState(
      std::shared_ptr<ListStateStorage<K>> storage,
      TypeSerializerPtr serializer,
      const std::string& name)
      : storage_(std::move(storage)),
        serializer_(checkStorageSerializer<T>(
            serializer,
            storage_->serializer(),
            name)) {
    static_assert(
        std::is_base_of_v<Namespace, N>,
        "The namespace type of a typed state must be a Namespace subclass");
    if constexpr (std::is_same_v<T, StringView>) {
      VELOX_FAIL(
          "StringView cannot be stored in a long-lived state container; "
          "use std::string until a copying implementation lands");
    }
  }

  std::vector<T> get(const K& key, const N& ns) override {
    const auto handles = storage_->get(key, ns);
    std::vector<T> values;
    values.reserve(handles.size());
    for (const auto& handle : handles) {
      values.push_back(restoreType<T>(handle));
    }
    return values;
  }

  void add(const K& key, const N& ns, const T& value) override {
    storage_->add(key, ns, eraseType(value));
  }

  void remove(const K& key, const N& ns) override {
    storage_->remove(key, ns);
  }

  void clear() override {
    storage_->clear();
  }

  void snapshotKeyGroup(int32_t keyGroupId, CheckpointWriter& writer) override {
    storage_->snapshotKeyGroup(keyGroupId, writer);
  }

  void restoreEntry(int32_t keyGroupId, CheckpointReader& reader) override {
    storage_->restoreEntry(keyGroupId, reader);
  }

  std::string namespaceSchemaId() const override {
    return storage_->namespaceSchemaId();
  }

  std::string valueSchemaId() const override {
    return storage_->valueSchemaId();
  }

 private:
  const std::shared_ptr<ListStateStorage<K>> storage_;
  const std::shared_ptr<TypeSerializer<T>> serializer_;
};

/// The typed MapState<K, N, UK, UV> over an engine's MapStateStorage<K>.
/// entries() builds the ordered std::map the typed interface promises from
/// the storage's pairs.
template <typename K, typename N, typename UK, typename UV>
class TypedMapState : public MapState<K, N, UK, UV> {
 public:
  TypedMapState(
      std::shared_ptr<MapStateStorage<K>> storage,
      TypeSerializerPtr userKeySerializer,
      TypeSerializerPtr userValueSerializer,
      const std::string& name)
      : storage_(std::move(storage)),
        userKeySerializer_(checkStorageSerializer<UK>(
            userKeySerializer,
            storage_->userKeySerializer(),
            name)),
        userValueSerializer_(checkStorageSerializer<UV>(
            userValueSerializer,
            storage_->userValueSerializer(),
            name)) {
    static_assert(
        std::is_base_of_v<Namespace, N>,
        "The namespace type of a typed state must be a Namespace subclass");
    if constexpr (
        std::is_same_v<UK, StringView> || std::is_same_v<UV, StringView>) {
      VELOX_FAIL(
          "StringView cannot be stored in a long-lived state container; "
          "use std::string until a copying implementation lands");
    }
  }

  std::optional<UV> get(const K& key, const N& ns, const UK& userKey) override {
    // A lookup key is only compared: a view handle, no box.
    const auto handle = storage_->get(key, ns, viewType(userKey));
    if (!handle) {
      return std::nullopt;
    }
    return restoreType<UV>(handle);
  }

  void put(const K& key, const N& ns, const UK& userKey, const UV& value)
      override {
    storage_->put(key, ns, eraseType(userKey), eraseType(value));
  }

  std::map<UK, UV> entries(const K& key, const N& ns) override {
    std::map<UK, UV> result;
    for (auto& [userKey, value] : storage_->entries(key, ns)) {
      result.emplace(restoreType<UK>(userKey), restoreType<UV>(value));
    }
    return result;
  }

  void remove(const K& key, const N& ns, const UK& userKey) override {
    storage_->remove(key, ns, viewType(userKey));
  }

  void clear() override {
    storage_->clear();
  }

  void snapshotKeyGroup(int32_t keyGroupId, CheckpointWriter& writer) override {
    storage_->snapshotKeyGroup(keyGroupId, writer);
  }

  void restoreEntry(int32_t keyGroupId, CheckpointReader& reader) override {
    storage_->restoreEntry(keyGroupId, reader);
  }

  std::string namespaceSchemaId() const override {
    return storage_->namespaceSchemaId();
  }

  std::string valueSchemaId() const override {
    return storage_->valueSchemaId();
  }

 private:
  const std::shared_ptr<MapStateStorage<K>> storage_;
  const std::shared_ptr<TypeSerializer<UK>> userKeySerializer_;
  const std::shared_ptr<TypeSerializer<UV>> userValueSerializer_;
};

} // namespace facebook::velox::stateful
