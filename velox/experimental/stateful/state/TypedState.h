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
#include <type_traits>
#include <typeindex>
#include <typeinfo>
#include <utility>
#include <vector>

#include <folly/Range.h>

#include "velox/common/base/Exceptions.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/State.h"

namespace facebook::velox::stateful {

// Pins a storage's registration to the adapter's compile-time types, the
// one-time check that makes every later restoreType<V> exact: the storage
// was created for the same family, under the same namespace type (by C++
// type, not only by name), and for the same value types (by C++ type and
// by schema). The registry already refused conflicting re-registrations;
// this refuses an adapter built over the wrong storage.
inline void checkStorageFamily(
    const StateMeta& meta,
    StateKind kind,
    const std::string& name) {
  VELOX_CHECK(
      meta.stateKind == kind,
      "State '{}' is registered as another family than the adapter asked for",
      name);
}

template <typename N>
void checkStorageNamespace(const StateMeta& meta, const std::string& name) {
  static_assert(
      std::is_base_of_v<Namespace, N>,
      "The namespace type of a typed state must be a Namespace subclass");
  VELOX_CHECK(
      meta.namespaceType.runtimeType == std::type_index(typeid(N)),
      "State '{}' is already registered under a different namespace type",
      name);
}

template <typename D>
void checkStorageValueType(
    const StateMeta& meta,
    size_t position,
    const TypeSerializerPtr& serializer,
    const std::string& name) {
  const auto typed = std::dynamic_pointer_cast<TypeSerializer<D>>(serializer);
  VELOX_CHECK_NOT_NULL(
      typed, "State '{}' requires a serializer for its value type", name);
  VELOX_CHECK(
      position < meta.valueTypes.size(),
      "State '{}' has no value type at position {}",
      name,
      position);
  VELOX_CHECK(
      meta.valueTypes[position].runtimeType == std::type_index(typeid(D)),
      "State '{}' is already registered under a different value runtime type at position {}",
      name,
      position);
  VELOX_CHECK(
      meta.valueTypes[position].schemaId == typed->schemaId(),
      "State '{}' is already registered under a different value encoding at position {}",
      name,
      position);
}

template <typename V>
constexpr bool kNullableStateValue = std::is_pointer_v<V> || is_shared_ptr_v<V>;

template <typename V>
bool isNullValue(const V& value) {
  if constexpr (kNullableStateValue<V>) {
    return value == nullptr;
  } else {
    return false;
  }
}

// A StringView value would borrow the checkpoint buffer on restore and
// dangle once the buffer is released: refused at adapter creation, use
// std::string until a copying implementation lands.
template <typename D>
void refuseStringView(const std::string& name) {
  if constexpr (std::is_same_v<D, StringView>) {
    VELOX_FAIL(
        "State '{}': StringView cannot be stored in a long-lived state container; "
        "use std::string until a copying implementation lands",
        name);
  }
}

/// The operator-facing value state: optional<V> over an engine's
/// ValueStateStorage. Values cross the storage as erased handles (eraseType
/// / restoreType through the descriptor's serializer). A miss reads as
/// nullopt - so a scalar zero is a value, not a miss - and a pointer-like
/// null update removes the entry (nothing stored carries a null). An
/// independent State face: it does not inherit the legacy ValueState,
/// whose V value() stays with the operators not yet on the typed API.
/// Relevant to Flink ValueState.
template <typename N, typename V>
class TypedValueState : public State {
 public:
  TypedValueState(
      std::shared_ptr<ValueStateStorage> storage,
      TypeSerializerPtr serializer,
      const std::string& name)
      : storage_(std::move(storage)) {
    const auto& meta = storage_->metadata();
    checkStorageFamily(meta, StateKind::VALUE, name);
    checkStorageNamespace<N>(meta, name);
    checkStorageValueType<V>(meta, 0, serializer, name);
    refuseStringView<V>(name);
  }

  /// nullopt: no entry for (key, ns). Otherwise the stored value - a
  /// scalar zero included.
  std::optional<V> value(const StateKeyHandle& key, const N& ns) {
    const auto handle = storage_->value(key, ns);
    if (!handle) {
      return std::nullopt;
    }
    return restoreType<V>(handle);
  }

  /// A pointer-like null removes the entry; anything else is stored.
  void update(const StateKeyHandle& key, const N& ns, const V& value) {
    if (isNullValue(value)) {
      storage_->remove(key, ns);
      return;
    }
    storage_->update(key, ns, eraseType(value));
  }

  void remove(const StateKeyHandle& key, const N& ns) {
    storage_->remove(key, ns);
  }

  void clear() override {
    storage_->clear();
  }

 private:
  const std::shared_ptr<ValueStateStorage> storage_;
};

/// The typed ListState<N, T> over an engine's ListStateStorage. A missing
/// list reads as empty. A pointer-like null element is stored as a null
/// element (the serializer's null flag keeps it) and read back as null.
/// Independent of the legacy ListState.
template <typename N, typename T>
class TypedListState : public State {
 public:
  TypedListState(
      std::shared_ptr<ListStateStorage> storage,
      TypeSerializerPtr serializer,
      const std::string& name)
      : storage_(std::move(storage)) {
    const auto& meta = storage_->metadata();
    checkStorageFamily(meta, StateKind::LIST, name);
    checkStorageNamespace<N>(meta, name);
    checkStorageValueType<T>(meta, 0, serializer, name);
    refuseStringView<T>(name);
  }

  std::vector<T> get(const StateKeyHandle& key, const N& ns) {
    const auto handles = storage_->get(key, ns);
    std::vector<T> values;
    values.reserve(handles.size());
    for (const auto& handle : handles) {
      if (!handle) {
        // A stored null element.
        values.push_back(T{});
        continue;
      }
      values.push_back(restoreType<T>(handle));
    }
    return values;
  }

  void add(const StateKeyHandle& key, const N& ns, const T& value) {
    storage_->add(key, ns, eraseType(value));
  }

  /// Replaces all elements for the key and namespace. Empty clears the list.
  void
  update(const StateKeyHandle& key, const N& ns, const std::vector<T>& values) {
    std::vector<std::shared_ptr<const void>> handles;
    handles.reserve(values.size());
    for (const auto& value : values) {
      handles.push_back(eraseType<T>(value));
    }
    storage_->update(key, ns, std::move(handles));
  }

  void remove(const StateKeyHandle& key, const N& ns) {
    storage_->remove(key, ns);
  }

  void clear() override {
    storage_->clear();
  }

 private:
  const std::shared_ptr<ListStateStorage> storage_;
};

/// The typed MapState<N, UK, UV> over an engine's MapStateStorage.
/// entries() builds a std::map using the storage's key comparison.
/// get(): nullopt when the user key is absent; an engaged optional -
/// possibly holding a null pointer - when it is present. Independent of
/// the legacy MapState.
template <typename N, typename UK, typename UV>
class TypedMapState : public State {
 public:
  class KeyLess {
   public:
    explicit KeyLess(TypeSerializerPtr serializer)
        : serializer_(std::move(serializer)) {}

    bool operator()(const UK& left, const UK& right) const {
      return serializer_->lessTypeErased(viewType(left), viewType(right));
    }

   private:
    TypeSerializerPtr serializer_;
  };

  using Entries = std::map<UK, UV, KeyLess>;

  TypedMapState(
      std::shared_ptr<MapStateStorage> storage,
      TypeSerializerPtr userKeySerializer,
      TypeSerializerPtr userValueSerializer,
      const std::string& name)
      : storage_(std::move(storage)) {
    const auto& meta = storage_->metadata();
    checkStorageFamily(meta, StateKind::MAP, name);
    checkStorageNamespace<N>(meta, name);
    checkStorageValueType<UK>(meta, 0, userKeySerializer, name);
    checkStorageValueType<UV>(meta, 1, userValueSerializer, name);
    refuseStringView<UK>(name);
    refuseStringView<UV>(name);
  }

  std::optional<UV>
  get(const StateKeyHandle& key, const N& ns, const UK& userKey) {
    // A lookup key is only compared: a view handle, no box.
    const auto handle = storage_->get(key, ns, viewType(userKey));
    if (!handle.has_value()) {
      return std::nullopt;
    }
    if (!handle.value()) {
      // Present with a null value.
      return UV{};
    }
    return restoreType<UV>(handle.value());
  }

  /// Stores (and overwrites) the user key's value; a pointer-like null
  /// UV is stored as a present null.
  void put(
      const StateKeyHandle& key,
      const N& ns,
      const UK& userKey,
      const UV& value) {
    storage_->put(key, ns, eraseType(userKey), eraseType(value));
  }

  void remove(const StateKeyHandle& key, const N& ns, const UK& userKey) {
    storage_->remove(key, ns, viewType(userKey));
  }

  Entries entries(const StateKeyHandle& key, const N& ns) {
    Entries result(KeyLess{storage_->userKeySerializer()});
    for (auto& [userKey, value] : storage_->entries(key, ns)) {
      // A null handle is a stored null value (pointer-like UV only).
      result.emplace(
          restoreType<UK>(userKey), value ? restoreType<UV>(value) : UV{});
    }
    return result;
  }

  void clear() override {
    storage_->clear();
  }

 private:
  const std::shared_ptr<MapStateStorage> storage_;
};

/// The typed aggregating state: the operator-facing face of an
/// AggregatingState under one namespace type. The adapter turns const N&
/// into the Namespace base type and forwards the batch row lookup; the
/// row handles stay opaque and valid as the state says. The operator-owned
/// columns are read and written by index, never through the raw row.
template <typename N>
class TypedAggregatingState : public State {
 public:
  TypedAggregatingState(
      std::shared_ptr<AggregatingState> storage,
      const std::string& name)
      : storage_(std::move(storage)) {
    const auto& meta = storage_->metadata();
    checkStorageFamily(meta, StateKind::AGGREGATING, name);
    checkStorageNamespace<N>(meta, name);
  }

  bool get(
      const StateKeyHandle& key,
      const N& ns,
      const AggregatingState::RowCallback& read) {
    return storage_->get(key, ns, read);
  }

  void add(
      const StateKeyHandle& key,
      const N& ns,
      const AggregatingState::RowCallback& update) {
    storage_->add(key, ns, update);
  }

  void mergeNamespaces(
      const StateKeyHandle& key,
      const N& target,
      const std::vector<N>& sources,
      const AggregatingState::MergeOperatorColumn& mergeOperatorColumn = {}) {
    std::vector<const Namespace*> namespaces;
    namespaces.reserve(sources.size());
    for (const auto& source : sources) {
      namespaces.push_back(&source);
    }
    storage_->mergeNamespaces(
        key,
        target,
        {namespaces.data(), namespaces.size()},
        mergeOperatorColumn);
  }

  /// Batch lookup of value row handles under namespace 'ns' (see
  /// AggregatingState::rows for the miss and created semantics).
  void rows(
      folly::Range<const StateKeyHandle*> keys,
      const N& ns,
      char** outRows,
      bool* created) {
    storage_->rows(keys, ns, outRows, created);
  }

  char* row(const StateKeyHandle& key, const N& ns) {
    return storage_->row(key, ns);
  }

  void remove(const StateKeyHandle& key, const N& ns) {
    storage_->remove(key, ns);
  }

  void clear() override {
    storage_->clear();
  }

  int32_t numOperatorColumns() const {
    return storage_->numOperatorColumns();
  }

  int64_t readOperatorColumn(const char* row, int32_t column) const {
    return storage_->readOperatorColumn(row, column);
  }

  void writeOperatorColumn(char* row, int32_t column, int64_t value) {
    storage_->writeOperatorColumn(row, column, value);
  }

 private:
  const std::shared_ptr<AggregatingState> storage_;
};

} // namespace facebook::velox::stateful
