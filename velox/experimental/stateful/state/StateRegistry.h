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
#include <string>
#include <type_traits>
#include <vector>

#include "velox/common/base/Exceptions.h"
#include "velox/experimental/stateful/state/State.h"

namespace facebook::velox::stateful {

/// A backend's by-name registry of its state storages (relevant to Flink's
/// createdKVStates). It stores no entry - that is the storages' business -
/// and answers one question: is the state a caller asks for by name the
/// state that was registered under that name? Same-name reuse is legal
/// only when the kind, the namespace type and the value types agree, by
/// serialized schema and by C++ runtime type alike:
///
/// - same schema, other runtime type: two C++ types can lay out the same
///   bytes, and the erased handles of one must never be cast to the other;
/// - same runtime type, other schema: the same C++ type under another
///   encoding is another state (no schema evolution here).
///
/// A new state is built by the caller's factory first and registered only
/// once it exists, so a factory that throws leaves nothing behind. The
/// registry is used at state creation and reuse and in the snapshot /
/// restore metadata phases only; the hot path goes through the typed
/// handle, which holds its storage directly. Serialized use only: today's
/// operator driver registers states from one thread; concurrent
/// registration would need synchronization on the outside, not in here.
class StateRegistry {
 public:
  /// Returns the storage registered under meta.name, checking it against
  /// 'meta', or builds it with 'factory(meta)' and registers it. 'S' is
  /// the storage family the caller asked for (ValueStateStorage, ...): a
  /// name registered as another family fails, since one name is one state.
  template <typename S, typename Factory>
  std::shared_ptr<S> getOrCreate(StateMeta meta, Factory&& factory) {
    static_assert(
        std::is_base_of_v<StateStorage, S>,
        "StateRegistry holds StateStorage families");
    auto it = states_.find(meta.name);
    if (it != states_.end()) {
      checkCompatible(it->second->metadata(), meta);
      auto typed = std::dynamic_pointer_cast<S>(it->second);
      VELOX_CHECK_NOT_NULL(
          typed,
          "State '{}' is registered as another storage family",
          meta.name);
      return typed;
    }
    // Build first, register second: a factory that throws leaves no
    // half-registered name behind.
    std::shared_ptr<S> created = factory(meta);
    VELOX_CHECK_NOT_NULL(
        created, "State '{}' factory returned no storage", meta.name);
    VELOX_CHECK(
        created->metadata() == meta,
        "State '{}' storage did not take the meta it was created with",
        meta.name);
    states_.emplace(meta.name, created);
    return created;
  }

  /// The registered storages by name, in name order (the map's order), so
  /// a checkpoint's schema table and entry blocks are reproducible.
  std::vector<std::shared_ptr<StateStorage>> statesByName() const {
    std::vector<std::shared_ptr<StateStorage>> result;
    result.reserve(states_.size());
    for (const auto& [name, state] : states_) {
      result.push_back(state);
    }
    return result;
  }

  /// The storage registered under 'name', or nullptr.
  std::shared_ptr<StateStorage> find(const std::string& name) const {
    auto it = states_.find(name);
    return it == states_.end() ? nullptr : it->second;
  }

  size_t size() const {
    return states_.size();
  }

  /// Drops every registration (the backend's close); the storages go with
  /// their last external reference, typically the typed handles.
  void clear() {
    states_.clear();
  }

 private:
  /// The one same-name compatibility rule, in this order: kind, namespace
  /// (kind, schema, runtime type), payload schema, value types (count,
  /// order, schema and runtime type of each).
  static void checkCompatible(
      const StateMeta& registered,
      const StateMeta& requested) {
    VELOX_CHECK(
        registered.stateKind == requested.stateKind,
        "State '{}' is already registered as {}, requested {}",
        requested.name,
        kindName(registered.stateKind),
        kindName(requested.stateKind));
    VELOX_CHECK(
        registered.namespaceKind == requested.namespaceKind,
        "State '{}' is already registered under namespace kind {}, requested {}",
        requested.name,
        registered.namespaceKind,
        requested.namespaceKind);
    VELOX_CHECK(
        registered.namespaceType.schemaId == requested.namespaceType.schemaId,
        "State '{}' is already registered under a different namespace schema: {} vs {}",
        requested.name,
        registered.namespaceType.schemaId,
        requested.namespaceType.schemaId);
    VELOX_CHECK(
        registered.namespaceType.runtimeType ==
            requested.namespaceType.runtimeType,
        "State '{}' is already registered with a different namespace runtime type",
        requested.name);
    VELOX_CHECK(
        registered.namespaceKeySchemaId == requested.namespaceKeySchemaId,
        "State '{}' has an incompatible namespace key schema",
        requested.name);
    VELOX_CHECK(
        registered.valueSchemaId == requested.valueSchemaId,
        "State '{}' has an incompatible value schema: {} vs {}",
        requested.name,
        registered.valueSchemaId,
        requested.valueSchemaId);
    VELOX_CHECK(
        registered.mapKeyEqualitySchemaId == requested.mapKeyEqualitySchemaId &&
            registered.canonicalMapKeyEncoding ==
                requested.canonicalMapKeyEncoding,
        "State '{}' has an incompatible map key equality schema",
        requested.name);
    VELOX_CHECK_EQ(
        registered.valueTypes.size(),
        requested.valueTypes.size(),
        "State '{}' is already registered with a different number of value types",
        requested.name);
    for (size_t i = 0; i < requested.valueTypes.size(); ++i) {
      VELOX_CHECK(
          registered.valueTypes[i].schemaId == requested.valueTypes[i].schemaId,
          "State '{}' value type {} has an incompatible schema: {} vs {}",
          requested.name,
          i,
          registered.valueTypes[i].schemaId,
          requested.valueTypes[i].schemaId);
      VELOX_CHECK(
          registered.valueTypes[i].runtimeType ==
              requested.valueTypes[i].runtimeType,
          "State '{}' is already registered with a different value runtime type at position {}",
          requested.name,
          i);
    }
  }

  static const char* kindName(StateKind kind) {
    switch (kind) {
      case StateKind::VALUE:
        return "VALUE";
      case StateKind::LIST:
        return "LIST";
      case StateKind::MAP:
        return "MAP";
      case StateKind::AGGREGATING:
        return "AGGREGATING";
    }
    return "UNKNOWN";
  }

  std::map<std::string, std::shared_ptr<StateStorage>> states_;
};

} // namespace facebook::velox::stateful
