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

#include <folly/Range.h>

#include <cstdint>
#include <cstring>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <typeindex>
#include <unordered_set>
#include <utility>
#include <vector>

#include "velox/common/base/Exceptions.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/Namespace.h"
#include "velox/experimental/stateful/state/NamespaceSerializer.h"
#include "velox/experimental/stateful/state/StateDescriptor.h"
#include "velox/experimental/stateful/state/StateKeyHandle.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::stateful {

// This class is relevant to Flink org.apache.flink.api.common.State.
class State {
 public:
  static const int VOID_NAMESPACE = 0;
  virtual ~State() = default;

  /// Clears every entry of this logical state.
  virtual void clear() = 0;
};

using StatePtr = std::shared_ptr<State>;

/// Fails loud when a restored entry's key does not belong to the key-group
/// block it rides in: a mislabeled or reordered stream must not place
/// entries into the wrong key group's StateMap. Every backend runs this
/// right after deserializing an entry's key.
inline void checkEntryKeyGroup(const StateKeyHandle& key, int32_t keyGroupId) {
  VELOX_CHECK_EQ(
      key.keyGroup(),
      static_cast<uint32_t>(keyGroupId),
      "Corrupt checkpoint: entry key belongs to key group {} but rides in the block of {}",
      key.keyGroup(),
      keyGroupId);
}

/// Identity of a serialized type as a backend registers it: 'schemaId' is
/// the serialized layout (the only half that enters a checkpoint),
/// 'runtimeType' the C++ type behind the handles in this process. A
/// registry compares both when a state name is reused: the same layout
/// under another C++ type would cast a handle wrongly, the same C++ type
/// under another layout would read bytes wrongly.
struct TypeMeta {
  std::string schemaId;
  std::type_index runtimeType{typeid(void)};

  bool operator==(const TypeMeta& other) const {
    return schemaId == other.schemaId && runtimeType == other.runtimeType;
  }
  bool operator!=(const TypeMeta& other) const {
    return !(*this == other);
  }
};

enum class StateKind { VALUE, LIST, MAP, AGGREGATING };

/// What a state is: its name inside the operator's backend, its kind, its
/// namespace type and its value types. Built once at state creation from
/// the descriptor and the serializers, immutable afterwards, held by the
/// storage and compared by the registry on same-name reuse. Only the
/// schema ids enter a checkpoint; the runtime types stay in-process.
struct StateMeta {
  std::string name;
  StateKind stateKind;
  uint32_t namespaceKind;
  TypeMeta namespaceType;
  /// Identity of the namespace key encoding when the engine persists keys.
  std::string namespaceKeySchemaId;
  /// The encoded identity of the whole payload: the value serializer's
  /// schema id for value / list / map (the latter two composed from their
  /// elements), the accumulator spill schema for aggregating state.
  std::string valueSchemaId;
  /// The user value types in order: one for value and list, [UK, UV] for
  /// map, none for aggregating state (its value is an opaque row).
  std::vector<TypeMeta> valueTypes;
  /// Identity of the key comparison and lookup layout for persisted MapState.
  std::string mapKeyEqualitySchemaId;
  bool canonicalMapKeyEncoding{false};

  bool operator==(const StateMeta& other) const {
    return name == other.name && stateKind == other.stateKind &&
        namespaceKind == other.namespaceKind &&
        namespaceType == other.namespaceType &&
        namespaceKeySchemaId == other.namespaceKeySchemaId &&
        valueSchemaId == other.valueSchemaId &&
        valueTypes == other.valueTypes &&
        mapKeyEqualitySchemaId == other.mapKeyEqualitySchemaId &&
        canonicalMapKeyEncoding == other.canonicalMapKeyEncoding;
  }
  bool operator!=(const StateMeta& other) const {
    return !(*this == other);
  }

  static TypeMeta erasedOf(const TypeSerializerPtr& serializer) {
    return TypeMeta{serializer->schemaId(), serializer->runtimeType()};
  }

  static StateMeta value(
      const StateDescriptor& descriptor,
      const NamespaceSerializer& ns,
      const TypeSerializerPtr& valueSerializer) {
    StateMeta meta;
    meta.name = descriptor.name();
    meta.stateKind = StateKind::VALUE;
    meta.namespaceKind = ns.kind();
    meta.namespaceType = TypeMeta{ns.schemaId(), ns.runtimeType()};
    meta.valueSchemaId = valueSerializer->schemaId();
    meta.valueTypes = {erasedOf(valueSerializer)};
    return meta;
  }

  static StateMeta list(
      const StateDescriptor& descriptor,
      const NamespaceSerializer& ns,
      const TypeSerializerPtr& elementSerializer) {
    StateMeta meta;
    meta.name = descriptor.name();
    meta.stateKind = StateKind::LIST;
    meta.namespaceKind = ns.kind();
    meta.namespaceType = TypeMeta{ns.schemaId(), ns.runtimeType()};
    meta.valueSchemaId = "list<" + elementSerializer->schemaId() + ">";
    meta.valueTypes = {erasedOf(elementSerializer)};
    return meta;
  }

  static StateMeta map(
      const StateDescriptor& descriptor,
      const NamespaceSerializer& ns,
      const TypeSerializerPtr& userKeySerializer,
      const TypeSerializerPtr& userValueSerializer) {
    StateMeta meta;
    meta.name = descriptor.name();
    meta.stateKind = StateKind::MAP;
    meta.namespaceKind = ns.kind();
    meta.namespaceType = TypeMeta{ns.schemaId(), ns.runtimeType()};
    meta.valueSchemaId = "map<" + userKeySerializer->schemaId() + "," +
        userValueSerializer->schemaId() + ">";
    meta.valueTypes = {
        erasedOf(userKeySerializer), erasedOf(userValueSerializer)};
    return meta;
  }

  static StateMeta aggregating(
      const AggregatingStateDescriptor& descriptor,
      const NamespaceSerializer& ns,
      std::string_view encodingId) {
    StateMeta meta;
    meta.name = descriptor.name();
    meta.stateKind = StateKind::AGGREGATING;
    meta.namespaceKind = ns.kind();
    meta.namespaceType = TypeMeta{ns.schemaId(), ns.runtimeType()};
    meta.valueSchemaId =
        std::string(encodingId) + ":" + descriptor.valueLayoutSchema();
    return meta;
  }
};

/// The engine-facing storage behind a logical state: what a backend
/// creates, registers, snapshots and restores. It holds the state's
/// immutable meta, runs the namespace check every entry shares, and
/// carries the checkpoint plane (per key group snapshot, per entry
/// restore). Typed adapters wrap a storage; the registry holds storages,
/// never adapters, so a same-name reuse shares one storage and its
/// entries.
class StateStorage : public State {
 public:
  explicit StateStorage(std::shared_ptr<NamespaceSerializer> nsSerializer)
      : nsSerializer_(std::move(nsSerializer)) {}

  const StateMeta& metadata() const {
    return meta_;
  }

  /// Serializes this state's entries of one key group; the entries come
  /// out in the storage's stable order so the stream is reproducible.
  virtual void snapshotKeyGroup(
      int32_t keyGroupId,
      CheckpointWriter& writer) = 0;

  /// Restores one entry of the key-group block labeled 'keyGroupId'; the
  /// implementation fails loud when the restored key does not belong to
  /// that key group.
  virtual void restoreEntry(int32_t keyGroupId, CheckpointReader& reader) = 0;

  std::string namespaceSchemaId() const {
    return nsSerializer_->schemaId();
  }

 protected:
  /// The use-time guard of the runtime namespace: the state was created
  /// under one namespace kind (its serializer's), and a namespace of
  /// another kind fails here rather than being probed with.
  void checkNamespace(const Namespace& ns) const {
    nsSerializer_->check(ns);
  }

  void setMeta(StateMeta meta) {
    meta_ = std::move(meta);
  }

  std::shared_ptr<NamespaceSerializer> nsSerializer_;

 private:
  StateMeta meta_;
};

/// Velox-specialized aggregating state: the value is a row of a value
/// RowContainer whose layout the state derives once from the descriptor's
/// acc types, plus the operator-owned plain columns the descriptor
/// declares (a record counter, for instance). On a miss the state
/// materializes a fresh row, writes the operator columns' declared
/// initial values and initializes the accumulators through the
/// operator-registered callback (the operator wraps
/// Aggregate::initializeNewGroups over its own aggregates; a batch of
/// misses initializes through one callback). The state layer has zero
/// dependency on AggregateInfo: it wires the descriptor's aggregate
/// functions to the accumulator layout once at creation (see
/// AggregatingStateDescriptor). The operator drives input and result
/// extraction with its aggregate metadata, either through point callbacks
/// or through the batch row interface. Relevant to Flink AggregatingState.
///
/// The row handles rows()/row() return are opaque to the caller: they go to
/// the aggregate functions and back to remove(), and are never dereferenced
/// or inspected through a RowContainer - the storage behind them is the
/// state's own. A handle stays valid until the next rows()/row() call on
/// the same state or the next commit()/reclaim() on the backend; a caller
/// that needs a row across either fetches it again. Point mutations also
/// invalidate handles for affected entries. The operator-owned
/// columns are read and written through the accessors below, by column
/// index, never through the raw row.
///
/// The API is batch and explicit: keys may repeat (per-row use, 1:1 with the
/// input rows fed to addRawInput) or be deduplicated (distinct use for join
/// build / rank / sorted aggregation). A single implementation covers both
/// granularities; repeated keys return the same row pointer.
///
/// The namespace dimension rides the runtime Namespace contract: methods
/// take the namespace base type, and creation receives the namespace
/// serializer as a runtime object, in the shape of Flink's
/// createInternalState. Neither an operator nor a backend then depends on a
/// concrete namespace type at compile time.
class AggregatingState : public StateStorage {
 public:
  using StateStorage::StateStorage;
  using RowCallback = std::function<void(char*)>;
  using MergeOperatorColumn =
      std::function<int64_t(int32_t column, int64_t left, int64_t right)>;

  /// Exposes a read-only accumulator to result extraction. Returns false
  /// on a miss without creating an entry. The row is scoped to the callback.
  virtual bool get(
      const StateKeyHandle& key,
      const Namespace& ns,
      const RowCallback& read) = 0;

  /// Applies an input to an existing or newly initialized accumulator and
  /// stores the result before returning. The row is scoped to the callback.
  virtual void add(
      const StateKeyHandle& key,
      const Namespace& ns,
      const RowCallback& update) = 0;

  /// Folds existing sources in input order and includes the existing target
  /// last if it was not a source. On success, only the target entry remains.
  /// A merge of multiple entries with operator columns needs a caller-provided
  /// column merge function. An empty or missing source set leaves state intact.
  virtual void mergeNamespaces(
      const StateKeyHandle& key,
      const Namespace& target,
      folly::Range<const Namespace* const*> sources,
      const MergeOperatorColumn& mergeOperatorColumn) = 0;

  /// Batch lookup of value row handles under namespace 'ns'. outRows[i]
  /// receives the value row for keys[i]; a miss creates a new row in the
  /// value storage, inserts it into the state table, and the batch's new
  /// rows are initialized together via one descriptor init callback. When
  /// 'created' is not null, created[i] tells whether this call created
  /// the entry of keys[i] (no entry existed before) - what an operator asks
  /// to tell a first sight (+I) from a continuation (-U/+U): a restored
  /// entry exists, and an entry removed earlier is created again on its
  /// next rows(). Both arrays are caller-owned (out parameters, reused
  /// across batches for zero allocation on the hot path).
  virtual void rows(
      folly::Range<const StateKeyHandle*> keys,
      const Namespace& ns,
      char** outRows,
      bool* created) = 0;

  /// Single-key lookup, e.g. for timer callbacks. Same miss semantics as
  /// rows().
  virtual char* row(const StateKeyHandle& key, const Namespace& ns) = 0;

  /// Drops the entry of (key, ns); a miss is a no-op. Any handle to the
  /// dropped row is invalid afterwards.
  virtual void remove(const StateKeyHandle& key, const Namespace& ns) = 0;

  /// The number of operator-owned columns the descriptor declared, in
  /// declaration order; they follow the accumulators in the row.
  virtual int32_t numOperatorColumns() const = 0;

  /// Reads operator column 'column' of a row handle handed out by rows() /
  /// row(); fixed-width (BIGINT) columns only.
  virtual int64_t readOperatorColumn(const char* row, int32_t column) const = 0;

  /// Writes operator column 'column' of a row handle. Writing the null
  /// flag is not needed: an operator column is never null.
  virtual void
  writeOperatorColumn(char* row, int32_t column, int64_t value) = 0;

 protected:
  static int64_t loadOperatorColumn(const char* row, int32_t offset) {
    int64_t value;
    std::memcpy(&value, row + offset, sizeof(value));
    return value;
  }

  static void storeOperatorColumn(
      char* row,
      int32_t offset,
      int32_t nullByte,
      uint8_t nullMask,
      int64_t value) {
    std::memcpy(row + offset, &value, sizeof(value));
    reinterpret_cast<uint8_t*>(row)[nullByte] &=
        static_cast<uint8_t>(~nullMask);
  }

  std::vector<const Namespace*> distinctMergeSources(
      folly::Range<const Namespace* const*> sources) const {
    struct Hash {
      size_t operator()(const Namespace* ns) const {
        return ns->hash();
      }
    };
    struct Equal {
      bool operator()(const Namespace* left, const Namespace* right) const {
        return left->equals(*right);
      }
    };
    std::vector<const Namespace*> distinct;
    std::unordered_set<const Namespace*, Hash, Equal> seen;
    for (const auto* source : sources) {
      if (source) {
        checkNamespace(*source);
        if (seen.insert(source).second) {
          distinct.push_back(source);
        }
      }
    }
    return distinct;
  }
};

// This class is relevant to Flink org.apache.flink.api.common.MapState.
// get() returns std::nullopt on a miss: MapState has no per-type default
// value to fabricate (Flink throws on a miss for non-nullable types), and
// a silent UV() would turn misses into wrong data - e.g. a false 0 count.
// The legacy face, kept for the operators not yet on the typed API (see
// TypedState.h for the typed one).
template <typename K, typename N, typename UK, typename UV>
class MapState : public State {
 public:
  virtual std::optional<UV>
  get(const K& key, const N& ns, const UK& userKey) = 0;

  virtual void
  put(const K& key, const N& ns, const UK& userKey, const UV& value) = 0;

  virtual std::map<UK, UV> entries(const K& key, const N& ns) = 0;

  virtual void remove(const K& key, const N& ns, const UK& userKey) = 0;
};

// This class is relevant to Flink org.apache.flink.api.common.ListState.
// The legacy face, kept for the operators not yet on the typed API.
template <typename K, typename N, typename T>
class ListState : public State {
 public:
  virtual std::vector<T> get(const K& key, const N& ns) = 0;

  virtual void add(const K& key, const N& ns, const T& value) = 0;

  virtual void remove(const K& key, const N& ns) = 0;
};

// This class is relevant to Flink org.apache.flink.api.common.ValueState.
// The legacy face, kept for the operators not yet on the typed API. V is
// a nullable pointer type: a miss reads as the null pointer (Flink's
// null-on-miss), so a scalar V, whose default value would be
// indistinguishable from a stored zero, is refused at compile time; the
// typed face (TypedValueState, optional<V>) is where scalars live.
template <typename K, typename N, typename V>
class ValueState : public State {
 public:
  static_assert(
      std::is_pointer_v<V> || is_shared_ptr_v<V>,
      "The legacy ValueState requires a nullable pointer value type (a raw or smart pointer): a miss reads as the null pointer; scalar values need the typed TypedValueState<N, V> with optional<V>");

  virtual V value(const K& key, const N& ns) = 0;

  virtual void update(const K& key, const N& ns, const V& value) = 0;

  virtual void remove(const K& key, const N& ns) = 0;
};

// The engine-facing half of the value / list / map families, the
// counterpart of the typed interfaces in TypedState.h: the namespace rides
// the runtime Namespace contract (as AggregatingState's does) and the user
// values ride type erasure - shared_ptr<const void> handles produced and
// consumed through the descriptor's serializer (TypeSerializer<D>, see
// serializeTypeErased in TypeSerializer.h) - so a backend creates and
// serves the storage without knowing the user types at compile time. The
// typed face hands operators the TypedValueState / TypedListState /
// TypedMapState adapters over it. Relevant to Flink's StateTable<K, N, S>,
// whose S is described at runtime by a serializer.
//
// The handles are value-semantic: a non-shared_ptr value is boxed into an
// owning copy, a shared_ptr value shares an immutable value. They are not
// a mutable lease on stored state - nothing here writes a handle back, and
// a backend that caches values for write-back needs an explicit
// mutate / commit interface of its own rather than these handles, unlike
// AggregatingState's in-place row handles above.
class ValueStateStorage : public StateStorage {
 public:
  using StateStorage::StateStorage;

  virtual std::shared_ptr<const void> value(
      const StateKeyHandle& key,
      const Namespace& ns) = 0;

  virtual void update(
      const StateKeyHandle& key,
      const Namespace& ns,
      std::shared_ptr<const void> value) = 0;

  virtual void remove(const StateKeyHandle& key, const Namespace& ns) = 0;
};

class ListStateStorage : public StateStorage {
 public:
  using StateStorage::StateStorage;

  virtual std::vector<std::shared_ptr<const void>> get(
      const StateKeyHandle& key,
      const Namespace& ns) = 0;

  virtual void add(
      const StateKeyHandle& key,
      const Namespace& ns,
      std::shared_ptr<const void> value) = 0;

  /// Replaces the whole list. An empty list removes the state entry.
  virtual void update(
      const StateKeyHandle& key,
      const Namespace& ns,
      std::vector<std::shared_ptr<const void>> values) = 0;

  virtual void remove(const StateKeyHandle& key, const Namespace& ns) = 0;
};

class MapStateStorage : public StateStorage {
 public:
  using StateStorage::StateStorage;

  virtual const TypeSerializerPtr& userKeySerializer() const = 0;

  /// nullopt when no map is stored under (key, ns) or the user key is
  /// absent; an engaged (possibly null) handle when the user key is
  /// present - a null handle is a stored null value, which the typed face
  /// reports as such. 'userKey' here and in remove() is a lookup handle -
  /// the caller may pass a view (viewType) that it keeps alive for the
  /// call, so the storage compares it and never keeps it; put() stores its
  /// handle.
  virtual std::optional<std::shared_ptr<const void>> get(
      const StateKeyHandle& key,
      const Namespace& ns,
      const std::shared_ptr<const void>& userKey) = 0;

  virtual void put(
      const StateKeyHandle& key,
      const Namespace& ns,
      std::shared_ptr<const void> userKey,
      std::shared_ptr<const void> value) = 0;

  /// The user entries in the storage's user-key order, the order the user
  /// key serializer's lessTypeErased defines.
  virtual std::vector<
      std::pair<std::shared_ptr<const void>, std::shared_ptr<const void>>>
  entries(const StateKeyHandle& key, const Namespace& ns) = 0;

  virtual void remove(
      const StateKeyHandle& key,
      const Namespace& ns,
      const std::shared_ptr<const void>& userKey) = 0;
};

} // namespace facebook::velox::stateful
