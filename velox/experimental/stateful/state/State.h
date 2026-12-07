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
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>
#include "velox/common/base/Exceptions.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/Namespace.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::stateful {

// This class is relevant to Flink org.apache.flink.api.common.State.
class State {
 public:
  static const int VOID_NAMESPACE = 0;
  virtual ~State() = default;
  virtual void clear() = 0;

  /// Checkpoint plane of the heap storage: serializes this state's entries
  /// of one key group / deserializes one entry, and reports the schema ids
  /// the backend cross-checks against the checkpoint header. Implemented by
  /// the heap state handles; states that predate the typed API keep the
  /// defaults and never take part in heap checkpoints.
  virtual void snapshotKeyGroup(
      int32_t /* keyGroupId */,
      CheckpointWriter& /* writer */) {
    VELOX_NYI("This state does not support key-group snapshots");
  }

  /// Restores one entry of the key-group block labeled 'keyGroupId'; the
  /// implementation fails loud when the restored key does not belong to
  /// that key group.
  virtual void restoreEntry(
      int32_t /* keyGroupId */,
      CheckpointReader& /* reader */) {
    VELOX_NYI("This state does not support entry restore");
  }

  virtual std::string namespaceSchemaId() const {
    return "";
  }

  virtual std::string valueSchemaId() const {
    return "";
  }
};

using StatePtr = std::shared_ptr<State>;

/// Fails loud when a restored entry's key does not belong to the key-group
/// block it rides in: a mislabeled or reordered stream must not place
/// entries into the wrong key group's StateMap. Every heap state runs this
/// right after deserializing an entry's key.
template <typename K>
void checkEntryKeyGroup(const K& key, int32_t keyGroupId) {
  VELOX_CHECK_EQ(
      key.keyGroup(),
      static_cast<uint32_t>(keyGroupId),
      "Corrupt checkpoint: entry key belongs to key group {} but rides in the block of {}",
      key.keyGroup(),
      keyGroupId);
}

/// Velox-specialized aggregating state: the value is a row of a value
/// RowContainer whose layout the state derives once from the descriptor's
/// acc types. On a miss the state materializes a fresh row and initializes
/// it through the operator-registered callback (the operator wraps
/// Aggregate::initializeNewGroups over its own aggregates; a batch of misses
/// initializes through one callback). The state layer has zero dependency on
/// AggregateInfo: it wires the descriptor's aggregate functions to the
/// accumulator layout once at creation (see AggregatingStateDescriptor) and
/// otherwise never calls them; the operator drives addRawInput itself with
/// its own aggregate metadata, and the state never orchestrates accumulation.
/// Relevant to Flink AggregatingState.
///
/// The row handles rows()/row() return are opaque to the caller: they go to
/// the aggregate functions and back to remove(), and are never dereferenced
/// or inspected through a RowContainer - the storage behind them is the
/// state's own. A handle stays valid until the next rows()/row() call on
/// the same state or the next commit()/reclaim() on the backend; a caller
/// that needs a row across either fetches it again.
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
template <typename K>
class AggregatingState : public State {
 public:
  /// Batch lookup of value row handles under namespace 'ns'. outRows[i]
  /// receives the value row for keys[i]; a miss creates a new row in the
  /// value storage, inserts it into the state table, and the batch's new
  /// rows are initialized together via one descriptor init callback.
  /// When 'created' is not null, created[i] tells whether this call created
  /// the entry of keys[i] (no entry existed before) - what an operator asks
  /// to tell a first sight (+I) from a continuation (-U/+U): a restored
  /// entry exists, and an entry removed earlier is created again on its
  /// next rows(). Both arrays are caller-owned (out parameters, reused
  /// across batches for zero allocation on the hot path).
  virtual void rows(
      folly::Range<const K*> keys,
      const Namespace& ns,
      char** outRows,
      bool* created) = 0;

  /// Single-key lookup, e.g. for timer callbacks. Same miss semantics as
  /// rows().
  virtual char* row(const K& key, const Namespace& ns) = 0;

  /// Drops the entry of (key, ns); a miss is a no-op. Any handle to the
  /// dropped row is invalid afterwards.
  virtual void remove(const K& key, const Namespace& ns) = 0;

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
};

// This class is relevant to Flink org.apache.flink.api.common.MapState.
// get() returns std::nullopt on a miss: MapState has no per-type default
// value to fabricate (Flink throws on a miss for non-nullable types), and
// a silent UV() would turn misses into wrong data - e.g. a false 0 count.
template <typename K, typename N, typename UK, typename UV>
class MapState : public State {
 public:
  virtual std::optional<UV>
  get(const K& key, const N& ns, const UK& userKey) = 0;

  virtual void
  put(const K& key, const N& ns, const UK& userKey, const UV& value) = 0;

  virtual std::map<UK, UV> entries(const K& key, const N& ns) = 0;

  virtual void remove(const K& key, const N& ns, const UK& userKey) = 0;

  virtual MapVectorPtr vectorGet(const K& key, const N& ns) {
    return nullptr;
  }

  virtual void vectorPut(const K& key, const N& ns, const MapVectorPtr& vec) {}
};

// This class is relevant to Flink org.apache.flink.api.common.ListState.
template <typename K, typename N, typename T>
class ListState : public State {
 public:
  virtual std::vector<T> get(const K& key, const N& ns) = 0;

  virtual void add(const K& key, const N& ns, const T& value) = 0;

  virtual void remove(const K& key, const N& ns) = 0;

  virtual ArrayVectorPtr vectorGet(const K& key, const N& ns) {
    return nullptr;
  }

  virtual void
  vectorUpdate(const K& key, const N& ns, const ArrayVectorPtr& vec) {}

  virtual void vectorAdd(const K& key, const N& ns, const ArrayVectorPtr& vec) {
  }
};

// This class is relevant to Flink org.apache.flink.api.common.ValueState.
template <typename K, typename N, typename V>
class ValueState : public State {
 public:
  virtual V value(const K& key, const N& ns) = 0;

  virtual void update(const K& key, const N& ns, const V& value) = 0;

  virtual void remove(const K& key, const N& ns) = 0;
};

// The engine-facing half of the value / list / map families, the
// counterpart of the typed interfaces above: the namespace rides the
// runtime Namespace contract (as AggregatingState's does) and the user
// values ride type erasure - shared_ptr<void> handles produced and consumed
// through the descriptor's serializer (TypeSerializer<D>, see
// serializeTypeErased in TypeSerializer.h) - so a backend creates and
// serves the storage without knowing the user types at compile time. The
// typed face hands operators the TypedValueState / TypedListState /
// TypedMapState adapters over it (TypedState.h). Relevant to Flink's
// StateTable<K, N, S>, whose S is described at runtime by a serializer.
// Every storage names the serializer it was created under: an adapter
// checks it once against its own value type before casting handles.
template <typename K>
class ValueStateStorage : public State {
 public:
  virtual const TypeSerializerPtr& serializer() const = 0;

  /// The value under (key, ns) as an erased handle, nullptr on a miss.
  virtual std::shared_ptr<const void> value(
      const K& key,
      const Namespace& ns) = 0;

  virtual void update(
      const K& key,
      const Namespace& ns,
      std::shared_ptr<const void> value) = 0;

  virtual void remove(const K& key, const Namespace& ns) = 0;
};

template <typename K>
class ListStateStorage : public State {
 public:
  virtual const TypeSerializerPtr& serializer() const = 0;

  virtual std::vector<std::shared_ptr<const void>> get(
      const K& key,
      const Namespace& ns) = 0;

  virtual void
  add(const K& key, const Namespace& ns, std::shared_ptr<const void> value) = 0;

  virtual void remove(const K& key, const Namespace& ns) = 0;
};

template <typename K>
class MapStateStorage : public State {
 public:
  virtual const TypeSerializerPtr& userKeySerializer() const = 0;

  virtual const TypeSerializerPtr& userValueSerializer() const = 0;

  /// nullptr when no map is stored under (key, ns) or the user key is
  /// absent. 'userKey' here and in remove() is a lookup handle - the caller
  /// may pass a view (viewType) that it keeps alive for the call, so the
  /// storage compares it and never keeps it; put() stores its handle.
  virtual std::shared_ptr<const void> get(
      const K& key,
      const Namespace& ns,
      const std::shared_ptr<const void>& userKey) = 0;

  virtual void put(
      const K& key,
      const Namespace& ns,
      std::shared_ptr<const void> userKey,
      std::shared_ptr<const void> value) = 0;

  /// The user entries in the storage's user-key order, the order the user
  /// key serializer's lessTypeErased defines.
  virtual std::vector<
      std::pair<std::shared_ptr<const void>, std::shared_ptr<const void>>>
  entries(const K& key, const Namespace& ns) = 0;

  virtual void remove(
      const K& key,
      const Namespace& ns,
      const std::shared_ptr<const void>& userKey) = 0;
};

} // namespace facebook::velox::stateful
