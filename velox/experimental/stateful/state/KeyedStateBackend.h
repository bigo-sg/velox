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

#include "velox/common/base/Exceptions.h"
#include "velox/common/memory/MemoryPool.h"
#include "velox/experimental/stateful/InternalTimerService.h"
#include "velox/experimental/stateful/state/CheckpointListener.h"
#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/NamespaceSerializer.h"
#include "velox/experimental/stateful/state/Snapshotable.h"
#include "velox/experimental/stateful/state/State.h"
#include "velox/experimental/stateful/state/StateDescriptor.h"
#include "velox/experimental/stateful/state/TypedState.h"
#include "velox/experimental/stateful/window/Window.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::stateful {

/// Where a backend is in its life. The lifecycle entry points (restore /
/// snapshot / close) check it; per-entry writes do not.
enum class BackendPhase { kRegistering, kRestoring, kRunning, kClosed };

// This class is relevant to Flink
// org.apache.flink.runtime.state.KeyedStateBackend.
///
// This class is relevant to Flink
// org.apache.flink.runtime.state.KeyedStateBackend.
class KeyedStateBackend : public Snapshotable, public CheckpointListener {
 public:
  /// Virtual because owners hold the backend through base pointers: the
  /// operator's typed face (TypedKeyedStateBackend<K> below) and the
  /// type-erased checkpoint-walk door alike.
  virtual ~KeyedStateBackend() = default;

  // Keep the checkpoint-side snapshot(int64_t, int64_t, CheckpointOptions)
  // visible: the streaming snapshot() below would otherwise hide it for
  // callers going through this base class.
  using Snapshotable::snapshot;

  /// Writes the whole keyed state as a checkpoint stream to 'sink': what
  /// the stateful operators' checkpoint walk collects through
  /// StatefulOperator::snapshotState - byte-level checkpointing owned by
  /// the backend, not the operator. The backend commits its in-memory
  /// changes (commit()) and releases dead resources (reclaim()) first, so
  /// the stream reflects every state entry and no dead key row sits across
  /// the barrier. Allowed while registering or running; refused while
  /// restoring or after close. Implementations must write through the sink
  /// and must not require the stream to be buffered in full.
  virtual void snapshot(CheckpointSink& sink) {
    VELOX_CHECK(
        phase_ == BackendPhase::kRegistering ||
            phase_ == BackendPhase::kRunning,
        "A keyed state backend cannot snapshot while {}",
        phaseName(phase_));
    onSnapshot(sink);
  }

  /// Enters the restoring phase. A no-op while already restoring; refused
  /// once the backend is running (production restore happens at
  /// initialization, before any input) or closed.
  virtual void beginRestore() {
    VELOX_CHECK(
        phase_ == BackendPhase::kRegistering ||
            phase_ == BackendPhase::kRestoring,
        "A keyed state backend cannot begin a restore while {}",
        phaseName(phase_));
    if (phase_ == BackendPhase::kRegistering) {
      phase_ = BackendPhase::kRestoring;
      onBeginRestore();
    }
  }

  /// Reads a checkpoint stream produced by snapshot(CheckpointSink&) back
  /// into the states registered before the call (an entry in the stream
  /// overwrites a live entry of the same key, a live entry the stream
  /// does not carry is left alone). Only valid between beginRestore and
  /// completeRestore; the walk calls it once per assigned stream, a
  /// covering stream at a time, and the pieces of a scale-down in
  /// sequence. Handles handed out before restore do not survive it.
  /// Implementations must consume the stream through 'source' and must not
  /// require it to be buffered in full.
  virtual void restore(CheckpointSource& source) {
    VELOX_CHECK(
        phase_ == BackendPhase::kRestoring,
        "A keyed state backend can only restore between beginRestore and completeRestore, not while {}",
        phaseName(phase_));
    onRestore(source);
  }

  /// Leaves the restoring phase: the backend is running. A no-op while
  /// already running; refused before beginRestore or after close.
  virtual void completeRestore() {
    VELOX_CHECK(
        phase_ == BackendPhase::kRestoring || phase_ == BackendPhase::kRunning,
        "A keyed state backend cannot complete a restore while {}",
        phaseName(phase_));
    if (phase_ == BackendPhase::kRestoring) {
      phase_ = BackendPhase::kRunning;
      onCompleteRestore();
    }
  }

  /// Releases the backend's resources (storages, key table, ...). Valid in
  /// any phase and idempotent: an operator's close() and its destructor
  /// both call it, and the second call finds nothing to do. Nothing but
  /// close() is allowed afterwards.
  virtual void close() {
    if (phase_ == BackendPhase::kClosed) {
      return;
    }
    phase_ = BackendPhase::kClosed;
    onClose();
  }

  BackendPhase phase() const {
    return phase_;
  }

  /// Convenience: writes the checkpoint stream into an in-memory buffer and
  /// returns it. Backends whose state is fully resident materialize the
  /// stream; the streaming interface exists so they need not.
  std::string snapshotBytes() {
    BufferCheckpointSink sink;
    snapshot(sink);
    return sink.finish();
  }

  /// Convenience for a single stream outside the walk (tests, tools):
  /// feeds the given stream to restore(CheckpointSource&) between its own
  /// beginRestore / completeRestore pair. The walk pairs the stream
  /// restores itself and calls restore(CheckpointSource&) directly.
  void restoreBytes(std::string_view bytes) {
    beginRestore();
    BufferCheckpointSource source(bytes);
    restore(source);
    completeRestore();
  }

  /// Commits state changes this backend still holds in memory to its
  /// storage. No-op for backends whose state is committed in place.
  virtual void commit() = 0;

  /// Releases resources no state entry refers to any more (index entries,
  /// cached rows, ...). Callers must not hold any accessor result across
  /// it. Implementations may make it a no-op.
  virtual void reclaim() = 0;

  virtual std::shared_ptr<MapState<uint32_t, int, RowVectorPtr, int>>
  getOrCreateMapState(StateDescriptor& stateDescriptor) = 0;

  virtual std::shared_ptr<ListState<uint32_t, int64_t, RowVectorPtr>>
  getOrCreateListState(StateDescriptor& stateDescriptor) = 0;

  virtual std::shared_ptr<ValueState<int64_t, int64_t, RowVectorPtr>>
  getOrCreateValueState(StateDescriptor& stateDescriptor) = 0;

  virtual std::shared_ptr<ValueState<uint32_t, TimeWindow, RowVectorPtr>>
  getOrCreateGroupValueState(StateDescriptor& stateDescriptor) = 0;

  virtual std::shared_ptr<MapState<uint32_t, int, TimeWindow, TimeWindow>>
  getOrCreateGroupMapState(StateDescriptor& stateDescriptor) = 0;

  virtual std::shared_ptr<MapState<uint32_t, int, uint32_t, RowVectorPtr>>
  getOrCreateRankMapState(StateDescriptor& stateDescriptor) = 0;

  // TODO: Flink create PriorityQueue.
  virtual std::shared_ptr<InternalTimerService<int64_t, int64_t>>
  createTimerService(Triggerable<int64_t, int64_t>* triggerable) = 0;

  virtual std::shared_ptr<InternalTimerService<int64_t, TimeWindow>>
  createGroupWindowAggTimerService(
      Triggerable<int64_t, TimeWindow>* triggerable) = 0;

  // --- The lifecycle hooks a backend implements; the public entry points
  // above run the phase checks and call these.

  /// The snapshot body: commit, reclaim, write the stream.
  virtual void onSnapshot(CheckpointSink& sink) = 0;

  /// The restore body for one stream.
  virtual void onRestore(CheckpointSource& source) = 0;

  /// Runs once when the backend enters the restoring phase.
  virtual void onBeginRestore() {}

  /// Runs once when the backend leaves the restoring phase.
  virtual void onCompleteRestore() {}

  /// Releases the backend's resources; runs once, from close().
  virtual void onClose() {}

 private:
  static const char* phaseName(BackendPhase phase) {
    switch (phase) {
      case BackendPhase::kRegistering:
        return "registering";
      case BackendPhase::kRestoring:
        return "restoring";
      case BackendPhase::kRunning:
        return "running";
      case BackendPhase::kClosed:
        return "closed";
    }
    return "unknown";
  }

  BackendPhase phase_{BackendPhase::kRegistering};
};

class KeyIndex;

/// The K-typed face of a keyed state backend: what an operator works
/// through without knowing which engine storage is behind it. K is the
/// operator's key type (StateKeyHandle, the one key handle every key space
/// produces) - only the operator names it, so this base is a template layered
/// on the type-erased KeyedStateBackend above (the door the checkpoint walk
/// uses), and creation goes through the free function template
/// createKeyedStateBackend<K> declared in KeyedStateBackendFactory.h rather
/// than a virtual: a virtual function cannot be a template. That limit
/// shapes the state factories too: a factory that returned ValueState<K, N,
/// V> could not be virtual, so each family is two pieces - a single
/// virtual that creates the engine's erased storage (the namespace as a
/// runtime serializer object, the user values as handles through the
/// descriptor's serializers: ValueStateStorage<K> and its siblings), and a
/// template on this face that wraps that storage in the typed state the
/// operators call (TypedValueState<K, N, V> and its siblings). The
/// aggregating family needs only the virtual: its values are opaque row
/// handles, so its typed state is not parameterized on them.
///
/// The checkpoint and commit plane (snapshot(CheckpointSink&), restore(
/// CheckpointSource&), commit(), reclaim() and the byte conveniences) is
/// the erased base's: operators and the checkpoint walk reach it through
/// the same base pointers, so the typed face repeats none of it.
///
/// This class is relevant to Flink
/// org.apache.flink.runtime.state.KeyedStateBackend<K>.
template <typename K>
class TypedKeyedStateBackend : public KeyedStateBackend {
 public:
  /// The key-resolution door KeySelector<K>s bind to and probe through;
  /// K is this backend's key representation, the same K the states take.
  virtual KeyIndex& keyIndex() = 0;

  /// Size of the key-group space: keyGroup = hash % maxParallelism.
  virtual uint32_t maxParallelism() const = 0;

  /// Inclusive start of this backend's key-group sub-range.
  virtual uint32_t startKeyGroup() const = 0;

  /// Number of key groups in this backend's sub-range.
  virtual uint32_t numKeyGroups() const = 0;

  /// Creates or returns the aggregating state of 'descriptor' under the
  /// namespace type carried by 'nsSerializer' — the namespace as a runtime
  /// object instead of a static type, in the shape of Flink's
  /// createInternalState, which receives the namespace serializer as an
  /// argument. The returned state's methods take the Namespace base type.
  virtual std::shared_ptr<AggregatingState<K>> getOrCreateAggregatingState(
      const AggregatingStateDescriptor& descriptor,
      std::shared_ptr<NamespaceSerializer> nsSerializer) = 0;

  /// The value / list / map families, engine half: the erased storage of
  /// 'descriptor', under the namespace type 'nsSerializer' serves, with the
  /// user values serialized by the given serializer(s) - the descriptor's,
  /// passed explicitly because the erased descriptor base does not carry
  /// them. A second call with the same name returns the same storage; its
  /// namespace schema id must match the serializer the storage was created
  /// under, and the typed templates below check the value serializers the
  /// same way before casting any handle.
  virtual std::shared_ptr<ValueStateStorage<K>> getOrCreateValueStateStorage(
      const StateDescriptor& descriptor,
      TypeSerializerPtr valueSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer) = 0;

  virtual std::shared_ptr<ListStateStorage<K>> getOrCreateListStateStorage(
      const StateDescriptor& descriptor,
      TypeSerializerPtr elementSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer) = 0;

  virtual std::shared_ptr<MapStateStorage<K>> getOrCreateMapStateStorage(
      const StateDescriptor& descriptor,
      TypeSerializerPtr userKeySerializer,
      TypeSerializerPtr userValueSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer) = 0;

  /// The value / list / map families, operator half: the typed state over
  /// the storage above, with the namespace type carried by N's serializer.
  /// The adapter is created per call over the shared storage; a same-name
  /// descriptor with another value type fails at the adapter's check.
  template <typename N, typename V>
  std::shared_ptr<ValueState<K, N, V>> getOrCreateValueState(
      const ValueStateDescriptor<V>& descriptor) {
    return std::make_shared<TypedValueState<K, N, V>>(
        getOrCreateValueStateStorage(
            descriptor,
            descriptor.serializer(),
            NamespaceSerializerTraits<N>::create()),
        descriptor.serializer(),
        descriptor.name());
  }

  template <typename N, typename T>
  std::shared_ptr<ListState<K, N, T>> getOrCreateListState(
      const ListStateDescriptor<T>& descriptor) {
    return std::make_shared<TypedListState<K, N, T>>(
        getOrCreateListStateStorage(
            descriptor,
            descriptor.serializer(),
            NamespaceSerializerTraits<N>::create()),
        descriptor.serializer(),
        descriptor.name());
  }

  template <typename N, typename UK, typename UV>
  std::shared_ptr<MapState<K, N, UK, UV>> getOrCreateMapState(
      const MapStateDescriptor<UK, UV>& descriptor) {
    return std::make_shared<TypedMapState<K, N, UK, UV>>(
        getOrCreateMapStateStorage(
            descriptor,
            descriptor.keySerializer(),
            descriptor.valueSerializer(),
            NamespaceSerializerTraits<N>::create()),
        descriptor.keySerializer(),
        descriptor.valueSerializer(),
        descriptor.name());
  }
};

using KeyedStateBackendPtr = std::shared_ptr<KeyedStateBackend>;

} // namespace facebook::velox::stateful
