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
#include <memory>

#include <folly/logging/xlog.h>
#include <string>
#include <unordered_map>
#include <vector>

#include "velox/common/base/Exceptions.h"
#include "velox/experimental/stateful/KeyedStateSpec.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/HeapAggregatingState.h"
#include "velox/experimental/stateful/state/HeapStateStorage.h"
#include "velox/experimental/stateful/state/KeyIndex.h"
#include "velox/experimental/stateful/state/KeyTable.h"
#include "velox/experimental/stateful/state/KeyedStateBackend.h"
#include "velox/experimental/stateful/state/StateBackend.h"
#include "velox/experimental/stateful/state/StateDescriptor.h"
#include "velox/experimental/stateful/state/StateTable.h"

namespace facebook::velox::stateful {

/// Heap-backed keyed state storage, generic on the key type K (a StateKey
/// subclass), as in Flink AbstractKeyedStateBackend<K>. The namespace is a
/// runtime object on the aggregating plane: getOrCreateAggregatingState is
/// a virtual of TypedKeyedStateBackend<K> taking the namespace serializer,
/// so an operator never downcasts to this class for it. The value / list /
/// map families are still class templates over N (a virtual function
/// cannot be a template) and sit below the typed interface until their
/// operators migrate.
///
/// The backend owns its key table (KeyTable, built at construction from the
/// plan-declared key types) and is instantiated over RowContainerStateKey,
/// the row-view key of that table: every state handle, every KeySelector
/// bound through keyIndex() and every restored key probes this one table,
/// so a key restored from a checkpoint and a key probed at runtime are the
/// same row and the same bucket entry.
///
/// The backend keeps one by-name registry of state handles (createdStates_,
/// relevant to Flink createdKVStates); registration, snapshot and restore
/// all go through it, while the runtime hot path goes through the typed
/// handle. Each handle owns its state table: Flink's backend-owned table
/// registry exists because Flink restores a checkpoint before the states
/// are created and must hold the tables until then, whereas here the
/// operator registers its states first and restore is dispatched to the
/// registered handles, so the extra registry has no role.
///
/// The interface of the non-template base KeyedStateBackend predates the
/// typed state API: its state factory methods do not fit (K, N) and are
/// overridden as not-implemented until the stateful operators migrate.
template <typename K>
class HeapKeyedStateBackend : public TypedKeyedStateBackend<K> {
  // The heap backend's key space is its key table's rows: K is that row
  // view, which is also what its states and serializer are typed on.
  static_assert(std::is_same_v<K, RowContainerStateKey>);

 public:
  /// 'keyTypes' are the key column types as declared by the plan; the key
  /// table (the key RowContainer, the hash table behind probe, the stable
  /// hash chain, the key serializer) is built here, at construction, and
  /// owned by this backend for its lifetime - keys can be restored before
  /// the first input arrives, and everything that derives key identity
  /// probes this one table. 'maxParallelism' defines the key-group space,
  /// hash % maxParallelism, and stays stable across rescale;
  /// 'startKeyGroup' and 'numKeyGroups' describe this backend's key-group
  /// sub-range (all state tables bucket over exactly this range).
  HeapKeyedStateBackend(
      std::vector<TypePtr> keyTypes,
      uint32_t maxParallelism,
      uint32_t startKeyGroup,
      uint32_t numKeyGroups,
      memory::MemoryPool* pool)
      : keyTable_(std::make_unique<KeyTable>(
            std::move(keyTypes),
            maxParallelism,
            pool)),
        keySerializer_(keyTable_->keySerializer()),
        maxParallelism_(maxParallelism),
        startKeyGroup_(startKeyGroup),
        numKeyGroups_(numKeyGroups) {
    VELOX_CHECK(numKeyGroups > 0, "numKeyGroups must be greater than 0");
    VELOX_CHECK(
        static_cast<uint64_t>(startKeyGroup) + numKeyGroups <= maxParallelism,
        "Key-group range [{}, {}) exceeds maxParallelism {}",
        startKeyGroup,
        startKeyGroup + numKeyGroups,
        maxParallelism);
  }

  /// The backend-owned key table; KeySelectors bind to it and probe
  /// through their own scratch, restore goes through its private door.
  KeyIndex<K>& keyIndex() override {
    return *keyTable_;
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

  /// Streams handed to onRestore() whose key-group range did not overlap
  /// this backend's; skipped whole, never restored (see onRestore).
  uint64_t skippedNonOverlappingStreams() const {
    return skippedNonOverlappingStreams_;
  }

  /// Heap state entries are written in place as the accessors mutate them;
  /// nothing is staged outside storage.
  void commit() override {}

  /// Erases key rows no state entry references any more (see
  /// KeyTable::advance). Operators call this at the end of each input
  /// batch; snapshot(CheckpointSink&) runs it first, so dead key rows never
  /// sit across a checkpoint barrier.
  void reclaim() override {
    keyTable_->advance();
  }

  // The pre-generic interface of the base; the stateful operators migrate
  // to the typed API below.
  std::shared_ptr<MapState<uint32_t, int, RowVectorPtr, int>>
  getOrCreateMapState(StateDescriptor& /*stateDescriptor*/) override {
    VELOX_NYI("getOrCreateMapState is not available on the heap backend");
  }

  std::shared_ptr<ListState<uint32_t, int64_t, RowVectorPtr>>
  getOrCreateListState(StateDescriptor& /*stateDescriptor*/) override {
    VELOX_NYI("getOrCreateListState is not available on the heap backend");
  }

  std::shared_ptr<ValueState<int64_t, int64_t, RowVectorPtr>>
  getOrCreateValueState(StateDescriptor& /*stateDescriptor*/) override {
    VELOX_NYI("getOrCreateValueState is not available on the heap backend");
  }

  std::shared_ptr<ValueState<uint32_t, TimeWindow, RowVectorPtr>>
  getOrCreateGroupValueState(StateDescriptor& /*stateDescriptor*/) override {
    VELOX_NYI(
        "getOrCreateGroupValueState is not available on the heap backend");
  }

  std::shared_ptr<MapState<uint32_t, int, TimeWindow, TimeWindow>>
  getOrCreateGroupMapState(StateDescriptor& /*stateDescriptor*/) override {
    VELOX_NYI("getOrCreateGroupMapState is not available on the heap backend");
  }

  std::shared_ptr<MapState<uint32_t, int, uint32_t, RowVectorPtr>>
  getOrCreateRankMapState(StateDescriptor& /*stateDescriptor*/) override {
    VELOX_NYI("getOrCreateRankMapState is not available on the heap backend");
  }

  std::shared_ptr<InternalTimerService<int64_t, int64_t>> createTimerService(
      Triggerable<int64_t, int64_t>* /*triggerable*/) override {
    VELOX_NYI("createTimerService is not available on the heap backend");
  }

  std::shared_ptr<InternalTimerService<int64_t, TimeWindow>>
  createGroupWindowAggTimerService(
      Triggerable<int64_t, TimeWindow>* /*triggerable*/) override {
    VELOX_NYI(
        "createGroupWindowAggTimerService is not available on the heap backend");
  }

  // The pre-generic snapshot plane stays a no-op until the stateful
  // operators migrate; the streaming plane is onSnapshot() below (the
  // base's snapshot(CheckpointSink&) checks the phase, then calls it). The
  // using-declaration keeps that streaming snapshot visible next to this
  // override.
  using KeyedStateBackend::snapshot;
  void snapshot(
      int64_t /*checkpointId*/,
      int64_t /*timestamp*/,
      CheckpointOptions /*checkpointOptions*/) override {}

  void notifyCheckpointComplete(int64_t /*checkpointId*/) override {}

  void notifyCheckpointAborted(int64_t /*checkpointId*/) override {}

  // The typed-face templates (getOrCreateValueState<N, V> and siblings)
  // over the storages below; brought into scope because the pre-generic
  // virtuals of the same names above would otherwise hide them.
  using TypedKeyedStateBackend<K>::getOrCreateValueState;
  using TypedKeyedStateBackend<K>::getOrCreateListState;
  using TypedKeyedStateBackend<K>::getOrCreateMapState;

  // --- Typed state API ---

  /// Returns the aggregating state of 'descriptor' under the namespace
  /// type carried by 'nsSerializer', creating the state table and the
  /// handle on the first call; a second call with the same name returns
  /// the same state, and its namespace schema id must match the serializer
  /// the state was created under.
  std::shared_ptr<AggregatingState<K>> getOrCreateAggregatingState(
      const AggregatingStateDescriptor& descriptor,
      std::shared_ptr<NamespaceSerializer> nsSerializer) override {
    if (auto state = findState<AggregatingState<K>>(descriptor.name())) {
      VELOX_CHECK_EQ(
          state->namespaceSchemaId(),
          nsSerializer->schemaId(),
          "State '{}' is already registered under a different namespace type",
          descriptor.name());
      return state;
    }
    auto state = std::make_shared<HeapAggregatingState<K>>(
        std::make_shared<StateTable<K, char*>>(
            startKeyGroup_, numKeyGroups_, keyTable_->keyLifecycle()),
        descriptor,
        keySerializer_,
        std::move(nsSerializer));
    createdStates_.emplace(descriptor.name(), state);
    return state;
  }

  // The value / list / map families, engine half (the typed templates on
  // the typed face wrap these): one erased storage per name, its StateTable
  // reporting entry existence to the key table's lifecycle like the
  // aggregating state's. A second call with the same name returns the
  // storage, under the same namespace-type check; the value serializers
  // are checked against it by the typed adapter.
  std::shared_ptr<ValueStateStorage<K>> getOrCreateValueStateStorage(
      const StateDescriptor& descriptor,
      TypeSerializerPtr valueSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer) override {
    if (auto state = findState<ValueStateStorage<K>>(descriptor.name())) {
      checkNamespaceSchema(
          descriptor, state->namespaceSchemaId(), nsSerializer);
      return state;
    }
    auto state = std::make_shared<HeapValueStateStorage<K>>(
        std::make_shared<StateTable<K, std::shared_ptr<const void>>>(
            startKeyGroup_, numKeyGroups_, keyTable_->keyLifecycle()),
        std::move(valueSerializer),
        keySerializer_,
        std::move(nsSerializer));
    createdStates_.emplace(descriptor.name(), state);
    return state;
  }

  std::shared_ptr<ListStateStorage<K>> getOrCreateListStateStorage(
      const StateDescriptor& descriptor,
      TypeSerializerPtr elementSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer) override {
    if (auto state = findState<ListStateStorage<K>>(descriptor.name())) {
      checkNamespaceSchema(
          descriptor, state->namespaceSchemaId(), nsSerializer);
      return state;
    }
    auto state = std::make_shared<HeapListStateStorage<K>>(
        std::make_shared<StateTable<
            K,
            std::shared_ptr<typename HeapListStateStorage<K>::List>>>(
            startKeyGroup_, numKeyGroups_, keyTable_->keyLifecycle()),
        std::move(elementSerializer),
        keySerializer_,
        std::move(nsSerializer));
    createdStates_.emplace(descriptor.name(), state);
    return state;
  }

  std::shared_ptr<MapStateStorage<K>> getOrCreateMapStateStorage(
      const StateDescriptor& descriptor,
      TypeSerializerPtr userKeySerializer,
      TypeSerializerPtr userValueSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer) override {
    if (auto state = findState<MapStateStorage<K>>(descriptor.name())) {
      checkNamespaceSchema(
          descriptor, state->namespaceSchemaId(), nsSerializer);
      return state;
    }
    auto state = std::make_shared<HeapMapStateStorage<K>>(
        std::make_shared<StateTable<
            K,
            std::shared_ptr<typename HeapMapStateStorage<K>::Map>>>(
            startKeyGroup_, numKeyGroups_, keyTable_->keyLifecycle()),
        std::move(userKeySerializer),
        std::move(userValueSerializer),
        keySerializer_,
        std::move(nsSerializer));
    createdStates_.emplace(descriptor.name(), state);
    return state;
  }

  // --- Typed snapshot / restore plane ---

  /// Serializes the entries of all registered states into one checkpoint
  /// stream (the onSnapshot side of KeyedStateBackend::snapshot, which
  /// checks the backend's phase first). Layout: the fixed header (magic,
  /// version, flags, key-group labels), the schema table (the backend's key
  /// schema id, then per state its id with the namespace and value schema ids),
  /// the entry body — one block per key group in ascending order, within a
  /// group one block per state in schema-table order, each headed by the state
  /// id and the entry count — and a CRC-32 trailer over everything before it.
  /// States are visited in id order so the stream is reproducible. The schema
  /// table plays the role of Flink's per-state metadata snapshots: restore
  /// cross-checks it against the backend and its registered states instead
  /// of relying on registration order.
  void onSnapshot(CheckpointSink& sink) override {
    // Commit and reclaim first: the stream must reflect every state entry,
    // and dead key rows do not cross the checkpoint barrier.
    commit();
    reclaim();
    std::vector<std::pair<std::string, StatePtr>> states(
        createdStates_.begin(), createdStates_.end());
    std::sort(states.begin(), states.end());
    // The heap state is fully resident, so the stream is materialized into
    // memory before it reaches the sink; the streaming interface exists for
    // backends whose state need not be.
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
    for (const auto& [name, state] : states) {
      writer.writeBytes(name);
      writer.writeBytes(state->namespaceSchemaId());
      writer.writeBytes(state->valueSchemaId());
    }
    for (uint32_t keyGroup = startKeyGroup_;
         keyGroup < startKeyGroup_ + numKeyGroups_;
         ++keyGroup) {
      writer.writeUInt32(keyGroup);
      for (const auto& [name, state] : states) {
        writer.writeBytes(name);
        state->snapshotKeyGroup(static_cast<int32_t>(keyGroup), writer);
      }
    }
    writer.writeUInt32(checkpointCrc32(bytes));
    sink.append(bytes);
  }

  /// Restores the stream written by onSnapshot() into the states this
  /// backend has registered (the onRestore side of
  /// KeyedStateBackend::restore, which checks the backend's phase first).
  /// The header must carry this backend's maxParallelism —
  /// it defines the key-group space and is stable across rescale, so
  /// equality is required — and the schema table must match the registered
  /// states one-for-one, same ids and same schema ids. Key groups of the
  /// stream outside this backend's range are skipped, so a checkpoint
  /// written under a different parallelism restores into this backend —
  /// one covering stream at a time, the disjoint-range pieces of a
  /// scale-down in sequence - and a stream that covers none of this
  /// backend's key groups is skipped as a whole (counted, see
  /// skippedNonOverlappingStreams()). This is the reverse of Flink's order
  /// (restore before state creation) and is what makes handle-owned state
  /// tables possible; the byte layout of the entries is the same. When the
  /// flags announce a CRC-32 trailer it is verified over the whole stream
  /// before any state is touched.
  void onRestore(CheckpointSource& source) override {
    // The contract's first step (a no-op here: the heap state commits in
    // place), kept explicit so both backends read the same.
    commit();
    // The heap state is fully resident, so the stream is drained into
    // memory before it is parsed; the streaming interface exists for
    // backends whose state need not be.
    std::string bytes;
    for (;;) {
      auto chunk = source.next(kRestoreChunkBytes);
      if (chunk.empty()) {
        break;
      }
      bytes.append(chunk.data(), chunk.size());
    }
    restoreStream(bytes);
  }

  /// Releases the registered states and the key table. Idempotent through
  /// close(); never throws, since the operator's destructor reaches it too.
  void onClose() override {
    createdStates_.clear();
    keyTable_.reset();
    keySerializer_.reset();
  }

 private:
  /// Chunk size onRestore() drains the source with.
  static constexpr size_t kRestoreChunkBytes = 4096;

  /// Parses the checkpoint stream drained by restore(CheckpointSource&);
  /// the heap materializes the stream first, so parsing works on one
  /// buffer.
  void restoreStream(const std::string& bytes) {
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
        "Checkpoint maxParallelism {} does not match this backend's {}; maxParallelism defines the key-group space and must not change",
        header.maxParallelism,
        maxParallelism_);
    VELOX_CHECK_GT(
        header.numKeyGroups,
        0,
        "Corrupt checkpoint: non-positive key-group count");
    VELOX_CHECK(
        static_cast<uint64_t>(header.startKeyGroup) + header.numKeyGroups <=
            header.maxParallelism,
        "Corrupt checkpoint: key-group range [{},{}) exceeds maxParallelism {}",
        header.startKeyGroup,
        header.startKeyGroup + header.numKeyGroups,
        header.maxParallelism);
    // A stream that covers none of this backend's key groups is skipped,
    // not rejected: on rescale the embedding layer hands every subtask the
    // records of all old subtasks, and each backend picks its own key
    // groups out of the overlapping ones, so a disjoint stream is the
    // normal case. Decided after the header and CRC checks and before the
    // schema table, so a corrupt header still fails and no state of this
    // backend is touched; counted for tests and operators.
    const uint64_t streamEndKeyGroup =
        static_cast<uint64_t>(header.startKeyGroup) + header.numKeyGroups;
    const uint64_t myStartKeyGroup = static_cast<uint64_t>(startKeyGroup_);
    const uint64_t myEndKeyGroup =
        static_cast<uint64_t>(startKeyGroup_) + numKeyGroups_;
    if (header.startKeyGroup >= myEndKeyGroup ||
        streamEndKeyGroup <= myStartKeyGroup) {
      ++skippedNonOverlappingStreams_;
      LOG(INFO) << "Skipped a keyed checkpoint stream whose key-group range ["
                << header.startKeyGroup << "," << streamEndKeyGroup
                << ") does not overlap this backend's [" << myStartKeyGroup
                << "," << myEndKeyGroup << ")";
      return;
    }
    const auto keySchemaId = reader.readBytes();
    VELOX_CHECK_EQ(
        keySchemaId,
        keySerializer_->schemaId(),
        "Checkpoint key schema does not match this backend's key serializer");
    const auto stateCount = reader.readUInt32();
    std::vector<std::string> stateIds;
    std::vector<StatePtr> statesById;
    stateIds.reserve(stateCount);
    statesById.reserve(stateCount);
    for (uint32_t id = 0; id < stateCount; ++id) {
      // One bounded copy per state (schema table only): the registry lookup
      // needs an owning key, and the group blocks re-match the ids below.
      const std::string stateId(reader.readBytes());
      const auto nsSchemaId = reader.readBytes();
      const auto valueSchemaId = reader.readBytes();
      auto it = createdStates_.find(stateId);
      VELOX_CHECK(
          it != createdStates_.end(),
          "Checkpoint contains state '{}' which is not registered; states must be registered before restore",
          stateId);
      VELOX_CHECK_EQ(
          it->second->namespaceSchemaId(),
          nsSchemaId,
          "Namespace schema of state '{}' changed since the checkpoint",
          stateId);
      VELOX_CHECK_EQ(
          it->second->valueSchemaId(),
          valueSchemaId,
          "Value schema of state '{}' changed since the checkpoint",
          stateId);
      stateIds.push_back(stateId);
      statesById.push_back(it->second);
    }
    // Every key group of the stream is read in order; the ones outside
    // this backend's range are skipped entry by entry (see the range
    // check above for a stream that covers none of them).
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

  /// Returns the cached handle registered under 'name' when it is of the
  /// requested type, nullptr when the name is unknown; a type mismatch
  /// fails: one name is one state.
  // A state re-requested by name must have been created under the same
  // namespace type as the serializer handed now.
  static void checkNamespaceSchema(
      const StateDescriptor& descriptor,
      const std::string& stateSchemaId,
      const std::shared_ptr<NamespaceSerializer>& nsSerializer) {
    VELOX_CHECK_EQ(
        stateSchemaId,
        nsSerializer->schemaId(),
        "State '{}' is already registered under a different namespace type",
        descriptor.name());
  }

  template <typename S>
  std::shared_ptr<S> findState(const std::string& name) {
    auto it = createdStates_.find(name);
    if (it == createdStates_.end()) {
      return nullptr;
    }
    auto state = std::dynamic_pointer_cast<S>(it->second);
    VELOX_CHECK_NOT_NULL(
        state, "State '{}' is already registered with a different type", name);
    return state;
  }

  // Declared before the members seeded from it: the table is the single
  // owner of the key container, the probe machinery and the serializer.
  std::unique_ptr<KeyTable> keyTable_;
  std::shared_ptr<TypeSerializer<K>> keySerializer_;
  const uint32_t maxParallelism_;
  const uint32_t startKeyGroup_;
  const uint32_t numKeyGroups_;
  // Handle registry, by state name; each handle owns its state table.
  std::unordered_map<std::string, StatePtr> createdStates_;
  uint64_t skippedNonOverlappingStreams_{0};
};

} // namespace facebook::velox::stateful
