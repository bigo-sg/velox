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
#include <string>
#include <vector>

#include "velox/common/base/Exceptions.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/KeyedStateBackend.h"
#include "velox/experimental/stateful/state/StateRegistry.h"
#include "velox/experimental/stateful/state/heap/HeapAggregatingState.h"
#include "velox/experimental/stateful/state/heap/HeapStateKeySpace.h"
#include "velox/experimental/stateful/state/heap/HeapStateStorage.h"
#include "velox/experimental/stateful/state/heap/StateTable.h"

namespace facebook::velox::stateful {

/// Heap-backed keyed state storage, as in Flink AbstractKeyedStateBackend:
/// the one non-template KeyedStateBackend over the heap's key space. The
/// backend owns its heap key space (HeapStateKeySpace, built at construction
/// from the plan-declared key types) and every key it hands out is a
/// StateKeyHandle over a row of that table: every state handle, every
/// KeySelector bound through keySpace() and every restored key probes this one
/// table, so a key restored from a checkpoint and a key probed at runtime are
/// the same row and the same bucket entry. The namespace is a runtime object on
/// every plane: each family's storage is created under a namespace
/// serializer, so no state here depends on a concrete namespace type at
/// compile time.
///
/// The backend keeps one by-name registry of state storages
/// (StateRegistry, relevant to Flink createdKVStates): registration,
/// snapshot and restore all go through it, while the runtime hot path goes
/// through the typed handle. Each storage owns its state table: Flink's
/// backend-owned table registry exists because Flink restores a checkpoint
/// before the states are created and must hold the tables until then,
/// whereas here the operator registers its states first and restore is
/// dispatched to the registered storages, so the extra registry has no
/// role.
///
/// The interface of the base KeyedStateBackend that predates the typed
/// state API (its fixed-type factories and timer services) is overridden
/// as not-implemented until the stateful operators still on it migrate.
class HeapKeyedStateBackend : public KeyedStateBackend {
 public:
  /// 'keyTypes' are the key column types as declared by the plan; the key
  /// table (the key RowContainer, the hash table behind probe, the stable
  /// hash chain, the key ops and serializer) is built here, at
  /// construction, and owned by this backend for its lifetime - keys can
  /// be restored before the first input arrives, and everything that
  /// derives key identity probes this one table. 'maxParallelism' defines
  /// the key-group space, hash % maxParallelism, and stays stable across
  /// rescale; 'startKeyGroup' and 'numKeyGroups' describe this backend's
  /// key-group sub-range (all state tables bucket over exactly this
  /// range).
  HeapKeyedStateBackend(
      std::vector<TypePtr> keyTypes,
      uint32_t maxParallelism,
      uint32_t startKeyGroup,
      uint32_t numKeyGroups,
      memory::MemoryPool* pool)
      : keySpace_(std::make_unique<HeapStateKeySpace>(
            std::move(keyTypes),
            maxParallelism,
            pool)),
        keySerializer_(keySpace_->keySerializer()),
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

  /// The backend-owned heap key space; KeySelectors bind to it and probe
  /// through their own scratch, restore goes through its private door.
  StateKeySpace& keySpace() override {
    return *keySpace_;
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

  /// Streams restore() skipped because their key-group range does not
  /// overlap this backend's (the rescale case, see restore()). An
  /// observation point for tests and operators, not part of the contract.
  uint64_t skippedNonOverlappingStreams() const {
    return skippedNonOverlappingStreams_;
  }

  /// Heap state entries are written in place as the accessors mutate them;
  /// nothing is staged outside storage.
  void commit() override {}

  /// Erases key rows no state entry references any more (see
  /// HeapStateKeySpace::advance). Operators call this at the end of each input
  /// batch; the snapshot runs it first, so dead key rows never sit across
  /// a checkpoint barrier.
  void reclaim() override {
    keySpace_->advance();
  }

  // The pre-generic, fixed-type interface of the base: a compile-time
  // door for the operators not yet migrated to the typed API below, not a
  // feature - every call fails loud here. New code uses the typed
  // getOrCreate*<N, ...> templates.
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

  void notifyCheckpointComplete(int64_t /*checkpointId*/) override {}

  void notifyCheckpointAborted(int64_t /*checkpointId*/) override {}

  // The typed-face templates (getOrCreateValueState<N, V> and siblings)
  // over the storages below; brought into scope because the pre-generic
  // virtuals of the same names above would otherwise hide them.
  using KeyedStateBackend::getOrCreateListState;
  using KeyedStateBackend::getOrCreateMapState;
  using KeyedStateBackend::getOrCreateValueState;

  // --- Typed state API: the engine half ---

  /// Returns the aggregating state of 'descriptor' under the namespace
  /// type carried by 'nsSerializer', registering it by name: a second call
  /// with the same name returns the same storage under the registry's
  /// compatibility check.
  std::shared_ptr<AggregatingState> getOrCreateAggregatingStateStorage(
      const AggregatingStateDescriptor& descriptor,
      std::shared_ptr<NamespaceSerializer> nsSerializer) override {
    return registry_.getOrCreate<AggregatingState>(
        StateMeta::aggregating(
            descriptor,
            *nsSerializer,
            HeapAggregatingState::valueSchemaIdOf(descriptor)),
        [&](const StateMeta&) {
          return std::make_shared<HeapAggregatingState>(
              std::make_shared<StateTable<char*>>(
                  startKeyGroup_, numKeyGroups_, keySpace_->keyLifecycle()),
              descriptor,
              keySerializer_,
              nsSerializer);
        });
  }

  // The value / list / map families, engine half (the typed templates on
  // the base wrap these): one erased storage per name in the registry, its
  // StateTable reporting entry existence to the heap key space's lifecycle like
  // the aggregating state's. A second call with the same name returns the
  // storage after the registry's check (kind, namespace and value types
  // by schema and runtime type).
  std::shared_ptr<ValueStateStorage> getOrCreateValueStateStorage(
      const StateDescriptor& descriptor,
      TypeSerializerPtr valueSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer) override {
    return registry_.getOrCreate<ValueStateStorage>(
        StateMeta::value(descriptor, *nsSerializer, valueSerializer),
        [&](const StateMeta& meta) {
          return std::make_shared<HeapValueStateStorage>(
              meta,
              std::make_shared<StateTable<std::shared_ptr<const void>>>(
                  startKeyGroup_, numKeyGroups_, keySpace_->keyLifecycle()),
              valueSerializer,
              keySerializer_,
              nsSerializer);
        });
  }

  std::shared_ptr<ListStateStorage> getOrCreateListStateStorage(
      const StateDescriptor& descriptor,
      TypeSerializerPtr elementSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer) override {
    return registry_.getOrCreate<ListStateStorage>(
        StateMeta::list(descriptor, *nsSerializer, elementSerializer),
        [&](const StateMeta& meta) {
          return std::make_shared<HeapListStateStorage>(
              meta,
              std::make_shared<StateTable<
                  std::shared_ptr<typename HeapListStateStorage::List>>>(
                  startKeyGroup_, numKeyGroups_, keySpace_->keyLifecycle()),
              elementSerializer,
              keySerializer_,
              nsSerializer);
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
          return std::make_shared<HeapMapStateStorage>(
              meta,
              std::make_shared<StateTable<
                  std::shared_ptr<typename HeapMapStateStorage::Map>>>(
                  startKeyGroup_, numKeyGroups_, keySpace_->keyLifecycle()),
              userKeySerializer,
              userValueSerializer,
              keySerializer_,
              nsSerializer);
        });
  }

  // --- Typed snapshot / restore plane ---

  /// Serializes the entries of all registered storages into one checkpoint
  /// stream. Layout: the fixed header (magic, version, flags, key-group
  /// labels), the schema table (the backend's key schema id, then per state
  /// its id with the namespace and value schema ids), the entry body - one
  /// block per key group in ascending order, within a group one block per
  /// state in schema-table order, each headed by the state id and the entry
  /// count - and a CRC-32 trailer over everything before it. Storages are
  /// visited in name order so the stream is reproducible. The schema table
  /// plays the role of Flink's per-state metadata snapshots: restore
  /// cross-checks it against the registry instead of relying on
  /// registration order. The heap state is fully resident, so the stream
  /// is materialized into memory before it reaches the sink; the streaming
  /// interface exists for backends whose state need not be.
  void onSnapshot(CheckpointSink& sink) override {
    // Commit and reclaim first: the stream must reflect every state entry,
    // and dead key rows do not cross the checkpoint barrier.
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

  /// Reads a checkpoint stream back into the registered storages: the
  /// header must carry this backend's maxParallelism and the schema table
  /// must match the registered storages one-for-one (same ids, same
  /// namespace and value schema ids) before any entry is written. Key
  /// groups of the stream outside this backend's range are skipped, so a
  /// checkpoint written under a different parallelism restores into this
  /// backend - one covering stream at a time, the pieces of a scale-down
  /// in sequence - and a stream that covers none of this backend's key
  /// groups is skipped as a whole (counted, see
  /// skippedNonOverlappingStreams()): the records are opaque to the
  /// embedding layer, which hands every subtask every old subtask's
  /// records on rescale, so a disjoint stream is the normal case. This is
  /// the reverse of Flink's order (restore before state creation) and is
  /// what makes handle-owned state tables possible; the byte layout of the
  /// entries is the same. When the flags announce a CRC-32 trailer it is
  /// verified over the whole stream before any state is touched.
  void onRestore(CheckpointSource& source) override {
    // The contract's first step (a no-op here: the heap state commits in
    // place), kept explicit so every backend reads the same.
    commit();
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

  /// Releases the registry and the heap key space. Idempotent through close();
  /// never throws, since the operator's destructor reaches it too.
  void onClose() override {
    registry_.clear();
    keySpace_.reset();
    keySerializer_.reset();
  }

  /// The registry, for tests reading the registered storages' metas.
  const StateRegistry& registry() const {
    return registry_;
  }

 private:
  /// Chunk size restore() drains the source with.
  static constexpr size_t kRestoreChunkBytes = 4096;

  /// Parses the checkpoint stream drained by onRestore(); the heap
  /// materializes the stream first, so parsing works on one buffer.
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
    std::vector<std::shared_ptr<StateStorage>> statesById;
    stateIds.reserve(stateCount);
    statesById.reserve(stateCount);
    for (uint32_t id = 0; id < stateCount; ++id) {
      // One bounded copy per state (schema table only): the registry lookup
      // needs an owning key, and the group blocks re-match the ids below.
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
    // The stream overlaps this backend's range: this backend picks its own
    // key groups out of it and skips the rest (rescale restore).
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

  // Declared before the members seeded from it: the table is the single
  // owner of the key container, the probe machinery and the serializer.
  std::unique_ptr<HeapStateKeySpace> keySpace_;
  std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer_;
  const uint32_t maxParallelism_;
  const uint32_t startKeyGroup_;
  const uint32_t numKeyGroups_;
  // The registered storages, by name; each storage owns its state table.
  StateRegistry registry_;
  // Streams skipped by restore() for not overlapping this backend's range.
  uint64_t skippedNonOverlappingStreams_{0};
};

} // namespace facebook::velox::stateful
