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

#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/StateRegistry.h"

namespace facebook::velox::stateful {

inline void writeKeyedStateCheckpointBody(
    CheckpointWriter& writer,
    const CheckpointHeader& header,
    std::string_view keySchema,
    const StateRegistry& registry) {
  const auto states = registry.statesByName();
  writeCheckpointHeader(writer, header);
  writer.writeBytes(keySchema);
  writer.writeUInt32(static_cast<uint32_t>(states.size()));
  for (const auto& state : states) {
    writer.writeBytes(state->metadata().name);
    writer.writeBytes(state->metadata().namespaceType.schemaId);
    writer.writeBytes(state->metadata().valueSchemaId);
  }
  for (uint32_t keyGroup = header.startKeyGroup;
       keyGroup < header.startKeyGroup + header.numKeyGroups;
       ++keyGroup) {
    writer.writeUInt32(keyGroup);
    for (const auto& state : states) {
      writer.writeBytes(state->metadata().name);
      state->snapshotKeyGroup(static_cast<int32_t>(keyGroup), writer);
    }
  }
}

/// Restores the entries owned by the target key-group range. A disjoint
/// stream returns false after its header and checksum have been verified.
template <typename OnEntryRestored>
bool restoreKeyedStateCheckpoint(
    std::string_view bytes,
    const CheckpointHeader& target,
    std::string_view keySchema,
    const StateRegistry& registry,
    OnEntryRestored&& onEntryRestored) {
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
      target.maxParallelism,
      "Checkpoint maxParallelism {} does not match this backend's {}; maxParallelism defines the key-group space and must not change",
      header.maxParallelism,
      target.maxParallelism);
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
  const uint64_t myStartKeyGroup = static_cast<uint64_t>(target.startKeyGroup);
  const uint64_t myEndKeyGroup =
      static_cast<uint64_t>(target.startKeyGroup) + target.numKeyGroups;
  if (header.startKeyGroup >= myEndKeyGroup ||
      streamEndKeyGroup <= myStartKeyGroup) {
    return false;
  }
  const auto keySchemaId = reader.readBytes();
  VELOX_CHECK_EQ(
      keySchemaId,
      keySchema,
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
    auto state = registry.find(stateId);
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
      VELOX_CHECK_GE(entryCount, 0, "Corrupt checkpoint: negative entry count");
      for (int32_t i = 0; i < entryCount; ++i) {
        if (mine) {
          statesById[id]->restoreEntry(static_cast<int32_t>(keyGroup), reader);
          onEntryRestored();
        } else {
          readEntryFrames(reader);
        }
      }
    }
  }
  VELOX_CHECK(reader.atEnd(), "Corrupt checkpoint: trailing bytes");
  return true;
}

} // namespace facebook::velox::stateful
