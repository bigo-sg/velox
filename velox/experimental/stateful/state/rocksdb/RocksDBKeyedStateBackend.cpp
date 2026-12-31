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
#include "velox/experimental/stateful/state/rocksdb/RocksDBKeyedStateBackend.h"

#include <cstdint>
#include <memory>

#include "velox/common/memory/MemoryPool.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/rocksdb/RocksDBAggregatingState.h"
#include "velox/experimental/stateful/state/rocksdb/RocksDBStateBackend.h"
#include "velox/experimental/stateful/state/rocksdb/RocksDBStateKeySpace.h"
#include "velox/experimental/stateful/state/rocksdb/RocksDBStateStorage.h"

namespace facebook::velox::stateful {

namespace {

StateMeta withNamespaceKeySchema(
    StateMeta meta,
    const NamespaceSerializer& serializer) {
  VELOX_CHECK(
      serializer.hasCanonicalKeyEncoding(),
      "RocksDB state '{}' requires a canonical namespace key encoding",
      meta.name);
  meta.namespaceKeySchemaId = serializer.keyEqualitySchemaId();
  VELOX_CHECK(
      !meta.namespaceKeySchemaId.empty(),
      "RocksDB state '{}' has an empty namespace key schema",
      meta.name);
  return meta;
}

} // namespace

RocksDBKeyedStateBackend::RocksDBKeyedStateBackend(
    const std::vector<TypePtr>& keyTypes,
    const RocksDBKeyedStateBackendParameters& parameters,
    memory::MemoryPool* pool,
    std::string_view operatorId,
    std::shared_ptr<RocksDBOperatorIdRegistry> operatorIds)
    : keySpace_(
          std::make_shared<RocksDBStateKeySpace>(
              keyTypes,
              parameters.getMaxParallelism(),
              pool)),
      flinkOperatorId_(parameters.getOperatorIdentifier()),
      operatorId_(operatorId),
      operatorIds_(std::move(operatorIds)),
      maxParallelism_(parameters.getMaxParallelism()),
      startKeyGroup_(parameters.getStartKeyGroup()),
      numKeyGroups_(parameters.getNumKeyGroups()),
      db_(parameters.getDB()),
      readOptions_(parameters.getReadOptions()),
      writeOptions_(parameters.getWriteOptions()),
      columnFamilies_(parameters.getColumnFamilies()) {
  VELOX_CHECK_GT(numKeyGroups_, 0);
  // Flink reserves the high bit of the first key byte for snapshot metadata.
  VELOX_CHECK_LE(maxParallelism_, 32768, "Flink RocksDB key-group limit");
  VELOX_CHECK_LE(
      static_cast<uint64_t>(startKeyGroup_) + numKeyGroups_,
      maxParallelism_,
      "Invalid RocksDB key-group range");
}

std::shared_ptr<ValueState<int64_t, int64_t, RowVectorPtr>>
RocksDBKeyedStateBackend::getOrCreateValueState(
    StateDescriptor& /*stateDescriptor*/) {
  VELOX_UNSUPPORTED("Use the typed ValueState API with RocksDB");
}

std::shared_ptr<ListState<uint32_t, int64_t, RowVectorPtr>>
RocksDBKeyedStateBackend::getOrCreateListState(
    StateDescriptor& stateDescriptor) {
  // TODO: implement this with the engine
  VELOX_NYI("RocksDBKeyedStateBackend does not support this legacy state yet");
}

std::shared_ptr<MapState<uint32_t, int, RowVectorPtr, int>>
RocksDBKeyedStateBackend::getOrCreateMapState(
    StateDescriptor& stateDescriptor) {
  // TODO: implement this with the engine
  VELOX_NYI("RocksDBKeyedStateBackend does not support this legacy state yet");
}

std::shared_ptr<ValueState<uint32_t, TimeWindow, RowVectorPtr>>
RocksDBKeyedStateBackend::getOrCreateGroupValueState(
    StateDescriptor& stateDescriptor) {
  // TODO: implement this with the engine
  VELOX_NYI("RocksDBKeyedStateBackend does not support this legacy state yet");
}

std::shared_ptr<MapState<uint32_t, int, TimeWindow, TimeWindow>>
RocksDBKeyedStateBackend::getOrCreateGroupMapState(
    StateDescriptor& stateDescriptor) {
  // TODO: implement this with the engine
  VELOX_NYI("RocksDBKeyedStateBackend does not support this legacy state yet");
}

std::shared_ptr<MapState<uint32_t, int, uint32_t, RowVectorPtr>>
RocksDBKeyedStateBackend::getOrCreateRankMapState(
    StateDescriptor& stateDescriptor) {
  // TODO: implement this with the engine
  VELOX_NYI("RocksDBKeyedStateBackend does not support this legacy state yet");
}

std::shared_ptr<InternalTimerService<int64_t, int64_t>>
RocksDBKeyedStateBackend::createTimerService(
    Triggerable<int64_t, int64_t>* triggerable) {
  return std::make_shared<InternalTimerService<int64_t, int64_t>>(triggerable);
}

std::shared_ptr<InternalTimerService<int64_t, TimeWindow>>
RocksDBKeyedStateBackend::createGroupWindowAggTimerService(
    Triggerable<int64_t, TimeWindow>* triggerable) {
  // TODO: implement this with the engine
  VELOX_NYI("RocksDBKeyedStateBackend does not support this legacy state yet");
}

StateKeySpace& RocksDBKeyedStateBackend::keySpace() {
  return *keySpace_;
}

uint32_t RocksDBKeyedStateBackend::maxParallelism() const {
  return maxParallelism_;
}

uint32_t RocksDBKeyedStateBackend::startKeyGroup() const {
  return startKeyGroup_;
}

uint32_t RocksDBKeyedStateBackend::numKeyGroups() const {
  return numKeyGroups_;
}

void RocksDBKeyedStateBackend::onSnapshot(CheckpointSink& /*sink*/) {
  // Flink owns the checkpoint of this shared RocksDB instance. Commit staged
  // native writes before Flink snapshots the database, without emitting a
  // second Velox checkpoint stream.
  commit();
  reclaim();
}

void RocksDBKeyedStateBackend::onRestore(CheckpointSource& /*source*/) {
  VELOX_UNSUPPORTED(
      "Flink must restore the shared RocksDB instance before native initialization");
}

void RocksDBKeyedStateBackend::onClose() {
  auto operatorIds = std::move(operatorIds_);
  if (operatorIds) {
    {
      const std::lock_guard<std::mutex> lock(operatorIds->mutex);
      operatorIds->ids.erase(operatorId_);
    }
  }
  registry_.clear();
  keySpace_.reset();
}

RocksDBEntries RocksDBKeyedStateBackend::makeEntries(
    const StateMeta& meta,
    const std::shared_ptr<NamespaceSerializer>& nsSerializer) {
  // Velox operators can share Flink's column family. Their entry keys carry
  // the Velox operator ID so the state name is local to each operator.
  const auto it = columnFamilies_.find(meta.name);
  VELOX_CHECK(
      it != columnFamilies_.end() && it->second != nullptr,
      "RocksDB state '{}' needs a column family registered with Flink",
      meta.name);
  return RocksDBEntries(
      *db_,
      *it->second,
      *readOptions_,
      *writeOptions_,
      flinkOperatorId_,
      operatorId_,
      meta,
      keySpace_,
      nsSerializer,
      startKeyGroup_,
      numKeyGroups_);
}

std::shared_ptr<AggregatingState>
RocksDBKeyedStateBackend::getOrCreateAggregatingStateStorage(
    const AggregatingStateDescriptor& descriptor,
    std::shared_ptr<NamespaceSerializer> nsSerializer) {
  auto meta = withNamespaceKeySchema(
      StateMeta::aggregating(
          descriptor, *nsSerializer, "presto-lossless:presto-agg"),
      *nsSerializer);
  return registry_.getOrCreate<AggregatingState>(
      std::move(meta), [&](const StateMeta& meta) {
        return std::make_shared<RocksDBAggregatingState>(
            meta, makeEntries(meta, nsSerializer), descriptor, nsSerializer);
      });
}

std::shared_ptr<ValueStateStorage>
RocksDBKeyedStateBackend::getOrCreateValueStateStorage(
    const StateDescriptor& descriptor,
    TypeSerializerPtr valueSerializer,
    std::shared_ptr<NamespaceSerializer> nsSerializer) {
  return registry_.getOrCreate<ValueStateStorage>(
      withNamespaceKeySchema(
          StateMeta::value(descriptor, *nsSerializer, valueSerializer),
          *nsSerializer),
      [&](const StateMeta& meta) {
        return std::make_shared<RocksDBValueStateStorage>(
            meta,
            makeEntries(meta, nsSerializer),
            valueSerializer,
            nsSerializer);
      });
}

std::shared_ptr<ListStateStorage>
RocksDBKeyedStateBackend::getOrCreateListStateStorage(
    const StateDescriptor& descriptor,
    TypeSerializerPtr elementSerializer,
    std::shared_ptr<NamespaceSerializer> nsSerializer) {
  return registry_.getOrCreate<ListStateStorage>(
      withNamespaceKeySchema(
          StateMeta::list(descriptor, *nsSerializer, elementSerializer),
          *nsSerializer),
      [&](const StateMeta& meta) {
        return std::make_shared<RocksDBListStateStorage>(
            meta,
            makeEntries(meta, nsSerializer),
            elementSerializer,
            nsSerializer);
      });
}

std::shared_ptr<MapStateStorage>
RocksDBKeyedStateBackend::getOrCreateMapStateStorage(
    const StateDescriptor& descriptor,
    TypeSerializerPtr userKeySerializer,
    TypeSerializerPtr userValueSerializer,
    std::shared_ptr<NamespaceSerializer> nsSerializer) {
  auto meta = withNamespaceKeySchema(
      StateMeta::map(
          descriptor, *nsSerializer, userKeySerializer, userValueSerializer),
      *nsSerializer);
  meta.mapKeyEqualitySchemaId = userKeySerializer->keyEqualitySchemaId();
  meta.canonicalMapKeyEncoding = userKeySerializer->hasCanonicalKeyEncoding();
  VELOX_CHECK(
      !meta.mapKeyEqualitySchemaId.empty(),
      "MapState '{}' has an empty key equality schema",
      meta.name);
  return registry_.getOrCreate<MapStateStorage>(
      std::move(meta), [&](const StateMeta& meta) {
        return std::make_shared<RocksDBMapStateStorage>(
            meta,
            makeEntries(meta, nsSerializer),
            userKeySerializer,
            userValueSerializer,
            nsSerializer);
      });
}

void RocksDBKeyedStateBackend::commit() {
  for (const auto& state : registry_.statesByName()) {
    if (auto* aggregating =
            dynamic_cast<RocksDBAggregatingState*>(state.get())) {
      aggregating->commit();
    }
  }
}

void RocksDBKeyedStateBackend::reclaim() {
  keySpace_->reclaim();
}

void RocksDBKeyedStateBackend::notifyCheckpointComplete(int64_t checkpointId) {}

void RocksDBKeyedStateBackend::notifyCheckpointAborted(int64_t checkpointId) {}

} // namespace facebook::velox::stateful
