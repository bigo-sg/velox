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
#include "velox/experimental/stateful/state/heap/HeapAggregatingState.h"
#include "velox/experimental/stateful/state/rocksdb/RocksDBState.h"
#include "velox/experimental/stateful/state/rocksdb/RocksDBStateBackend.h"
#include "velox/experimental/stateful/state/rocksdb/RocksDBStateKeySpace.h"
#include "velox/experimental/stateful/state/rocksdb/RocksDBStateStorage.h"
#include "velox/type/Type.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::stateful {

RocksDBKeyedStateBackend::RocksDBKeyedStateBackend(
    const std::vector<TypePtr>& keyTypes,
    const RocksDBKeyedStateBackendParameters& parameters,
    memory::MemoryPool* pool)
    : keySpace_(std::make_shared<RocksDBStateKeySpace>(
          keyTypes,
          parameters.getMaxParallelism(),
          pool)),
      operatorId_(parameters.getOperatorIdentifier()),
      maxParallelism_(parameters.getMaxParallelism()),
      startKeyGroup_(parameters.getStartKeyGroup()),
      numKeyGroups_(parameters.getNumKeyGroups()),
      db_(parameters.getDB()),
      readOptions_(parameters.getReadOptions()),
      writeOptions_(parameters.getWriteOptions()),
      states_(parameters.getStates()),
      stateKeys_(parameters.getStateKeys()),
      stateNamespaces_(parameters.getStateNamespaces()),
      stateValues_(parameters.getStateValues()),
      stateOperators_(parameters.getStateOperators()),
      stateColumnFamilies_(parameters.getColumnFamilies()) {
  VELOX_CHECK_GT(numKeyGroups_, 0);
  // Flink reserves the high bit of the first key byte for snapshot metadata.
  VELOX_CHECK_LE(maxParallelism_, 32768, "Flink RocksDB key-group limit");
  VELOX_CHECK_LE(
      static_cast<uint64_t>(startKeyGroup_) + numKeyGroups_,
      maxParallelism_,
      "Invalid RocksDB key-group range");
}

void RocksDBKeyedStateBackend::checkValidState(const std::string& stateName) {
  VELOX_CHECK(
      states_.count(stateName),
      "The rocksdb state {} is not registered",
      stateName);
  VELOX_CHECK(
      stateColumnFamilies_.count(stateName) &&
          stateColumnFamilies_.at(stateName),
      "No column family related to rocksdb state {}",
      stateName);
  VELOX_CHECK(
      stateKeys_.count(stateName),
      "No state key related to rocksdb state {}",
      stateName);
  VELOX_CHECK(
      stateNamespaces_.count(stateName),
      "No state namespace related to rocksdb state {}",
      stateName);
  VELOX_CHECK(
      stateValues_.count(stateName),
      "No state value related to rocksdb state {}",
      stateName);
}

RowTypePtr combineToRowType(const TypePtr& keyType, const TypePtr& valueType) {
  std::vector<std::string> names;
  std::vector<TypePtr> types;
  if (keyType->kind() == TypeKind::ROW) {
    auto keyRowType = std::dynamic_pointer_cast<const RowType>(keyType);
    names.reserve(keyRowType->size());
    types.reserve(keyRowType->size());
    for (size_t i = 0; i < keyRowType->size(); ++i) {
      names.push_back(keyRowType->nameOf(i));
      types.push_back(keyRowType->childAt(i));
    }
  } else {
    names.push_back("key");
    types.push_back(keyType);
  }

  if (valueType->kind() == TypeKind::ROW) {
    auto valueRowType = std::dynamic_pointer_cast<const RowType>(valueType);
    names.reserve(valueRowType->size() + names.size());
    types.reserve(valueRowType->size() + types.size());
    for (size_t i = 0; i < valueRowType->size(); ++i) {
      names.push_back(valueRowType->nameOf(i));
      types.push_back(valueRowType->childAt(i));
    }
  } else {
    names.push_back("value");
    types.push_back(valueType);
  }
  return std::make_shared<RowType>(std::move(names), std::move(types));
}

std::shared_ptr<ValueState<int64_t, int64_t, RowVectorPtr>>
RocksDBKeyedStateBackend::getOrCreateValueState(
    StateDescriptor& stateDescriptor) {
  const std::string stateName = stateDescriptor.name();
  checkValidState(stateName);
  const std::string operatorId = stateDescriptor.operatorId();
  if (!operatorId.empty() && stateOperators_[stateName] != operatorId) {
    VELOX_FAIL(
        "The rocksdb state {} is not matched with the operatorId: {}",
        stateName,
        operatorId);
  }
  memory::MemoryPool* pool = stateDescriptor.memoryPool();
  std::shared_ptr<ValueSerializer<int64_t>> keySerializer =
      std::dynamic_pointer_cast<ValueSerializer<int64_t>>(createSerializer(
          std::make_shared<ScalarType<TypeKind::BIGINT>>(), false, pool));
  std::shared_ptr<ValueSerializer<int64_t>> namespaceSerializer =
      std::dynamic_pointer_cast<ValueSerializer<int64_t>>(
          createSerializer(stateNamespaces_[stateName], false, pool));
  const TypePtr& keyType = stateKeys_[stateName];
  const TypePtr& valueType = stateValues_[stateName];
  std::shared_ptr<ComplexVectorSerializer<RowVectorPtr>> valueSerializer =
      std::dynamic_pointer_cast<ComplexVectorSerializer<RowVectorPtr>>(
          createSerializer(combineToRowType(keyType, valueType), false, pool));
  return std::make_shared<RocksDBValueState<int64_t, int64_t, RowVectorPtr>>(
      *db_,
      *readOptions_,
      *writeOptions_,
      *stateColumnFamilies_[stateName],
      keySerializer,
      namespaceSerializer,
      valueSerializer,
      nullptr,
      pool);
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
  registry_.clear();
  keySpace_.reset();
}

RocksDBEntries RocksDBKeyedStateBackend::makeEntries(
    const StateMeta& meta,
    const std::shared_ptr<NamespaceSerializer>& nsSerializer) {
  const auto it = stateColumnFamilies_.find(meta.name);
  VELOX_CHECK(
      it != stateColumnFamilies_.end() && it->second != nullptr,
      "RocksDB state '{}' needs a column family registered with Flink",
      meta.name);
  return RocksDBEntries(
      *db_,
      *it->second,
      *readOptions_,
      *writeOptions_,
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
  return registry_.getOrCreate<AggregatingState>(
      StateMeta::aggregating(
          descriptor,
          *nsSerializer,
          HeapAggregatingState::valueSchemaIdOf(descriptor)),
      [&](const StateMeta& meta) {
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
      StateMeta::value(descriptor, *nsSerializer, valueSerializer),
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
      StateMeta::list(descriptor, *nsSerializer, elementSerializer),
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
  return registry_.getOrCreate<MapStateStorage>(
      StateMeta::map(
          descriptor, *nsSerializer, userKeySerializer, userValueSerializer),
      [&](const StateMeta& meta) {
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
