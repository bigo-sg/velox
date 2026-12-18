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

#include <set>
#include <unordered_map>
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "velox/experimental/stateful/state/KeyedStateBackend.h"
#include "velox/experimental/stateful/state/StateRegistry.h"

namespace facebook::velox::stateful {

class HeapStateKeySpace;
class RocksDBEntries;
class RocksDBKeyedStateBackendParameters;

/// Stores serialized state entries by operator, state name and key group.
/// The task's RocksDB instance and column-family handles are borrowed.
class RocksDBKeyedStateBackend : public KeyedStateBackend {
 public:
  using KeyedStateBackend::getOrCreateListState;
  using KeyedStateBackend::getOrCreateMapState;
  using KeyedStateBackend::getOrCreateValueState;

  RocksDBKeyedStateBackend(
      const std::vector<TypePtr>& keyTypes,
      const RocksDBKeyedStateBackendParameters& parameters,
      memory::MemoryPool* pool);

  void checkValidState(const std::string& stateName);

  std::shared_ptr<MapState<uint32_t, int, RowVectorPtr, int>>
  getOrCreateMapState(StateDescriptor& stateDescriptor) override;

  std::shared_ptr<ListState<uint32_t, int64_t, RowVectorPtr>>
  getOrCreateListState(StateDescriptor& stateDescriptor) override;

  std::shared_ptr<ValueState<int64_t, int64_t, RowVectorPtr>>
  getOrCreateValueState(StateDescriptor& stateDescriptor) override;

  std::shared_ptr<ValueState<uint32_t, TimeWindow, RowVectorPtr>>
  getOrCreateGroupValueState(StateDescriptor& stateDescriptor) override;

  std::shared_ptr<MapState<uint32_t, int, TimeWindow, TimeWindow>>
  getOrCreateGroupMapState(StateDescriptor& stateDescriptor) override;

  std::shared_ptr<MapState<uint32_t, int, uint32_t, RowVectorPtr>>
  getOrCreateRankMapState(StateDescriptor& stateDescriptor) override;

  std::shared_ptr<InternalTimerService<int64_t, int64_t>> createTimerService(
      Triggerable<int64_t, int64_t>* triggerable) override;

  std::shared_ptr<InternalTimerService<int64_t, TimeWindow>>
  createGroupWindowAggTimerService(
      Triggerable<int64_t, TimeWindow>* triggerable) override;

  StateKeySpace& keySpace() override;

  uint32_t maxParallelism() const override;

  uint32_t startKeyGroup() const override;

  uint32_t numKeyGroups() const override;

  const StateRegistry& registry() const {
    return registry_;
  }

  uint64_t skippedNonOverlappingStreams() const {
    return skippedNonOverlappingStreams_;
  }

  void onSnapshot(CheckpointSink& sink) override;

  void onRestore(CheckpointSource& source) override;

  void onClose() override;

  std::shared_ptr<AggregatingState> getOrCreateAggregatingStateStorage(
      const AggregatingStateDescriptor& descriptor,
      std::shared_ptr<NamespaceSerializer> nsSerializer) override;

  std::shared_ptr<ValueStateStorage> getOrCreateValueStateStorage(
      const StateDescriptor& descriptor,
      TypeSerializerPtr valueSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer) override;

  std::shared_ptr<ListStateStorage> getOrCreateListStateStorage(
      const StateDescriptor& descriptor,
      TypeSerializerPtr elementSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer) override;

  std::shared_ptr<MapStateStorage> getOrCreateMapStateStorage(
      const StateDescriptor& descriptor,
      TypeSerializerPtr userKeySerializer,
      TypeSerializerPtr userValueSerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer) override;

  void commit() override;

  void reclaim() override;

  // Deprecated, this maybe removed later
  void notifyCheckpointComplete(int64_t checkpointId) override;

  // Deprecated, this maybe removed later
  void notifyCheckpointAborted(int64_t checkpointId) override;

 private:
  RocksDBEntries makeEntries(
      const StateMeta& meta,
      const std::shared_ptr<NamespaceSerializer>& nsSerializer);

  std::shared_ptr<HeapStateKeySpace> keySpace_;
  StateRegistry registry_;
  uint64_t skippedNonOverlappingStreams_{0};
  const std::string operatorId_;
  const uint32_t maxParallelism_;
  const uint32_t startKeyGroup_;
  const uint32_t numKeyGroups_;
  rocksdb::DB* db_;
  const rocksdb::ReadOptions* readOptions_;
  const rocksdb::WriteOptions* writeOptions_;
  std::set<std::string> states_;
  std::unordered_map<std::string, TypePtr> stateKeys_;
  std::unordered_map<std::string, TypePtr> stateNamespaces_;
  std::unordered_map<std::string, TypePtr> stateValues_;
  std::unordered_map<std::string, std::string> stateOperators_;
  std::unordered_map<std::string, rocksdb::ColumnFamilyHandle*>
      stateColumnFamilies_;
};

} // namespace facebook::velox::stateful
