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

#include "velox/experimental/stateful/state/KeyedStateBackend.h"

namespace facebook::velox::stateful {

/**
 * This class is relevant to Flink
 * org.apache.flink.streaming.api.operators.StreamOperatorStateHandler.
 */
class StreamOperatorStateHandler {
 public:
  StreamOperatorStateHandler(
      int operatorId,
      KeyedStateBackendPtr keyedStateBackend)
      : operatorId_(operatorId),
        keyedStateBackend_(std::move(keyedStateBackend)) {}

  // The keyed backend is not checkpointed through this legacy handler: a
  // keyed backend's checkpoint is its stream (KeyedStateBackend::snapshot
  // (CheckpointSink&)), which the owning operator's StatefulOperator::
  // snapshotState collects, and this pre-generic leg has no carrier for
  // it - the heap backend's pre-generic snapshot was a no-op for the same
  // reason. The handler is not constructed in production since operators
  // own their keyed backends.
  void snapshotState(int64_t /*checkpointId*/) {}

  void notifyCheckpointComplete(int64_t checkpointId) {
    if (keyedStateBackend_) {
      keyedStateBackend_->notifyCheckpointComplete(checkpointId);
    }
  }

  void notifyCheckpointAborted(int64_t checkpointId) {
    if (keyedStateBackend_) {
      keyedStateBackend_->notifyCheckpointAborted(checkpointId);
    }
  }

  // The type of state has to be specified as C++ does not support templates
  // well.
  std::shared_ptr<MapState<uint32_t, int, RowVectorPtr, int>> getMapState(
      StateDescriptor& stateDescriptor) {
    return keyedStateBackend_->getOrCreateMapState(stateDescriptor);
  }

  std::shared_ptr<ListState<uint32_t, int64_t, RowVectorPtr>> getListState(
      StateDescriptor& stateDescriptor) {
    return keyedStateBackend_->getOrCreateListState(stateDescriptor);
  }

  std::shared_ptr<ValueState<int64_t, int64_t, RowVectorPtr>> getValueState(
      StateDescriptor& stateDescriptor) {
    return keyedStateBackend_->getOrCreateValueState(stateDescriptor);
  }

  std::shared_ptr<ValueState<uint32_t, TimeWindow, RowVectorPtr>>
  getGroupValueState(StateDescriptor& stateDescriptor) {
    return keyedStateBackend_->getOrCreateGroupValueState(stateDescriptor);
  }

  std::shared_ptr<MapState<uint32_t, int, TimeWindow, TimeWindow>>
  getGroupMapState(StateDescriptor& stateDescriptor) {
    return keyedStateBackend_->getOrCreateGroupMapState(stateDescriptor);
  }

  std::shared_ptr<MapState<uint32_t, int, uint32_t, RowVectorPtr>>
  getRankMapState(StateDescriptor& stateDescriptor) {
    return keyedStateBackend_->getOrCreateRankMapState(stateDescriptor);
  }

  std::shared_ptr<InternalTimerService<int64_t, int64_t>> createTimerService(
      Triggerable<int64_t, int64_t>* triggerable) {
    return keyedStateBackend_->createTimerService(triggerable);
  }

  // TODO: should make it using template
  std::shared_ptr<InternalTimerService<int64_t, TimeWindow>>
  createGroupWindowAggTimerService(
      Triggerable<int64_t, TimeWindow>* triggerable) {
    return keyedStateBackend_->createGroupWindowAggTimerService(triggerable);
  }

 private:
  int operatorId_;
  KeyedStateBackendPtr keyedStateBackend_;
};

using StreamOperatorStateHandlerPtr =
    std::shared_ptr<StreamOperatorStateHandler>;

} // namespace facebook::velox::stateful
