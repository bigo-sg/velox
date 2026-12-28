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

#include <folly/experimental/FunctionScheduler.h>
#include <atomic>
#include <deque>
#include <map>
#include <unordered_map>
#include "velox/common/base/RuntimeMetrics.h"
#include "velox/common/future/VeloxPromise.h"
#include "velox/connectors/Connector.h"
#include "velox/connectors/format/RecordDeserializer.h"
#include "velox/connectors/pulsar/PulsarConfig.h"
#include "velox/connectors/pulsar/PulsarConnectorSplit.h"
#include "velox/connectors/pulsar/PulsarConsumer.h"
#include "velox/type/Filter.h"
#include "velox/type/Type.h"

namespace facebook::velox::connector::pulsar {

using TableHandlePtr = std::shared_ptr<connector::ConnectorTableHandle>;
using ConnectorSplitPtr = std::shared_ptr<ConnectorSplit>;

class PulsarDataSource : public DataSource {
 public:
  PulsarDataSource(
      const RowTypePtr& outputType,
      const TableHandlePtr& tableHandle,
      const ConnectorQueryCtx* connectorQueryCtx,
      const ConnectionConfigPtr& connectionConfig);

  ~PulsarDataSource() override;

  void addSplit(ConnectorSplitPtr split) override;

  std::optional<RowVectorPtr> next(uint64_t size, velox::ContinueFuture& future)
      override;

  void cancel() override;

  void addDynamicFilter(
      column_index_t outputChannel,
      const std::shared_ptr<common::Filter>& filter) override {}

  uint64_t getCompletedBytes() override {
    return completedBytes_;
  }

  uint64_t getCompletedRows() override {
    return completedRows_;
  }

  uint64_t getDeserializeFailed() const override;

  std::vector<std::string> snapshotState(int64_t checkpointId) override;

  void restoreState(const std::vector<std::string>& checkpointRecords) override;

  std::vector<std::string> commit(int64_t checkpointId) override;

  void abortCheckpoint(int64_t checkpointId) override;

  std::unordered_map<std::string, RuntimeCounter> runtimeStats() override;

  const PulsarConsumerPtr& getConsumer() const {
    return consumer_;
  }

  const format::RecordDeserializerPtr& getDeserializer() const {
    return deserializer_;
  }

 private:
  const ConnectorQueryCtx* queryCtx_;
  ConnectionConfigPtr config_;
  RowTypePtr outputType_;
  std::string connectorId_;
  PulsarConsumerPtr consumer_;
  format::RecordDeserializerPtr deserializer_;
  folly::FunctionScheduler scheduler_;
  std::optional<ContinuePromise> blockingPromise_;
  uint64_t blockingSequence_{0};
  std::atomic_bool cancelled_{false};
  uint64_t completedRows_ = 0;
  uint64_t completedBytes_ = 0;
  VectorPtr outRow_;
  std::vector<PulsarMessage> queue_;
  size_t consumePos_ = 0;
  size_t acknowledgePos_ = 0;
  uint64_t acknowledgedMessages_ = 0;

  struct PendingCheckpoint {
    std::string record;
    uint64_t acknowledgeThrough;
  };
  std::map<int64_t, PendingCheckpoint> pendingCheckpoints_;
  struct CheckpointMessage {
    std::string partitionedTopic;
    ::pulsar::MessageId messageId;
  };
  std::deque<CheckpointMessage> checkpointMessages_;
  uint64_t checkpointAcknowledgedThrough_ = 0;
  std::vector<std::string> restoredCheckpointRecords_;
  std::unordered_map<std::string, TopicPartitionOffset> topicPartitionOffsets_;

  bool consumerCanbeCreated() const;
  void createConsumerForPartitions();
  void resetSplitState();
  void completeBlockingFuture();
  std::optional<RowVectorPtr> blockOnReceiveTimeout(
      velox::ContinueFuture& future);
  void createCachedQueue(uint32_t size);
  void createRecordDeserializer(
      const std::string& format,
      const RowTypePtr& outputType);
  std::unordered_map<std::string, TopicPartitionOffset> getSplitPartitions(
      const PulsarConnectorSplit& split) const;
  std::unordered_map<std::string, TopicPartitionOffset>
  offsetsFromCheckpointRecords(
      const std::vector<std::string>& checkpointRecords) const;
  std::string snapshotToJson(
      int64_t checkpointId,
      const PulsarConnectorSplit& split) const;
  std::vector<int32_t> selectPartitionsForTask(
      const std::vector<int32_t>& partitionIndexes) const;
  int32_t getTaskIndex() const;
  int32_t getTaskParallelism() const;
};

} // namespace facebook::velox::connector::pulsar
