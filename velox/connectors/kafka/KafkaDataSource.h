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

#include <cppkafka/cppkafka.h>
#include <folly/experimental/FunctionScheduler.h>
#include <map>
#include <optional>
#include "velox/common/base/RuntimeMetrics.h"
#include "velox/common/future/VeloxPromise.h"
#include "velox/connectors/Connector.h"
#include "velox/connectors/format/RecordDeserializer.h"
#include "velox/connectors/kafka/KafkaConfig.h"
#include "velox/connectors/kafka/KafkaConsumer.h"
#include "velox/type/Filter.h"
#include "velox/type/Type.h"

namespace facebook::velox::connector::kafka {

using TableHandlePtr = std::shared_ptr<connector::ConnectorTableHandle>;
using ConnectorSplitPtr = std::shared_ptr<ConnectorSplit>;

struct KafkaConnectorSplit;

class KafkaDataSource : public DataSource {
 public:
  KafkaDataSource(
      const RowTypePtr& outputType,
      const TableHandlePtr& tableHandle,
      const ConnectorQueryCtx* connectorQueryCtx,
      const ConnectionConfigPtr& connectionConfig);

  ~KafkaDataSource() override;

  /// Create a kafka connection to the given topics and partitions.
  void addSplit(ConnectorSplitPtr split) override;

  /// Fetch record from the consumed records.
  std::optional<RowVectorPtr> next(uint64_t size, velox::ContinueFuture& future)
      override;

  std::vector<std::string> snapshotState(int64_t checkpointId) override;

  void restoreState(const std::vector<std::string>& checkpointRecords) override;

  std::vector<std::string> commit(int64_t checkpointId) override;

  void abortCheckpoint(int64_t checkpointId) override;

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

  std::unordered_map<std::string, RuntimeCounter> runtimeStats() override;

  /// For test.
  const KafkaConsumerPtr& getConsumer() const {
    return consumer_;
  }

  /// For test.
  const format::RecordDeserializerPtr& getDeserializer() const {
    return deserializer_;
  }

  /// For test.
  cppkafka::TopicPartitionList selectPartitionsForTaskForTest(
      const cppkafka::TopicPartitionList& topicPartitions) const {
    return selectPartitionsForTask(topicPartitions);
  }

 private:
  /// The context of kafka connector for query.
  const ConnectorQueryCtx* queryCtx_;
  /// The connection config for kafka.
  ConnectionConfigPtr config_;
  /// The type of output.
  RowTypePtr outputType_;
  /// The kafka consumer.
  KafkaConsumerPtr consumer_;
  /// The kafka record deserializer.
  format::RecordDeserializerPtr deserializer_;
  folly::FunctionScheduler scheduler_;
  std::optional<ContinuePromise> blockingPromise_;
  uint64_t blockingSequence_{0};
  /// Count how many rows consumed.
  uint64_t completedRows_ = 0;
  /// Count how many bytes consumed.
  uint64_t completedBytes_ = 0;
  /// The output row to be returned.
  VectorPtr outRow_;
  /// The batch size of data are consumed/processed at once .
  /// If batchSize_ = 1, it means to process the consumed messages one by one,
  /// which likes valina flink does. If batchSize_ > 1, it means to process the
  /// consumed messages by a entrie batch.
  uint64_t batchSize_;
  /// The cache queue for storing consumed data.
  std::vector<KafkaMessage> queue_;
  /// The consumed position of the cache queue.
  size_t consumePos_ = 0;

  using TopicPartitionKey = std::pair<std::string, int32_t>;
  using TopicPartitionOffsets = std::map<TopicPartitionKey, int64_t>;
  TopicPartitionOffsets nextOffsets_;
  TopicPartitionOffsets committedOffsets_;
  std::map<int64_t, TopicPartitionOffsets> pendingCheckpointOffsets_;
  std::vector<std::string> restoredCheckpointRecords_;

  /// Whether consumer can be created.
  bool consumerCanbeCreated();

  /// Create kafka consumer from the configuration.
  void createConsumer(cppkafka::Configuration& config);

  /// Create message queue with given size.
  void createCachedQueue(const uint32_t size);

  void updateNextOffsets(const cppkafka::TopicPartitionList& topicPartitions);

  /// Create deserializer to deserialize the consumed recored to the given row
  /// type.
  void createRecordDeserializer(
      const std::string& format,
      const RowTypePtr& outputType);

  cppkafka::TopicPartitionList getSplitTopicPartitions(
      const KafkaConnectorSplit& split);

  cppkafka::TopicPartitionList selectPartitionsForTask(
      const cppkafka::TopicPartitionList& topicPartitions) const;

  int32_t getTaskIndex() const;

  int32_t getTaskParallelism() const;

  void applyTaskScopedClientId();

  void applyRestoredOffsets(cppkafka::TopicPartitionList& topicPartitions);

  void completeBlockingFuture();

  std::optional<RowVectorPtr> blockOnPollTimeout(velox::ContinueFuture& future);

  bool hasOffsetsToCommit(const TopicPartitionOffsets& offsets) const;

  void updateCommittedOffsets(const TopicPartitionOffsets& offsets);

  std::string snapshotToJson(
      int64_t checkpointId,
      const TopicPartitionOffsets& offsets) const;

  TopicPartitionOffsets offsetsFromCheckpointRecords(
      const std::vector<std::string>& checkpointRecords) const;
};

} // namespace facebook::velox::connector::kafka
