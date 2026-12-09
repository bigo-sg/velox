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

#include "velox/connectors/kafka/KafkaDataSource.h"
#include <folly/json.h>
#include <limits>
#include "velox/common/base/RuntimeMetrics.h"
#include "velox/connectors/format/CSVRecordDeserializer.h"
#include "velox/connectors/format/RawRecordDeserializer.h"
#include "velox/connectors/format/StreamJSONRecordDeserializer.h"
#include "velox/connectors/kafka/KafkaConnectorSplit.h"
#include "velox/connectors/kafka/KafkaTableHandle.h"
#include "velox/vector/BaseVector.h"

namespace facebook::velox::connector::kafka {

namespace {
constexpr const char* kTaskIndex = "task_index";
constexpr const char* kTaskParallelism = "parallelism";
constexpr uint32_t kPollTimeoutBackoffMillis = 1;

uint32_t javaStringHashCode(const std::string& value) {
  uint32_t hash = 0;
  for (const unsigned char c : value) {
    hash = 31 * hash + c;
  }
  return hash;
}

int32_t getSplitOwner(
    const cppkafka::TopicPartition& topicPartition,
    int32_t taskParallelism) {
  const uint32_t startIndex =
      ((javaStringHashCode(topicPartition.get_topic()) * 31) & 0x7fffffff) %
      taskParallelism;
  return (startIndex + topicPartition.get_partition()) % taskParallelism;
}
} // namespace

KafkaDataSource::KafkaDataSource(
    const RowTypePtr& outputType,
    const TableHandlePtr& tableHandle,
    const ConnectorQueryCtx* connectorQueryCtx,
    const ConnectionConfigPtr& config)
    : queryCtx_(connectorQueryCtx),
      config_(config),
      outputType_(outputType),
      batchSize_(config_->getDataBatchSize()) {
  scheduler_.start();
  VELOX_CHECK(batchSize_ > 0, "Batch size config value must greater than 0.");
  const std::shared_ptr<KafkaTableHandle> kafkaTableHandle =
      std::dynamic_pointer_cast<KafkaTableHandle>(tableHandle);
  if (kafkaTableHandle) {
    const std::unordered_map<std::string, std::string>& tableParams =
        kafkaTableHandle->tableParameters();
    config_ = config_->updateAndGetAllConfigs<ConnectionConfig>(tableParams);
  } else {
    VELOX_FAIL(
        "The table handle {} is not supported for kafka data source.",
        tableHandle->connectorId());
  }
  applyTaskScopedClientId();
  if (consumerCanbeCreated()) {
    cppkafka::Configuration cppKafkaConfig =
        config_->getCppKafkaConfiguration();
    createConsumer(cppKafkaConfig);
  }
  createCachedQueue(batchSize_);
  createRecordDeserializer(config_->getFormat(), outputType_);
}

KafkaDataSource::~KafkaDataSource() {
  scheduler_.shutdown();
  completeBlockingFuture();
}

bool KafkaDataSource::consumerCanbeCreated() {
  return config_->exists(ConnectionConfig::kBootstrapServers) &&
      config_->exists(ConnectionConfig::kClientId) &&
      config_->exists(ConnectionConfig::kTopic) &&
      config_->exists(ConnectionConfig::kGroupId) &&
      config_->exists(ConnectionConfig::kFormat) && !consumer_.get();
}

void KafkaDataSource::createConsumer(cppkafka::Configuration& config) {
  VELOX_CHECK_NULL(
      consumer_.get(),
      "Failed to create kafka consumer as the consumer is not null");
  CppKafkaConsumerPtr cppKafkaConsumer =
      std::make_shared<cppkafka::Consumer>(config);
  cppKafkaConsumer->set_destroy_flags(RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
  consumer_ = std::make_shared<KafkaConsumer>(
      cppKafkaConsumer, config_->getPollTimeoutMills(), batchSize_);
}

void KafkaDataSource::updateNextOffsets(
    const cppkafka::TopicPartitionList& topicPartitions) {
  for (const auto& topicPartition : topicPartitions) {
    if (topicPartition.get_offset() >= 0) {
      nextOffsets_[{
          topicPartition.get_topic(), topicPartition.get_partition()}] =
          topicPartition.get_offset();
    }
  }
}

void KafkaDataSource::createCachedQueue(const uint32_t size) {
  VELOX_CHECK_GT(
      size, 0, "Kafka consume message queue size must greater than 0");
  queue_.reserve(size);
}

void KafkaDataSource::createRecordDeserializer(
    const std::string& format,
    const RowTypePtr& outputType) {
  if (format == "json") {
    deserializer_ = std::make_shared<format::StreamJSONRecordDeserializer>(
        outputType, queryCtx_->memoryPool(), config_->getIgnoreParseErrors());
  } else if (format == "csv") {
    deserializer_ = std::make_shared<format::CSVRecordDeserializer>(
        outputType, queryCtx_->memoryPool());
  } else if (format == "raw") {
    deserializer_ = std::make_shared<format::RawRecordDeserializer>(
        outputType, queryCtx_->memoryPool());
  } else {
    VELOX_FAIL_UNSUPPORTED_INPUT_UNCATCHABLE(
        "The data format {} is not supported for kafka.", format);
  }
  outRow_ = RowVector::createEmpty(outputType_, queryCtx_->memoryPool());
  outRow_->resize(1);
}

void KafkaDataSource::addSplit(ConnectorSplitPtr split) {
  const auto kafkaConnectorSplit =
      std::dynamic_pointer_cast<KafkaConnectorSplit>(split);
  VELOX_CHECK_NOT_NULL(
      kafkaConnectorSplit.get(),
      "Failed to add split, because the kafka connector split is null.");
  VELOX_CHECK_NOT_NULL(
      consumer_.get(),
      "Failed to add split, because the kafka consumer is null.");
  VELOX_CHECK_EQ(
      kafkaConnectorSplit->bootstrapServers_,
      config_->getBootstrapServers(),
      "Failed to add split, because split bootstrap servers are different from kafka config.");
  VELOX_CHECK_EQ(
      kafkaConnectorSplit->groupId_,
      config_->getGroupId(),
      "Failed to add split, because split group id is different from kafka config.");
  VELOX_CHECK_EQ(
      kafkaConnectorSplit->format_,
      config_->getFormat(),
      "Failed to add split, because split format is different from kafka config.");
  cppkafka::TopicPartitionList topicPartitions =
      getSplitTopicPartitions(*kafkaConnectorSplit);
  consumer_->setTopicPartitionsOffset(
      topicPartitions, config_->getStartupMode());
  applyRestoredOffsets(topicPartitions);
  updateNextOffsets(topicPartitions);
  for (const auto& topicPartition : topicPartitions) {
    const auto startOffset = topicPartition.get_offset() >= 0
        ? fmt::format("{}", topicPartition.get_offset())
        : config_->getStartupMode();
    LOG(INFO) << fmt::format(
        "Creating Kafka consumer for topic {} partition {} from start offset {}",
        topicPartition.get_topic(),
        topicPartition.get_partition(),
        startOffset);
  }
  consumer_->assign(topicPartitions);
}

cppkafka::TopicPartitionList KafkaDataSource::getSplitTopicPartitions(
    const KafkaConnectorSplit& split) {
  cppkafka::TopicPartitionList topicPartitions =
      split.getCppKafkaTopicPartitions();
  if (topicPartitions.empty()) {
    return selectPartitionsForTask(consumer_->getTopicPartitions(
        config_->getTopic(), config_->getStartupMode()));
  }
  for (const auto& topicPartition : topicPartitions) {
    VELOX_CHECK_EQ(
        topicPartition.get_topic(),
        config_->getTopic(),
        "Failed to add split, because split topic is different from kafka config.");
  }
  return topicPartitions;
}

cppkafka::TopicPartitionList KafkaDataSource::selectPartitionsForTask(
    const cppkafka::TopicPartitionList& topicPartitions) const {
  const int32_t taskIndex = getTaskIndex();
  const int32_t taskParallelism = getTaskParallelism();
  VELOX_CHECK_GE(taskIndex, 0, "Kafka task index must not be negative.");
  VELOX_CHECK_GT(
      taskParallelism, 0, "Kafka task parallelism must be positive.");
  VELOX_CHECK_LT(
      taskIndex,
      taskParallelism,
      "Kafka task index must be less than task parallelism.");

  cppkafka::TopicPartitionList selected;
  for (const auto& topicPartition : topicPartitions) {
    if (getSplitOwner(topicPartition, taskParallelism) == taskIndex) {
      selected.emplace_back(topicPartition);
    }
  }
  return selected;
}

int32_t KafkaDataSource::getTaskIndex() const {
  const int32_t taskIndex = std::stoi(
      queryCtx_->sessionProperties()->get<std::string>(kTaskIndex, "-1"));
  VELOX_CHECK_GE(taskIndex, 0, "Kafka task index must not be negative.");
  return taskIndex;
}

int32_t KafkaDataSource::getTaskParallelism() const {
  const int32_t taskParallelism = std::stoi(
      queryCtx_->sessionProperties()->get<std::string>(kTaskParallelism, "-1"));
  VELOX_CHECK_GT(
      taskParallelism, 0, "Kafka task parallelism must be positive.");
  return taskParallelism;
}

void KafkaDataSource::applyTaskScopedClientId() {
  if (!config_->exists(ConnectionConfig::kClientId)) {
    return;
  }
  const int32_t taskIndex = getTaskIndex();
  getTaskParallelism();
  config_ = config_->updateAndGetAllConfigs<ConnectionConfig>(
      {{ConnectionConfig::kClientId,
        fmt::format("{}-{}", config_->getClientId(), taskIndex)}});
}

void KafkaDataSource::completeBlockingFuture() {
  if (blockingPromise_.has_value()) {
    blockingPromise_->setValue();
    blockingPromise_.reset();
  }
}

std::optional<RowVectorPtr> KafkaDataSource::blockOnPollTimeout(
    velox::ContinueFuture& future) {
  auto [promise, blockedFuture] =
      makeVeloxContinuePromiseContract("KafkaDataSource::next");
  blockingPromise_ = std::move(promise);
  scheduler_.addFunctionOnce(
      [this]() { completeBlockingFuture(); },
      fmt::format("KafkaDataSource::next.{}", ++blockingSequence_),
      std::chrono::milliseconds(kPollTimeoutBackoffMillis));
  future = std::move(blockedFuture);
  return std::nullopt;
}

std::optional<RowVectorPtr> KafkaDataSource::next(
    uint64_t,
    velox::ContinueFuture& future) {
  std::optional<RowVectorPtr> res;
  size_t consumedMsgBytes = 0;
  if (queue_.empty()) {
    // consume the data batch from kafka, and stored the consumed data in the
    // queue.
    VELOX_CHECK_NOT_NULL(
        consumer_.get(),
        "Failed to consume kafka messages as the consumer is null.");
    consumer_->consumeBatch(queue_, consumedMsgBytes);
    consumePos_ = 0;
    // If nothing consumed, return directly.
    if (consumedMsgBytes == 0) {
      return blockOnPollTimeout(future);
    }
  }
  outRow_->prepareForReuse();
  // If batchSize > 1 and set `processDataSize = queue.size`, means to process
  // the entrie batch that consumed and stored in the `queue` at once; If
  // batchSize = 1 and set `processDataSize = 1`, means to process the consumed
  // batch data one by one.
  size_t processDataSize = batchSize_ > 1 ? queue_.size() : batchSize_;
  outRow_->resize(processDataSize);
  std::vector<vector_size_t> invalidRows;
  // Deserialize the consumed data. The `processDataSize` determines how many
  // data would be deserialized at once.
  for (size_t pos = 0; pos < processDataSize; ++pos) {
    const auto& message = queue_[pos + consumePos_];
    deserializer_->deserialize(message.payload, pos, outRow_, invalidRows);
    completedBytes_ += message.payload.size();
    // Always advance offsets, including rows skipped by
    // json.ignore-parse-errors, so poison messages are not re-read.
    nextOffsets_[{message.topic, message.partition}] = message.offset + 1;
  }
  completedRows_ += processDataSize - invalidRows.size();
  consumePos_ += processDataSize;
  if (consumePos_ >= queue_.size()) {
    queue_.clear();
    consumePos_ = 0;
  }
  if (invalidRows.empty()) {
    res.emplace(std::dynamic_pointer_cast<RowVector>(outRow_));
  } else {
    // Offsets already advanced for skipped rows. Return a (possibly empty)
    // compacted batch instead of blocking, so all-invalid batches are not
    // mistaken for "no data / wait for poll".
    auto compact = RowVector::createEmpty(outputType_, queryCtx_->memoryPool());
    const auto validCount = processDataSize - invalidRows.size();
    compact->resize(validCount);
    if (validCount > 0) {
      std::vector<vector_size_t> sourceRows(validCount);
      vector_size_t invalidIndex = 0;
      vector_size_t validIndex = 0;
      for (vector_size_t pos = 0; pos < processDataSize; ++pos) {
        if (invalidIndex < invalidRows.size() &&
            invalidRows[invalidIndex] == pos) {
          ++invalidIndex;
        } else {
          sourceRows[validIndex++] = pos;
        }
      }
      SelectivityVector rows(validCount);
      compact->copy(outRow_.get(), rows, sourceRows.data());
    }
    res.emplace(std::move(compact));
  }
  return res;
}

std::vector<std::string> KafkaDataSource::snapshotState(int64_t checkpointId) {
  if (nextOffsets_.empty()) {
    return {};
  }
  pendingCheckpointOffsets_[checkpointId] = nextOffsets_;
  return {snapshotToJson(checkpointId, nextOffsets_)};
}

void KafkaDataSource::restoreState(
    const std::vector<std::string>& checkpointRecords) {
  restoredCheckpointRecords_ = checkpointRecords;
}

std::vector<std::string> KafkaDataSource::commit(int64_t checkpointId) {
  auto candidate = pendingCheckpointOffsets_.end();
  for (auto it = pendingCheckpointOffsets_.begin();
       it != pendingCheckpointOffsets_.end() && it->first <= checkpointId;
       ++it) {
    candidate = it;
  }
  if (candidate == pendingCheckpointOffsets_.end()) {
    return {};
  }
  if (!hasOffsetsToCommit(candidate->second)) {
    pendingCheckpointOffsets_.erase(
        pendingCheckpointOffsets_.begin(), std::next(candidate));
    return {};
  }

  cppkafka::TopicPartitionList topicPartitions;
  for (const auto& [topicPartition, offset] : candidate->second) {
    cppkafka::TopicPartition tp(topicPartition.first, topicPartition.second);
    tp.set_offset(offset);
    topicPartitions.emplace_back(tp);
  }
  consumer_->commit(topicPartitions);
  updateCommittedOffsets(candidate->second);

  std::vector<std::string> committed{
      snapshotToJson(candidate->first, candidate->second)};
  pendingCheckpointOffsets_.erase(
      pendingCheckpointOffsets_.begin(), std::next(candidate));
  return committed;
}

void KafkaDataSource::abortCheckpoint(int64_t checkpointId) {
  pendingCheckpointOffsets_.erase(checkpointId);
}

void KafkaDataSource::applyRestoredOffsets(
    cppkafka::TopicPartitionList& topicPartitions) {
  const auto restoredOffsets =
      offsetsFromCheckpointRecords(restoredCheckpointRecords_);
  if (restoredOffsets.empty()) {
    return;
  }
  TopicPartitionOffsets appliedOffsets;
  for (auto& topicPartition : topicPartitions) {
    auto it = restoredOffsets.find(
        {topicPartition.get_topic(), topicPartition.get_partition()});
    if (it != restoredOffsets.end()) {
      topicPartition.set_offset(it->second);
      appliedOffsets[{
          topicPartition.get_topic(), topicPartition.get_partition()}] =
          it->second;
    }
  }
  if (!appliedOffsets.empty()) {
    nextOffsets_ = appliedOffsets;
    updateCommittedOffsets(appliedOffsets);
  }
}

bool KafkaDataSource::hasOffsetsToCommit(
    const TopicPartitionOffsets& offsets) const {
  for (const auto& [topicPartition, offset] : offsets) {
    auto it = committedOffsets_.find(topicPartition);
    if (it == committedOffsets_.end() || offset > it->second) {
      return true;
    }
  }
  return false;
}

void KafkaDataSource::updateCommittedOffsets(
    const TopicPartitionOffsets& offsets) {
  for (const auto& [topicPartition, offset] : offsets) {
    auto it = committedOffsets_.find(topicPartition);
    if (it == committedOffsets_.end() || offset > it->second) {
      committedOffsets_[topicPartition] = offset;
    }
  }
}

std::string KafkaDataSource::snapshotToJson(
    int64_t checkpointId,
    const TopicPartitionOffsets& offsets) const {
  folly::dynamic topicPartitions = folly::dynamic::array;
  for (const auto& [topicPartition, offset] : offsets) {
    folly::dynamic partition = folly::dynamic::object;
    partition["topic"] = topicPartition.first;
    partition["partition"] = topicPartition.second;
    partition["offset"] = offset;
    topicPartitions.push_back(partition);
  }

  folly::dynamic obj = folly::dynamic::object;
  obj["connector"] = "kafka";
  obj["planNodeId"] = queryCtx_->planNodeId();
  obj["checkpointId"] = checkpointId;
  obj["groupId"] = config_->getGroupId();
  obj["topicPartitions"] = topicPartitions;
  return folly::toJson(obj);
}

KafkaDataSource::TopicPartitionOffsets
KafkaDataSource::offsetsFromCheckpointRecords(
    const std::vector<std::string>& checkpointRecords) const {
  int64_t selectedCheckpointId = std::numeric_limits<int64_t>::min();
  TopicPartitionOffsets selectedOffsets;
  for (const auto& checkpointRecord : checkpointRecords) {
    folly::dynamic obj;
    try {
      obj = folly::parseJson(checkpointRecord);
    } catch (const std::exception&) {
      continue;
    }
    if (!obj.isObject() || !obj.count("connector") ||
        !obj["connector"].isString() ||
        obj["connector"].asString() != "kafka") {
      continue;
    }
    if (obj.count("planNodeId") &&
        (!obj["planNodeId"].isString() ||
         obj["planNodeId"].asString() != queryCtx_->planNodeId())) {
      continue;
    }
    if (obj.count("groupId") &&
        (!obj["groupId"].isString() ||
         obj["groupId"].asString() != config_->getGroupId())) {
      continue;
    }
    if (!obj.count("checkpointId") || !obj.count("topicPartitions") ||
        !obj["checkpointId"].isInt() || !obj["topicPartitions"].isArray()) {
      continue;
    }
    const int64_t checkpointId = obj["checkpointId"].asInt();
    if (checkpointId < selectedCheckpointId) {
      continue;
    }
    TopicPartitionOffsets offsets;
    for (const auto& topicPartition : obj["topicPartitions"]) {
      if (!topicPartition.isObject() || !topicPartition.count("topic") ||
          !topicPartition.count("partition") ||
          !topicPartition.count("offset") ||
          !topicPartition["topic"].isString() ||
          !topicPartition["partition"].isInt() ||
          !topicPartition["offset"].isInt()) {
        continue;
      }
      offsets[{
          topicPartition["topic"].asString(),
          static_cast<int32_t>(topicPartition["partition"].asInt())}] =
          topicPartition["offset"].asInt();
    }
    if (offsets.empty()) {
      continue;
    }
    selectedCheckpointId = checkpointId;
    selectedOffsets = std::move(offsets);
  }
  return selectedOffsets;
}

std::unordered_map<std::string, RuntimeCounter>
KafkaDataSource::runtimeStats() {
  std::unordered_map<std::string, RuntimeCounter> stats;
  stats.emplace(
      "deserializeFailed",
      RuntimeCounter(deserializer_ ? deserializer_->getDeserializeFailed() : 0));
  return stats;
}
} // namespace facebook::velox::connector::kafka
