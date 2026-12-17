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

#include <folly/json.h>
#include <gtest/gtest.h>
#include <thread>
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/connectors/Connector.h"
#include "velox/connectors/kafka/KafkaDataSource.h"
#include "velox/connectors/kafka/tests/KafkaConnectorTestBase.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::connector::kafka::test {

class KafkaConnectorBrokerTest : public KafkaConnectorTestBase {};

TEST_F(KafkaConnectorBrokerTest, testExplicitSplitAssignsWithoutSubscribe) {
  const std::unique_ptr<DataSource> dataSource = createDataSource();
  KafkaDataSource* kafkaDataSource =
      reinterpret_cast<KafkaDataSource*>(dataSource.get());
  ASSERT_TRUE(kafkaDataSource != nullptr);
  kafkaDataSource->addSplit(createKafkaSplit());

  const auto& kafkaConsumer = kafkaDataSource->getConsumer();
  ASSERT_TRUE(kafkaConsumer != nullptr);
  ASSERT_TRUE(kafkaConsumer->getSubscribedTopics().empty());
  const cppkafka::TopicPartitionList tps =
      kafkaConsumer->getAssignedTopicPartitions();
  ASSERT_EQ(tps.size(), 1);
  ASSERT_EQ(tps[0].get_topic(), kafkaTopic);
  ASSERT_EQ(tps[0].get_partition(), 0);
}

TEST_F(KafkaConnectorBrokerTest, testEmptySplitAssignsPartitionsForTask) {
  const std::unique_ptr<DataSource> dataSource = createDataSource();
  KafkaDataSource* kafkaDataSource =
      reinterpret_cast<KafkaDataSource*>(dataSource.get());
  ASSERT_TRUE(kafkaDataSource != nullptr);
  kafkaDataSource->addSplit(createEmptyKafkaSplit());

  const auto& kafkaConsumer = kafkaDataSource->getConsumer();
  ASSERT_TRUE(kafkaConsumer != nullptr);
  ASSERT_TRUE(kafkaConsumer->getSubscribedTopics().empty());
  const cppkafka::TopicPartitionList tps =
      kafkaConsumer->getAssignedTopicPartitions();
  ASSERT_FALSE(tps.empty());
  for (const auto& topicPartition : tps) {
    ASSERT_EQ(topicPartition.get_topic(), kafkaTopic);
  }
}

TEST_F(KafkaConnectorBrokerTest, testEmptySplitAssignsNoPartitionsForIdleTask) {
  const std::unique_ptr<DataSource> dataSource =
      createDataSource(/*taskIndex=*/0, /*taskParallelism=*/4);
  KafkaDataSource* kafkaDataSource =
      reinterpret_cast<KafkaDataSource*>(dataSource.get());
  ASSERT_TRUE(kafkaDataSource != nullptr);
  kafkaDataSource->addSplit(createEmptyKafkaSplit());

  const auto& kafkaConsumer = kafkaDataSource->getConsumer();
  ASSERT_TRUE(kafkaConsumer != nullptr);
  ASSERT_TRUE(kafkaConsumer->getSubscribedTopics().empty());
  ASSERT_TRUE(kafkaConsumer->getAssignedTopicPartitions().empty());
}

TEST_F(KafkaConnectorBrokerTest, testAssignPartitions) {
  const std::unique_ptr<DataSource> dataSource = createDataSource();
  KafkaDataSource* kafkaDataSource =
      reinterpret_cast<KafkaDataSource*>(dataSource.get());
  ASSERT_TRUE(kafkaDataSource != nullptr);
  kafkaDataSource->addSplit(createKafkaSplit());
  const auto& kafkaConsumer = kafkaDataSource->getConsumer();
  ASSERT_TRUE(kafkaConsumer != nullptr);
  const cppkafka::TopicPartitionList tps =
      kafkaConsumer->getAssignedTopicPartitions();
  ASSERT_TRUE(tps.size() > 0);
  const cppkafka::TopicPartition tp = tps[0];
  ASSERT_TRUE(tp.get_topic() == kafkaTopic);
  ASSERT_TRUE(tp.get_partition() == 0);
  ASSERT_TRUE(tp.get_offset() >= 0);
}

TEST_F(KafkaConnectorBrokerTest, testConsumeMessages) {
  const std::unique_ptr<DataSource> dataSource = createDataSource();
  KafkaDataSource* kafkaDataSource =
      reinterpret_cast<KafkaDataSource*>(dataSource.get());
  ASSERT_TRUE(kafkaDataSource != nullptr);
  kafkaDataSource->addSplit(createKafkaSplit());
  std::string testMsg = "This is a test message!";
  sendMessageToKafka(testMsg);
  const auto& kafkaConsumer = kafkaDataSource->getConsumer();
  ASSERT_TRUE(kafkaConsumer != nullptr);
  std::vector<KafkaMessage> msgs;
  size_t msgBytes = 0;
  kafkaConsumer->consumeBatch(msgs, msgBytes);
  ASSERT_TRUE(msgs.size() == 1);
  ASSERT_TRUE(msgs[0].payload == testMsg);
  ASSERT_TRUE(msgs[0].topic == kafkaTopic);
  ASSERT_TRUE(msgs[0].partition == 0);
  ASSERT_TRUE(msgs[0].offset >= 0);
  ASSERT_TRUE(msgBytes == testMsg.size());
}

TEST_F(KafkaConnectorBrokerTest, testKafkaSourceNext) {
  const std::unique_ptr<DataSource> dataSource = createDataSource();
  KafkaDataSource* kafkaDataSource =
      reinterpret_cast<KafkaDataSource*>(dataSource.get());
  ASSERT_TRUE(kafkaDataSource != nullptr);
  kafkaDataSource->addSplit(createKafkaSplit());
  std::string msg1 =
      "{\"event_type\":1, \"bid\": {\"auction\":1, \"bidder\":222, \"price\":1113, \"channel\":\"OTS\", \"url\":\"http://testkafka/a/b/c\", \"dateTime\":\"2025-06-18 11:22:33\", \"extra\":\"xxxx\"}}";
  std::string msg2 =
      "{\"event_type\":2, \"bid\": {\"auction\":2, \"bidder\":223, \"price\":1114, \"channel\":\"OTS-1\", \"url\":\"http://testkafka/a/b/c\", \"dateTime\":\"2025-06-18 11:22:33\", \"extra\":\"xxxx\"}}";
  std::string msg3 =
      "{\"event_type\":3, \"bid\": {\"auction\":3, \"bidder\":225, \"price\":1115, \"channel\":\"OTS-2\", \"url\":\"http://testkafka/a/b/c\", \"dateTime\":\"2025-06-18 11:22:33\", \"extra\":\"xxxx\"}}";
  sendMessageToKafka(msg1);
  sendMessageToKafka(msg2);
  sendMessageToKafka(msg3);
  auto future = facebook::velox::ContinueFuture{folly::Unit{}};
  std::optional<RowVectorPtr> res = kafkaDataSource->next(0, future);
  ASSERT_TRUE(res.value() != nullptr);
  RowVectorPtr rowVector = res.value();
  ASSERT_TRUE(rowVector->size() == 3);
  std::shared_ptr<FlatVector<int32_t>> flat =
      std::dynamic_pointer_cast<FlatVector<int32_t>>(rowVector->childAt(0));
  std::shared_ptr<RowVector> subRow =
      std::dynamic_pointer_cast<RowVector>(rowVector->childAt(1));
  ASSERT_TRUE(flat != nullptr && flat->size() == 3);
  ASSERT_TRUE(subRow != nullptr && subRow->size() == 3);
  std::shared_ptr<FlatVector<int64_t>> subF1 =
      std::dynamic_pointer_cast<FlatVector<int64_t>>(subRow->childAt(0));
  ASSERT_TRUE(subF1 != nullptr && subF1->size() == 3);
  for (size_t i = 0; i < 3; ++i) {
    ASSERT_TRUE(flat->valueAt(i) == i + 1);
    ASSERT_TRUE(subF1->valueAt(i) == i + 1);
  }
}

TEST_F(KafkaConnectorBrokerTest, testKafkaSourceSkipsMalformedJson) {
  auto tableHandle = createKafkaTableHandle();
  tableHandle->getTableParameters()[ConnectionConfig::kIgnoreParseErrors] =
      "true";
  std::unordered_map<std::string, std::shared_ptr<ColumnHandle>> columnHandles;
  auto dataSource = getConnector(kKafkaConnectorId)
                        ->createDataSource(
                            outputType,
                            tableHandle,
                            columnHandles,
                            createQueryCtx().get());
  auto* kafkaDataSource = static_cast<KafkaDataSource*>(dataSource.get());
  kafkaDataSource->addSplit(createKafkaSplit());

  sendMessageToKafka(R"({"event_type":1,"bid":{"auction":9}})");
  sendMessageToKafka(R"({"event_type":3,"bid":{"auction":"bad"}})");
  sendMessageToKafka(R"({"event_type":4,"bid":{"auction":999,"price":truX}})");
  sendMessageToKafka(R"({"event_type":2,"bid":{"auction":10}})");
  auto future = facebook::velox::ContinueFuture{folly::Unit{}};
  auto result = kafkaDataSource->next(0, future);
  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(result.value()->size(), 3);
  ASSERT_EQ(result.value()->childAt(0)->asFlatVector<int32_t>()->valueAt(0), 1);
  ASSERT_EQ(result.value()->childAt(0)->asFlatVector<int32_t>()->valueAt(1), 3);
  ASSERT_EQ(result.value()->childAt(0)->asFlatVector<int32_t>()->valueAt(2), 2);
  const auto* bids = result.value()->childAt(1)->as<RowVector>();
  const auto* auctions = bids->childAt(0)->asFlatVector<int64_t>();
  EXPECT_TRUE(auctions->isNullAt(1));
  EXPECT_EQ(auctions->valueAt(2), 10);
  EXPECT_EQ(kafkaDataSource->getCompletedRows(), 4);
  ASSERT_EQ(
      kafkaDataSource->runtimeStats().at("deserializeFailed").value, 1);
}

TEST_F(KafkaConnectorBrokerTest, testKafkaSourceAllMalformedJsonReturnsEmpty) {
  auto tableHandle = createKafkaTableHandle();
  tableHandle->getTableParameters()[ConnectionConfig::kIgnoreParseErrors] =
      "true";
  std::unordered_map<std::string, std::shared_ptr<ColumnHandle>> columnHandles;
  auto dataSource = getConnector(kKafkaConnectorId)
                        ->createDataSource(
                            outputType,
                            tableHandle,
                            columnHandles,
                            createQueryCtx().get());
  auto* kafkaDataSource = static_cast<KafkaDataSource*>(dataSource.get());
  kafkaDataSource->addSplit(createKafkaSplit());

  sendMessageToKafka(R"({"event_type":1,"bid":{"auction":truX}})");
  sendMessageToKafka(R"({"event_type":2,"bid":{"auction":nullX}})");
  auto future = facebook::velox::ContinueFuture{folly::Unit{}};
  auto result = kafkaDataSource->next(0, future);
  ASSERT_TRUE(result.has_value());
  ASSERT_NE(result.value(), nullptr);
  ASSERT_EQ(result.value()->size(), 0);
  EXPECT_EQ(kafkaDataSource->getCompletedRows(), 2);
  ASSERT_EQ(
      kafkaDataSource->runtimeStats().at("deserializeFailed").value, 2);
}

TEST_F(KafkaConnectorBrokerTest, testStrictJsonFailureDoesNotStoreOffsets) {
  using namespace std::chrono_literals;

  cppkafka::Consumer observer(
      {{"metadata.broker.list", kafkaInstance},
       {"group.id", kafkaConsumeGroupId},
       {"enable.auto.commit", false}});
  const cppkafka::TopicPartition partition(kafkaTopic, 0);
  const auto startOffset = std::get<1>(observer.query_offsets(partition));
  const auto committedOffset = [&] {
    return observer.get_offsets_committed({partition}, 5s)[0].get_offset();
  };

  auto tableHandle = createKafkaTableHandle();
  auto& params = tableHandle->getTableParameters();
  params[ConnectionConfig::kEnableAutoCommit] = "true";
  const auto queryCtx = createQueryCtx();
  const auto openSource = [&](int64_t offset) {
    auto source =
        getConnector(kKafkaConnectorId)
            ->createDataSource(outputType, tableHandle, {}, queryCtx.get());
    std::unordered_map<std::string, std::vector<std::pair<uint32_t, int64_t>>>
        partitions{{kafkaTopic, {{0, offset}}}};
    source->addSplit(std::make_shared<KafkaConnectorSplit>(
        kKafkaConnectorId,
        kafkaInstance,
        kafkaConsumeGroupId,
        kafkaDataFormat,
        true,
        "earliest",
        partitions));
    return source;
  };

  auto source = openSource(startOffset);
  sendMessageToKafka(R"({"event_type":21})");
  ContinueFuture future{folly::Unit{}};
  auto result = source->next(0, future);
  ASSERT_TRUE(result.has_value());
  ASSERT_NE(result.value(), nullptr);
  ASSERT_EQ(result.value()->size(), 1);

  // Verify that auto-commit still publishes an offset after a successful read.
  const auto expectedOffset = startOffset + 1;
  for (auto deadline = std::chrono::steady_clock::now() + 6s;
       committedOffset() != expectedOffset &&
       std::chrono::steady_clock::now() < deadline;) {
    std::this_thread::sleep_for(100ms);
  }
  ASSERT_EQ(committedOffset(), expectedOffset);

  sendMessageToKafka(R"({"event_type":22})");
  sendMessageToKafka(R"({"event_type":truX})");
  VELOX_ASSERT_THROW(source->next(0, future), "Failed to deserialize JSON");
  EXPECT_EQ(source->getCompletedRows(), 1);
  const auto state = source->snapshotState(1);
  ASSERT_EQ(state.size(), 1);
  EXPECT_EQ(
      folly::parseJson(state[0])["topicPartitions"][0]["offset"].asInt(),
      expectedOffset);

  // Keep the failed consumer alive for longer than the auto-commit interval.
  std::this_thread::sleep_for(3s);
  const auto restartOffset = committedOffset();
  ASSERT_EQ(restartOffset, expectedOffset);
  source.reset();

  params[ConnectionConfig::kIgnoreParseErrors] = "true";
  auto restarted = openSource(restartOffset);
  result = restarted->next(0, future);
  ASSERT_TRUE(result.has_value());
  ASSERT_NE(result.value(), nullptr);
  ASSERT_EQ(result.value()->size(), 1);
  EXPECT_EQ(
      result.value()->childAt(0)->asFlatVector<int32_t>()->valueAt(0), 22);
  EXPECT_EQ(restarted->getDeserializeFailed(), 1);
}

TEST_F(KafkaConnectorBrokerTest, testSnapshotStateRecordsSplitOffset) {
  const std::unique_ptr<DataSource> dataSource = createDataSource();
  KafkaDataSource* kafkaDataSource =
      reinterpret_cast<KafkaDataSource*>(dataSource.get());
  ASSERT_TRUE(kafkaDataSource != nullptr);
  kafkaDataSource->addSplit(createKafkaSplit());

  const auto snapshots = kafkaDataSource->snapshotState(123);
  ASSERT_EQ(snapshots.size(), 1);
  const auto obj = folly::parseJson(snapshots[0]);
  ASSERT_EQ(obj["connector"].asString(), "kafka");
  ASSERT_EQ(obj["checkpointId"].asInt(), 123);
  ASSERT_EQ(obj["groupId"].asString(), kafkaConsumeGroupId);
  ASSERT_EQ(obj["topicPartitions"].size(), 1);
  ASSERT_EQ(obj["topicPartitions"][0]["topic"].asString(), kafkaTopic);
  ASSERT_EQ(obj["topicPartitions"][0]["partition"].asInt(), 0);
  ASSERT_GE(obj["topicPartitions"][0]["offset"].asInt(), 0);
}

TEST_F(KafkaConnectorBrokerTest, testSnapshotStateRecordsNextOffset) {
  const std::unique_ptr<DataSource> dataSource = createDataSource();
  KafkaDataSource* kafkaDataSource =
      reinterpret_cast<KafkaDataSource*>(dataSource.get());
  ASSERT_TRUE(kafkaDataSource != nullptr);
  kafkaDataSource->addSplit(createKafkaSplit());
  std::string msg =
      "{\"event_type\":4, \"bid\": {\"auction\":4, \"bidder\":226, \"price\":1116, \"channel\":\"OTS-3\", \"url\":\"http://testkafka/a/b/c\", \"dateTime\":\"2025-06-18 11:22:33\", \"extra\":\"xxxx\"}}";
  sendMessageToKafka(msg);
  auto future = facebook::velox::ContinueFuture{folly::Unit{}};
  std::optional<RowVectorPtr> res = kafkaDataSource->next(0, future);
  ASSERT_TRUE(res.has_value());
  ASSERT_TRUE(res.value() != nullptr);

  auto snapshots = kafkaDataSource->snapshotState(123);
  ASSERT_EQ(snapshots.size(), 1);
  auto obj = folly::parseJson(snapshots[0]);
  ASSERT_EQ(obj["connector"].asString(), "kafka");
  ASSERT_EQ(obj["checkpointId"].asInt(), 123);
  ASSERT_EQ(obj["groupId"].asString(), kafkaConsumeGroupId);
  ASSERT_EQ(obj["topicPartitions"].size(), 1);
  ASSERT_EQ(obj["topicPartitions"][0]["topic"].asString(), kafkaTopic);
  ASSERT_EQ(obj["topicPartitions"][0]["partition"].asInt(), 0);
  ASSERT_GT(obj["topicPartitions"][0]["offset"].asInt(), 0);
}

TEST_F(KafkaConnectorBrokerTest, testRestoreStateOverridesSplitOffset) {
  const std::unique_ptr<DataSource> dataSource = createDataSource();
  KafkaDataSource* kafkaDataSource =
      reinterpret_cast<KafkaDataSource*>(dataSource.get());
  ASSERT_TRUE(kafkaDataSource != nullptr);
  folly::dynamic topicPartition = folly::dynamic::object;
  topicPartition["topic"] = kafkaTopic;
  topicPartition["partition"] = 0;
  topicPartition["offset"] = 42;
  folly::dynamic checkpoint = folly::dynamic::object;
  checkpoint["connector"] = "kafka";
  checkpoint["checkpointId"] = 123;
  checkpoint["groupId"] = kafkaConsumeGroupId;
  checkpoint["topicPartitions"] = folly::dynamic::array(topicPartition);

  kafkaDataSource->restoreState({folly::toJson(checkpoint)});
  kafkaDataSource->addSplit(createKafkaSplit());

  const auto& kafkaConsumer = kafkaDataSource->getConsumer();
  ASSERT_TRUE(kafkaConsumer != nullptr);
  const cppkafka::TopicPartitionList tps =
      kafkaConsumer->getAssignedTopicPartitions();
  ASSERT_TRUE(tps.size() > 0);
  ASSERT_EQ(tps[0].get_offset(), 42);
}

TEST_F(KafkaConnectorBrokerTest, testCommitSkipsUnchangedOffsets) {
  const std::unique_ptr<DataSource> dataSource = createDataSource();
  KafkaDataSource* kafkaDataSource =
      reinterpret_cast<KafkaDataSource*>(dataSource.get());
  ASSERT_TRUE(kafkaDataSource != nullptr);
  kafkaDataSource->addSplit(createKafkaSplit());
  std::string msg =
      "{\"event_type\":5, \"bid\": {\"auction\":5, \"bidder\":227, \"price\":1117, \"channel\":\"OTS-4\", \"url\":\"http://testkafka/a/b/c\", \"dateTime\":\"2025-06-18 11:22:33\", \"extra\":\"xxxx\"}}";
  sendMessageToKafka(msg);
  auto future = facebook::velox::ContinueFuture{folly::Unit{}};
  std::optional<RowVectorPtr> res = kafkaDataSource->next(0, future);
  ASSERT_TRUE(res.has_value());
  ASSERT_TRUE(res.value() != nullptr);

  ASSERT_EQ(kafkaDataSource->snapshotState(123).size(), 1);
  auto committed = kafkaDataSource->commit(123);
  ASSERT_EQ(committed.size(), 1);

  ASSERT_EQ(kafkaDataSource->snapshotState(124).size(), 1);
  committed = kafkaDataSource->commit(124);
  ASSERT_TRUE(committed.empty());
}

TEST_F(KafkaConnectorBrokerTest, testCheckpointAbortDoesNotCommitOffsets) {
  const std::unique_ptr<DataSource> dataSource = createDataSource();
  KafkaDataSource* kafkaDataSource =
      reinterpret_cast<KafkaDataSource*>(dataSource.get());
  ASSERT_TRUE(kafkaDataSource != nullptr);
  kafkaDataSource->addSplit(createKafkaSplit());
  std::string msg =
      "{\"event_type\":6, \"bid\": {\"auction\":6, \"bidder\":228, \"price\":1118, \"channel\":\"OTS-5\", \"url\":\"http://testkafka/a/b/c\", \"dateTime\":\"2025-06-18 11:22:33\", \"extra\":\"xxxx\"}}";
  sendMessageToKafka(msg);
  auto future = facebook::velox::ContinueFuture{folly::Unit{}};
  std::optional<RowVectorPtr> res = kafkaDataSource->next(0, future);
  ASSERT_TRUE(res.has_value());
  ASSERT_TRUE(res.value() != nullptr);

  ASSERT_EQ(kafkaDataSource->snapshotState(123).size(), 1);
  kafkaDataSource->abortCheckpoint(123);
  ASSERT_TRUE(kafkaDataSource->commit(123).empty());
}

TEST_F(KafkaConnectorBrokerTest, testRestoreStateIgnoresOtherPlanOrGroup) {
  const std::unique_ptr<DataSource> dataSource = createDataSource();
  KafkaDataSource* kafkaDataSource =
      reinterpret_cast<KafkaDataSource*>(dataSource.get());
  ASSERT_TRUE(kafkaDataSource != nullptr);

  folly::dynamic ignoredTopicPartition = folly::dynamic::object;
  ignoredTopicPartition["topic"] = kafkaTopic;
  ignoredTopicPartition["partition"] = 0;
  ignoredTopicPartition["offset"] = 42;
  folly::dynamic ignoredCheckpoint = folly::dynamic::object;
  ignoredCheckpoint["connector"] = "kafka";
  ignoredCheckpoint["planNodeId"] = "other-plan";
  ignoredCheckpoint["checkpointId"] = 124;
  ignoredCheckpoint["groupId"] = "other-group";
  ignoredCheckpoint["topicPartitions"] =
      folly::dynamic::array(ignoredTopicPartition);

  folly::dynamic restoredTopicPartition = folly::dynamic::object;
  restoredTopicPartition["topic"] = kafkaTopic;
  restoredTopicPartition["partition"] = 0;
  restoredTopicPartition["offset"] = 7;
  folly::dynamic restoredCheckpoint = folly::dynamic::object;
  restoredCheckpoint["connector"] = "kafka";
  restoredCheckpoint["planNodeId"] = "planNodeId.Kafka";
  restoredCheckpoint["checkpointId"] = 123;
  restoredCheckpoint["groupId"] = kafkaConsumeGroupId;
  restoredCheckpoint["topicPartitions"] =
      folly::dynamic::array(restoredTopicPartition);

  kafkaDataSource->restoreState(
      {folly::toJson(restoredCheckpoint), folly::toJson(ignoredCheckpoint)});
  kafkaDataSource->addSplit(createKafkaSplit());

  const auto& kafkaConsumer = kafkaDataSource->getConsumer();
  ASSERT_TRUE(kafkaConsumer != nullptr);
  const cppkafka::TopicPartitionList tps =
      kafkaConsumer->getAssignedTopicPartitions();
  ASSERT_TRUE(tps.size() > 0);
  ASSERT_EQ(tps[0].get_offset(), 7);
}

TEST_F(
    KafkaConnectorBrokerTest,
    testRestoreStateSnapshotsRestoredOffsetWithoutNewData) {
  const std::unique_ptr<DataSource> dataSource = createDataSource();
  KafkaDataSource* kafkaDataSource =
      reinterpret_cast<KafkaDataSource*>(dataSource.get());
  ASSERT_TRUE(kafkaDataSource != nullptr);

  folly::dynamic topicPartition = folly::dynamic::object;
  topicPartition["topic"] = kafkaTopic;
  topicPartition["partition"] = 0;
  topicPartition["offset"] = 7;
  folly::dynamic checkpoint = folly::dynamic::object;
  checkpoint["connector"] = "kafka";
  checkpoint["planNodeId"] = "planNodeId.Kafka";
  checkpoint["checkpointId"] = 123;
  checkpoint["groupId"] = kafkaConsumeGroupId;
  checkpoint["topicPartitions"] = folly::dynamic::array(topicPartition);

  kafkaDataSource->restoreState({folly::toJson(checkpoint)});
  kafkaDataSource->addSplit(createKafkaSplit());

  auto snapshots = kafkaDataSource->snapshotState(124);
  ASSERT_EQ(snapshots.size(), 1);
  auto obj = folly::parseJson(snapshots[0]);
  ASSERT_EQ(obj["checkpointId"].asInt(), 124);
  ASSERT_EQ(obj["topicPartitions"].size(), 1);
  ASSERT_EQ(obj["topicPartitions"][0]["topic"].asString(), kafkaTopic);
  ASSERT_EQ(obj["topicPartitions"][0]["partition"].asInt(), 0);
  ASSERT_EQ(obj["topicPartitions"][0]["offset"].asInt(), 7);
  ASSERT_TRUE(kafkaDataSource->commit(124).empty());
}

TEST_F(KafkaConnectorBrokerTest, testRestoreStateSnapshotsOnlySplitPartitions) {
  const std::unique_ptr<DataSource> dataSource = createDataSource();
  KafkaDataSource* kafkaDataSource =
      reinterpret_cast<KafkaDataSource*>(dataSource.get());
  ASSERT_TRUE(kafkaDataSource != nullptr);

  folly::dynamic restoredPartition = folly::dynamic::object;
  restoredPartition["topic"] = kafkaTopic;
  restoredPartition["partition"] = 0;
  restoredPartition["offset"] = 7;

  folly::dynamic otherPartition = folly::dynamic::object;
  otherPartition["topic"] = kafkaTopic;
  otherPartition["partition"] = 1;
  otherPartition["offset"] = 42;

  folly::dynamic checkpoint = folly::dynamic::object;
  checkpoint["connector"] = "kafka";
  checkpoint["planNodeId"] = "planNodeId.Kafka";
  checkpoint["checkpointId"] = 123;
  checkpoint["groupId"] = kafkaConsumeGroupId;
  checkpoint["topicPartitions"] = folly::dynamic::array;
  checkpoint["topicPartitions"].push_back(restoredPartition);
  checkpoint["topicPartitions"].push_back(otherPartition);

  kafkaDataSource->restoreState({folly::toJson(checkpoint)});
  kafkaDataSource->addSplit(createKafkaSplit());

  auto snapshots = kafkaDataSource->snapshotState(124);
  ASSERT_EQ(snapshots.size(), 1);
  auto obj = folly::parseJson(snapshots[0]);
  ASSERT_EQ(obj["topicPartitions"].size(), 1);
  ASSERT_EQ(obj["topicPartitions"][0]["partition"].asInt(), 0);
  ASSERT_EQ(obj["topicPartitions"][0]["offset"].asInt(), 7);
}

TEST_F(KafkaConnectorBrokerTest, testRestoreStateIgnoresMalformedRecords) {
  const std::unique_ptr<DataSource> dataSource = createDataSource();
  KafkaDataSource* kafkaDataSource =
      reinterpret_cast<KafkaDataSource*>(dataSource.get());
  ASSERT_TRUE(kafkaDataSource != nullptr);

  folly::dynamic malformedCheckpoint = folly::dynamic::object;
  malformedCheckpoint["connector"] = "kafka";
  malformedCheckpoint["planNodeId"] = "planNodeId.Kafka";
  malformedCheckpoint["checkpointId"] = 124;
  malformedCheckpoint["groupId"] = kafkaConsumeGroupId;
  malformedCheckpoint["topicPartitions"] = folly::dynamic::array(
      folly::dynamic::object("topic", kafkaTopic)("partition", 0));

  folly::dynamic restoredTopicPartition = folly::dynamic::object;
  restoredTopicPartition["topic"] = kafkaTopic;
  restoredTopicPartition["partition"] = 0;
  restoredTopicPartition["offset"] = 7;
  folly::dynamic restoredCheckpoint = folly::dynamic::object;
  restoredCheckpoint["connector"] = "kafka";
  restoredCheckpoint["planNodeId"] = "planNodeId.Kafka";
  restoredCheckpoint["checkpointId"] = 123;
  restoredCheckpoint["groupId"] = kafkaConsumeGroupId;
  restoredCheckpoint["topicPartitions"] =
      folly::dynamic::array(restoredTopicPartition);

  kafkaDataSource->restoreState(
      {"{bad-json",
       folly::toJson(malformedCheckpoint),
       folly::toJson(restoredCheckpoint)});
  kafkaDataSource->addSplit(createKafkaSplit());

  const auto& kafkaConsumer = kafkaDataSource->getConsumer();
  ASSERT_TRUE(kafkaConsumer != nullptr);
  const cppkafka::TopicPartitionList tps =
      kafkaConsumer->getAssignedTopicPartitions();
  ASSERT_TRUE(tps.size() > 0);
  ASSERT_EQ(tps[0].get_offset(), 7);
}

} // namespace facebook::velox::connector::kafka::test
