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

#include <gtest/gtest.h>
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/connectors/format/StreamJSONRecordDeserializer.h"
#include "velox/connectors/kafka/KafkaConfig.h"
#include "velox/connectors/kafka/KafkaDataSource.h"
#include "velox/connectors/kafka/tests/KafkaConnectorTestBase.h"
#include "velox/type/StringView.h"
#include "velox/type/Timestamp.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::connector::kafka::test {

TEST(KafkaConnectorConfigTest, ignoreJsonParseErrors) {
  using Options = std::unordered_map<std::string, std::string>;
  const auto parse = [](Options options) {
    return ConnectionConfig(
               std::make_shared<const config::ConfigBase>(std::move(options)))
        .getIgnoreParseErrors();
  };
  const auto* key = ConnectionConfig::kIgnoreParseErrors;
  EXPECT_FALSE(parse({}));
  EXPECT_TRUE(parse({{key, "true"}}));
  EXPECT_TRUE(parse({{key, "1"}}));
  EXPECT_FALSE(parse({{key, "FALSE"}}));
  EXPECT_FALSE(parse({{key, "0"}}));
  VELOX_ASSERT_THROW(
      parse({{key, "yes"}}), "Invalid Kafka json.ignore-parse-errors config");
}

class KafkaConnectorTest : public KafkaConnectorTestBase {};

TEST_F(KafkaConnectorTest, testConfig) {
  std::shared_ptr<connector::Connector> kafkaConnector =
      getConnector(kKafkaConnectorId);
  ASSERT_TRUE(kafkaConnector != nullptr);
  const std::shared_ptr<const config::ConfigBase>& connectorConfig =
      kafkaConnector->connectorConfig();
  const std::shared_ptr<const KafkaConfig> kafkaConfig =
      std::make_shared<const KafkaConfig>(connectorConfig);
  ASSERT_TRUE(kafkaConfig->exists(
      connector::kafka::ConnectionConfig::kBootstrapServers));
  ASSERT_TRUE(kafkaConfig->exists(connector::kafka::ConnectionConfig::kTopic));
  ASSERT_TRUE(
      kafkaConfig->exists(connector::kafka::ConnectionConfig::kClientId));
  ASSERT_TRUE(
      kafkaConfig->exists(connector::kafka::ConnectionConfig::kGroupId));
  ASSERT_TRUE(kafkaConfig->exists(connector::kafka::ConnectionConfig::kFormat));
}

TEST_F(KafkaConnectorTest, testKafkaConsumer) {
  const std::unique_ptr<DataSource> dataSource = createDataSource();
  KafkaDataSource* kafkaDataSource =
      reinterpret_cast<KafkaDataSource*>(dataSource.get());
  ASSERT_TRUE(kafkaDataSource != nullptr);
  const auto& kafkaConsumer = kafkaDataSource->getConsumer();
  ASSERT_TRUE(kafkaConsumer != nullptr);
  std::vector<std::string> topics = kafkaConsumer->getSubscribedTopics();
  ASSERT_TRUE(topics.empty());
}

TEST_F(KafkaConnectorTest, testSelectPartitionsForTaskUsesFlinkOwnerLogic) {
  const std::unique_ptr<DataSource> dataSource =
      createDataSource(/*taskIndex=*/0, /*taskParallelism=*/4);
  KafkaDataSource* kafkaDataSource =
      reinterpret_cast<KafkaDataSource*>(dataSource.get());
  ASSERT_TRUE(kafkaDataSource != nullptr);

  cppkafka::TopicPartitionList topicPartitions;
  topicPartitions.emplace_back(kafkaTopic, 0);
  topicPartitions.emplace_back(kafkaTopic, 1);
  topicPartitions.emplace_back(kafkaTopic, 2);
  topicPartitions.emplace_back(kafkaTopic, 3);

  const cppkafka::TopicPartitionList selected =
      kafkaDataSource->selectPartitionsForTaskForTest(topicPartitions);

  ASSERT_EQ(selected.size(), 1);
  ASSERT_EQ(selected[0].get_topic(), kafkaTopic);
  ASSERT_EQ(selected[0].get_partition(), 1);
}

TEST_F(KafkaConnectorTest, missingTaskPropertiesFailsFast) {
  VELOX_ASSERT_THROW(
      createDataSourceWithoutTaskProperties(),
      "Kafka task index must not be negative.");
}

TEST_F(KafkaConnectorTest, missingTaskParallelismFailsFast) {
  std::unordered_map<std::string, std::string> sessionConfig;
  sessionConfig["task_index"] = "0";
  VELOX_ASSERT_THROW(
      createDataSourceWithSessionProperties(std::move(sessionConfig)),
      "Kafka task parallelism must be positive.");
}

TEST_F(KafkaConnectorTest, testCreateDeserializer) {
  const std::unique_ptr<DataSource> dataSource = createDataSource();
  KafkaDataSource* kafkaDataSource =
      reinterpret_cast<KafkaDataSource*>(dataSource.get());
  ASSERT_TRUE(kafkaDataSource != nullptr);
  const auto& deserializer = kafkaDataSource->getDeserializer();
  const std::shared_ptr<format::StreamJSONRecordDeserializer> jsonDeserializer =
      std::dynamic_pointer_cast<format::StreamJSONRecordDeserializer>(
          deserializer);
  ASSERT_TRUE(jsonDeserializer != nullptr);
}

TEST_F(KafkaConnectorTest, testDeserializeMessages) {
  const std::unique_ptr<DataSource> dataSource = createDataSource();
  KafkaDataSource* kafkaDataSource =
      reinterpret_cast<KafkaDataSource*>(dataSource.get());
  ASSERT_TRUE(kafkaDataSource != nullptr);
  const auto& deserializer = kafkaDataSource->getDeserializer();
  std::string msg =
      "{\"event_type\":1, \"bid\": {\"auction\":1, \"bidder\":222, \"price\":1113, \"channel\":\"OTS\", \"url\":\"http://testkafka/a/b/c\", \"dateTime\":\"2025-06-18 11:22:33\", \"extra\":\"xxxx\"}}";
  VectorPtr vec1 = RowVector::createEmpty(outputType, memoryPool.get());
  vec1->resize(1);
  deserializer->deserialize(msg, 0, vec1);
  std::shared_ptr<RowVector> rowVector1 =
      std::dynamic_pointer_cast<RowVector>(vec1);
  ASSERT_TRUE(rowVector1 != nullptr);
  ASSERT_TRUE(rowVector1->size() == 1);
  ASSERT_TRUE(rowVector1->children().size() == 2);
  std::shared_ptr<FlatVector<int32_t>> flat =
      std::dynamic_pointer_cast<FlatVector<int32_t>>(rowVector1->childAt(0));
  ASSERT_TRUE(flat != nullptr);
  ASSERT_TRUE(flat->size() == 1);
  ASSERT_TRUE(flat->valueAt(0) == 1);
  std::shared_ptr<RowVector> subRow =
      std::dynamic_pointer_cast<RowVector>(rowVector1->childAt(1));
  ASSERT_TRUE(subRow != nullptr);
  ASSERT_TRUE(subRow->size() == 1);
  ASSERT_TRUE(subRow->children().size() == 7);
  std::shared_ptr<FlatVector<int64_t>> f1 =
      std::dynamic_pointer_cast<FlatVector<int64_t>>(subRow->childAt(0));
  std::shared_ptr<FlatVector<facebook::velox::StringView>> f2 =
      std::dynamic_pointer_cast<FlatVector<facebook::velox::StringView>>(
          subRow->childAt(3));
  std::shared_ptr<FlatVector<facebook::velox::Timestamp>> f3 =
      std::dynamic_pointer_cast<FlatVector<facebook::velox::Timestamp>>(
          subRow->childAt(5));
  ASSERT_TRUE(f1 != nullptr && f2 != nullptr && f3 != nullptr);
  ASSERT_TRUE(f1->valueAt(0) == 1);
  ASSERT_TRUE(f2->valueAt(0).str() == "OTS");
  ASSERT_TRUE(f3->valueAt(0).toMillis() == 1750245753000);
}

} // namespace facebook::velox::connector::kafka::test
