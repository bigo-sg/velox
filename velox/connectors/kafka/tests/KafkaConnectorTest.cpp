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

} // namespace facebook::velox::connector::kafka::test
