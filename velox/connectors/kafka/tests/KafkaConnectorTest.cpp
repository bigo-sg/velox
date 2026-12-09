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

#include <folly/init/Init.h>
#include <folly/json.h>
#include <gtest/gtest.h>
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/connectors/Connector.h"
#include "velox/connectors/kafka/KafkaDataSource.h"
#include "velox/connectors/format/StreamJSONRecordDeserializer.h"
#include "velox/connectors/kafka/tests/KafkaConnectorTestBase.h"
#include "velox/type/StringView.h"
#include "velox/type/Timestamp.h"
#include "velox/type/TimestampConversion.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::connector::kafka::test {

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

TEST_F(KafkaConnectorTest, testExplicitSplitAssignsWithoutSubscribe) {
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

TEST_F(KafkaConnectorTest, testEmptySplitAssignsPartitionsForTask) {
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

TEST_F(KafkaConnectorTest, testEmptySplitAssignsNoPartitionsForIdleTask) {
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

TEST_F(KafkaConnectorTest, testAssignPartitions) {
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

TEST_F(KafkaConnectorTest, testConsumeMessages) {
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

TEST_F(KafkaConnectorTest, testDeserializeFlinkHiveTypes) {
  auto nestedRow = ROW(
      {"id", "name", "score", "ts"},
      {BIGINT(), VARCHAR(), DOUBLE(), TIMESTAMP()});
  auto arrayRow = ROW({"a", "b"}, {INTEGER(), VARCHAR()});
  auto type = ROW(
      {"flag",
       "tiny",
       "small",
       "integer",
       "big",
       "real",
       "doubleValue",
       "decimalValue",
       "text",
       "binaryValue",
       "dateValue",
       "timestampValue",
       "arrayInt",
       "arrayString",
       "mapValue",
       "rowValue",
       "arrayRow"},
      {BOOLEAN(),
       TINYINT(),
       SMALLINT(),
       INTEGER(),
       BIGINT(),
       REAL(),
       DOUBLE(),
       DECIMAL(20, 6),
       VARCHAR(),
       VARBINARY(),
       DATE(),
       TIMESTAMP(),
       ARRAY(INTEGER()),
       ARRAY(VARCHAR()),
       MAP(VARCHAR(), INTEGER()),
       nestedRow,
       ARRAY(arrayRow)});
  format::StreamJSONRecordDeserializer deserializer(type, memoryPool.get());
  VectorPtr vector = RowVector::createEmpty(type, memoryPool.get());
  vector->resize(2);
  deserializer.deserialize(
      R"({"flag":true,"tiny":1,"small":2,"integer":3,"big":4,"real":1.5,"doubleValue":2.5,"decimalValue":123456.789012,"text":"hello","binaryValue":"AQIDBA==","dateValue":"2025-09-23","timestampValue":"2025-09-23 07:57:11.884","arrayInt":[1,null,3],"arrayString":["a","b"],"mapValue":{"k1":10,"k2":20},"rowValue":{"id":1000,"name":"nexmark","score":99.9,"ts":"2025-09-23 07:57:11.884"},"arrayRow":[{"a":1,"b":"x"},null,{"a":2,"b":"y"}]})",
      0,
      vector);
  deserializer.deserialize(
      R"({"flag":false,"tiny":-1,"small":-2,"integer":-3,"big":-4,"real":-1.5,"doubleValue":-2.5,"decimalValue":"-0.000001","text":"world","binaryValue":"AA==","dateValue":"1970-01-01","timestampValue":"1970-01-01 00:00:00","arrayInt":[],"arrayString":null,"mapValue":{"only":null},"rowValue":null,"arrayRow":[]})",
      1,
      vector);

  auto row = std::dynamic_pointer_cast<RowVector>(vector);
  ASSERT_TRUE(row->childAt(0)->asFlatVector<bool>()->valueAt(0));
  ASSERT_EQ(row->childAt(1)->asFlatVector<int8_t>()->valueAt(0), 1);
  ASSERT_EQ(row->childAt(2)->asFlatVector<int16_t>()->valueAt(0), 2);
  ASSERT_EQ(row->childAt(3)->asFlatVector<int32_t>()->valueAt(0), 3);
  ASSERT_EQ(row->childAt(4)->asFlatVector<int64_t>()->valueAt(0), 4);
  ASSERT_FLOAT_EQ(row->childAt(5)->asFlatVector<float>()->valueAt(0), 1.5);
  ASSERT_DOUBLE_EQ(row->childAt(6)->asFlatVector<double>()->valueAt(0), 2.5);
  ASSERT_EQ(
      row->childAt(7)->asFlatVector<int128_t>()->valueAt(0),
      static_cast<int128_t>(123456789012LL));
  ASSERT_EQ(row->childAt(7)->asFlatVector<int128_t>()->valueAt(1), -1);
  ASSERT_EQ(row->childAt(8)->asFlatVector<StringView>()->valueAt(0).str(), "hello");
  ASSERT_EQ(
      row->childAt(9)->asFlatVector<StringView>()->valueAt(0).str(),
      std::string("\x01\x02\x03\x04", 4));
  ASSERT_EQ(
      row->childAt(10)->asFlatVector<int32_t>()->valueAt(0),
      util::fromDateString("2025-09-23", util::ParseMode::kPrestoCast).value());
  ASSERT_EQ(
      row->childAt(11)->asFlatVector<Timestamp>()->valueAt(0).toMillis(),
      1758614231884);

  auto ints = std::dynamic_pointer_cast<ArrayVector>(row->childAt(12));
  ASSERT_EQ(ints->sizeAt(0), 3);
  ASSERT_EQ(ints->sizeAt(1), 0);
  ASSERT_EQ(ints->elements()->asFlatVector<int32_t>()->valueAt(0), 1);
  ASSERT_TRUE(ints->elements()->isNullAt(1));
  ASSERT_EQ(ints->elements()->asFlatVector<int32_t>()->valueAt(2), 3);
  ASSERT_TRUE(row->childAt(13)->isNullAt(1));

  auto map = std::dynamic_pointer_cast<MapVector>(row->childAt(14));
  ASSERT_EQ(map->sizeAt(0), 2);
  ASSERT_EQ(map->sizeAt(1), 1);
  ASSERT_EQ(map->mapKeys()->asFlatVector<StringView>()->valueAt(0).str(), "k1");
  ASSERT_EQ(map->mapValues()->asFlatVector<int32_t>()->valueAt(1), 20);
  ASSERT_TRUE(map->mapValues()->isNullAt(2));

  auto nested = std::dynamic_pointer_cast<RowVector>(row->childAt(15));
  ASSERT_EQ(nested->childAt(0)->asFlatVector<int64_t>()->valueAt(0), 1000);
  ASSERT_DOUBLE_EQ(nested->childAt(2)->asFlatVector<double>()->valueAt(0), 99.9);
  ASSERT_TRUE(nested->isNullAt(1));

  auto rows = std::dynamic_pointer_cast<ArrayVector>(row->childAt(16));
  ASSERT_EQ(rows->sizeAt(0), 3);
  ASSERT_EQ(rows->sizeAt(1), 0);
  auto elements = std::dynamic_pointer_cast<RowVector>(rows->elements());
  ASSERT_EQ(elements->childAt(0)->asFlatVector<int32_t>()->valueAt(0), 1);
  ASSERT_TRUE(elements->isNullAt(1));
  ASSERT_EQ(elements->childAt(1)->asFlatVector<StringView>()->valueAt(2).str(), "y");
}

TEST_F(KafkaConnectorTest, testHugeIntUnsupported) {
  auto type = ROW({"huge"}, {HUGEINT()});
  EXPECT_THROW(
      format::StreamJSONRecordDeserializer(type, memoryPool.get()),
      std::exception);
}

TEST_F(KafkaConnectorTest, testDecimalWithJsonWhitespace) {
  auto type = ROW({"decimalValue"}, {DECIMAL(20, 6)});
  format::StreamJSONRecordDeserializer deserializer(type, memoryPool.get());
  VectorPtr vector = RowVector::createEmpty(type, memoryPool.get());
  vector->resize(1);

  deserializer.deserialize(R"({"decimalValue":123.45  })", 0, vector);
  auto row = std::dynamic_pointer_cast<RowVector>(vector);
  ASSERT_EQ(row->childAt(0)->asFlatVector<int128_t>()->valueAt(0), 123450000);
}

TEST_F(KafkaConnectorTest, testIgnoreJsonParseErrors) {
  auto config = std::make_shared<const config::ConfigBase>(
      std::unordered_map<std::string, std::string>{
          {ConnectionConfig::kIgnoreParseErrors, "true"}});
  ASSERT_TRUE(ConnectionConfig(config).getIgnoreParseErrors());
  // Align with Pulsar: accept true/1/false/0 case-insensitively.
  ASSERT_TRUE(ConnectionConfig(
                  std::make_shared<const config::ConfigBase>(
                      std::unordered_map<std::string, std::string>{
                          {ConnectionConfig::kIgnoreParseErrors, "1"}}))
                  .getIgnoreParseErrors());
  ASSERT_FALSE(ConnectionConfig(
                   std::make_shared<const config::ConfigBase>(
                       std::unordered_map<std::string, std::string>{
                           {ConnectionConfig::kIgnoreParseErrors, "FALSE"}}))
                   .getIgnoreParseErrors());
  EXPECT_THROW(
      ConnectionConfig(
          std::make_shared<const config::ConfigBase>(
              std::unordered_map<std::string, std::string>{
                  {ConnectionConfig::kIgnoreParseErrors, "yes"}}))
          .getIgnoreParseErrors(),
      std::exception);
  auto type = ROW({"value", "items"}, {INTEGER(), ARRAY(INTEGER())});
  VectorPtr vector = RowVector::createEmpty(type, memoryPool.get());
  vector->resize(1);
  format::StreamJSONRecordDeserializer strict(type, memoryPool.get());
  EXPECT_THROW(
      strict.deserialize(R"({"value":1,"items":[1,"bad"]})", 0, vector),
      std::exception);
  ASSERT_EQ(strict.getDeserializeFailed(), 0);
  // Kafka/Pulsar next() uses the 4-arg overload; it must still fail closed.
  std::vector<vector_size_t> strictInvalidRows;
  EXPECT_THROW(
      strict.deserialize(
          R"({"value":1,"items":[1,"bad"]})", 0, vector, strictInvalidRows),
      std::exception);
  ASSERT_TRUE(strictInvalidRows.empty());
  ASSERT_EQ(strict.getDeserializeFailed(), 0);

  format::StreamJSONRecordDeserializer ignoring(type, memoryPool.get(), true);
  std::vector<vector_size_t> invalidRows;
  ignoring.deserialize(
      R"({"value":1,"items":[1,"bad"]})", 0, vector, invalidRows);
  ASSERT_EQ(invalidRows, std::vector<vector_size_t>{0});
  ASSERT_EQ(ignoring.getDeserializeFailed(), 1);
  vector->prepareForReuse();
  vector->resize(1);
  ASSERT_TRUE(ignoring.deserialize(R"({"value":2,"items":[3]})", 0, vector));
  ASSERT_EQ(ignoring.getDeserializeFailed(), 1);
  auto row = std::dynamic_pointer_cast<RowVector>(vector);
  ASSERT_EQ(row->childAt(0)->asFlatVector<int32_t>()->valueAt(0), 2);
  auto items = std::dynamic_pointer_cast<ArrayVector>(row->childAt(1));
  ASSERT_EQ(items->sizeAt(0), 1);
  ASSERT_EQ(items->elements()->asFlatVector<int32_t>()->valueAt(0), 3);
}

TEST_F(KafkaConnectorTest, testEscapedFieldsAndDuplicateMapKeys) {
  auto type = ROW(
      {"a", "b", "mapValue", "nested"},
      {INTEGER(), INTEGER(), MAP(VARCHAR(), INTEGER()), ROW({"a"}, {INTEGER()})});
  format::StreamJSONRecordDeserializer deserializer(type, memoryPool.get());
  VectorPtr vector = RowVector::createEmpty(type, memoryPool.get());
  vector->resize(2);

  deserializer.deserialize(
      R"({"b":2,"\u0061":1,"unused":{"x":[1,2]},"mapValue":{"k":1,"\u006b":2},"nested":{"\u0061":3}})",
      0,
      vector);
  deserializer.deserialize(
      R"({"a":4,"a":5,"mapValue":{"k":null,"k":7},"nested":null})",
      1,
      vector);

  auto row = std::dynamic_pointer_cast<RowVector>(vector);
  ASSERT_EQ(row->childAt(0)->asFlatVector<int32_t>()->valueAt(0), 1);
  ASSERT_EQ(row->childAt(0)->asFlatVector<int32_t>()->valueAt(1), 5);
  ASSERT_EQ(row->childAt(1)->asFlatVector<int32_t>()->valueAt(0), 2);
  ASSERT_TRUE(row->childAt(1)->isNullAt(1));
  auto map = std::dynamic_pointer_cast<MapVector>(row->childAt(2));
  ASSERT_EQ(map->sizeAt(0), 1);
  ASSERT_EQ(map->sizeAt(1), 1);
  ASSERT_EQ(map->mapKeys()->asFlatVector<StringView>()->valueAt(0).str(), "k");
  ASSERT_EQ(map->mapValues()->asFlatVector<int32_t>()->valueAt(0), 2);
  ASSERT_EQ(map->mapValues()->asFlatVector<int32_t>()->valueAt(1), 7);
  auto nested = std::dynamic_pointer_cast<RowVector>(row->childAt(3));
  ASSERT_EQ(nested->childAt(0)->asFlatVector<int32_t>()->valueAt(0), 3);
  ASSERT_TRUE(nested->isNullAt(1));
}

TEST_F(KafkaConnectorTest, testTypedMapKeys) {
  auto type = ROW(
      {"intMap", "boolMap", "decimalMap", "dateMap"},
      {MAP(INTEGER(), VARCHAR()),
       MAP(BOOLEAN(), INTEGER()),
       MAP(DECIMAL(20, 6), INTEGER()),
       MAP(DATE(), INTEGER())});
  format::StreamJSONRecordDeserializer deserializer(type, memoryPool.get());
  VectorPtr vector = RowVector::createEmpty(type, memoryPool.get());
  vector->resize(1);
  deserializer.deserialize(
      R"({"intMap":{"01":"first","1":"last","-2":"negative"},"boolMap":{"true":1,"false":2},"decimalMap":{"1.00":3,"1.000000":4},"dateMap":{"2025-09-23":5}})",
      0,
      vector);

  auto row = std::dynamic_pointer_cast<RowVector>(vector);
  auto ints = std::dynamic_pointer_cast<MapVector>(row->childAt(0));
  ASSERT_EQ(ints->sizeAt(0), 2);
  ASSERT_EQ(ints->mapKeys()->asFlatVector<int32_t>()->valueAt(0), 1);
  ASSERT_EQ(ints->mapValues()->asFlatVector<StringView>()->valueAt(0).str(), "last");
  ASSERT_EQ(ints->mapKeys()->asFlatVector<int32_t>()->valueAt(1), -2);

  auto bools = std::dynamic_pointer_cast<MapVector>(row->childAt(1));
  ASSERT_EQ(bools->sizeAt(0), 2);
  ASSERT_TRUE(bools->mapKeys()->asFlatVector<bool>()->valueAt(0));
  ASSERT_EQ(bools->mapValues()->asFlatVector<int32_t>()->valueAt(1), 2);

  auto decimals = std::dynamic_pointer_cast<MapVector>(row->childAt(2));
  ASSERT_EQ(decimals->sizeAt(0), 1);
  ASSERT_EQ(decimals->mapKeys()->asFlatVector<int128_t>()->valueAt(0), 1000000);
  ASSERT_EQ(decimals->mapValues()->asFlatVector<int32_t>()->valueAt(0), 4);

  auto dates = std::dynamic_pointer_cast<MapVector>(row->childAt(3));
  ASSERT_EQ(dates->sizeAt(0), 1);
  ASSERT_EQ(
      dates->mapKeys()->asFlatVector<int32_t>()->valueAt(0),
      util::fromDateString("2025-09-23", util::ParseMode::kPrestoCast).value());

  EXPECT_THROW(
      deserializer.deserialize(R"({"intMap":{"2147483648":"bad"}})", 0, vector),
      std::exception);
}

TEST_F(KafkaConnectorTest, testKafkaSourceNext) {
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

TEST_F(KafkaConnectorTest, testKafkaSourceSkipsMalformedJson) {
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
  sendMessageToKafka(R"({"event_type":2,"bid":{"auction":10}})");
  auto future = facebook::velox::ContinueFuture{folly::Unit{}};
  auto result = kafkaDataSource->next(0, future);
  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(result.value()->size(), 2);
  ASSERT_EQ(result.value()->childAt(0)->asFlatVector<int32_t>()->valueAt(0), 1);
  ASSERT_EQ(result.value()->childAt(0)->asFlatVector<int32_t>()->valueAt(1), 2);
  ASSERT_EQ(
      kafkaDataSource->runtimeStats().at("deserializeFailed").value, 1);
}

TEST_F(KafkaConnectorTest, testKafkaSourceAllMalformedJsonReturnsEmpty) {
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

  sendMessageToKafka(R"({"event_type":1,"bid":{"auction":"bad"}})");
  sendMessageToKafka(R"({"event_type":2,"bid":{"auction":"also-bad"}})");
  auto future = facebook::velox::ContinueFuture{folly::Unit{}};
  auto result = kafkaDataSource->next(0, future);
  // Consumed and skipped; do not block as if no data arrived.
  ASSERT_TRUE(result.has_value());
  ASSERT_NE(result.value(), nullptr);
  ASSERT_EQ(result.value()->size(), 0);
  ASSERT_EQ(
      kafkaDataSource->runtimeStats().at("deserializeFailed").value, 2);
}

TEST_F(KafkaConnectorTest, testSnapshotStateRecordsSplitOffset) {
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

TEST_F(KafkaConnectorTest, testSnapshotStateRecordsNextOffset) {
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

TEST_F(KafkaConnectorTest, testRestoreStateOverridesSplitOffset) {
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

TEST_F(KafkaConnectorTest, testCommitSkipsUnchangedOffsets) {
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

TEST_F(KafkaConnectorTest, testCheckpointAbortDoesNotCommitOffsets) {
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

TEST_F(KafkaConnectorTest, testRestoreStateIgnoresOtherPlanOrGroup) {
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
    KafkaConnectorTest,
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

TEST_F(KafkaConnectorTest, testRestoreStateSnapshotsOnlySplitPartitions) {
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

TEST_F(KafkaConnectorTest, testRestoreStateIgnoresMalformedRecords) {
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

int main(int argc, char* argv[]) {
  testing::InitGoogleTest(&argc, argv);
  folly::Init init(&argc, &argv, false);
  gflags::ParseCommandLineFlags(&argc, &argv, true); // Parse gflags
  return RUN_ALL_TESTS();
}
