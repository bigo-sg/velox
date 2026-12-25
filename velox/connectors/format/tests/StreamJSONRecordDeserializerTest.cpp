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

#include "velox/connectors/format/StreamJSONRecordDeserializer.h"
#include <gtest/gtest.h>
#include <limits>
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/memory/Memory.h"
#include "velox/type/TimestampConversion.h"

namespace facebook::velox::connector::format::test {

class StreamJSONRecordDeserializerTest : public testing::Test {
 protected:
  memory::MemoryManager memoryManager_;
  const std::shared_ptr<memory::MemoryPool> pool_ =
      memoryManager_.addLeafPool();
};

TEST_F(StreamJSONRecordDeserializerTest, testDeserializeFlinkHiveTypes) {
  auto nestedRow =
      ROW({"id", "name", "score", "ts"},
          {BIGINT(), VARCHAR(), DOUBLE(), TIMESTAMP()});
  auto arrayRow = ROW({"a", "b"}, {INTEGER(), VARCHAR()});
  auto type =
      ROW({"flag",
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
  StreamJSONRecordDeserializer deserializer(type, pool_.get());
  VectorPtr vector = RowVector::createEmpty(type, pool_.get());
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
  ASSERT_EQ(
      row->childAt(8)->asFlatVector<StringView>()->valueAt(0).str(), "hello");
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
  ASSERT_DOUBLE_EQ(
      nested->childAt(2)->asFlatVector<double>()->valueAt(0), 99.9);
  ASSERT_TRUE(nested->isNullAt(1));

  auto rows = std::dynamic_pointer_cast<ArrayVector>(row->childAt(16));
  ASSERT_EQ(rows->sizeAt(0), 3);
  ASSERT_EQ(rows->sizeAt(1), 0);
  auto elements = std::dynamic_pointer_cast<RowVector>(rows->elements());
  ASSERT_EQ(elements->childAt(0)->asFlatVector<int32_t>()->valueAt(0), 1);
  ASSERT_TRUE(elements->isNullAt(1));
  ASSERT_EQ(
      elements->childAt(1)->asFlatVector<StringView>()->valueAt(2).str(), "y");
}

TEST_F(StreamJSONRecordDeserializerTest, testHugeInt) {
  const auto type = ROW({"huge"}, {HUGEINT()});
  StreamJSONRecordDeserializer deserializer(type, pool_.get());
  VectorPtr vector = RowVector::createEmpty(type, pool_.get());
  vector->resize(3);

  ASSERT_TRUE(
      deserializer.deserialize(R"({"huge":9223372036854775807})", 0, vector));
  ASSERT_TRUE(
      deserializer.deserialize(R"({"huge":-9223372036854775808})", 1, vector));
  ASSERT_TRUE(deserializer.deserialize(R"({"huge":null})", 2, vector));

  const auto* values =
      vector->as<RowVector>()->childAt(0)->asFlatVector<int128_t>();
  EXPECT_EQ(values->valueAt(0), std::numeric_limits<int64_t>::max());
  EXPECT_EQ(values->valueAt(1), std::numeric_limits<int64_t>::min());
  EXPECT_TRUE(values->isNullAt(2));
}

TEST_F(StreamJSONRecordDeserializerTest, testDecimalWithJsonWhitespace) {
  auto type = ROW({"decimalValue"}, {DECIMAL(20, 6)});
  StreamJSONRecordDeserializer deserializer(type, pool_.get());
  VectorPtr vector = RowVector::createEmpty(type, pool_.get());
  vector->resize(1);

  deserializer.deserialize(R"({"decimalValue":123.45  })", 0, vector);
  auto row = std::dynamic_pointer_cast<RowVector>(vector);
  ASSERT_EQ(row->childAt(0)->asFlatVector<int128_t>()->valueAt(0), 123450000);
}

TEST_F(StreamJSONRecordDeserializerTest, skipsEmptyPayloads) {
  const auto type = ROW({"v"}, {INTEGER()});
  StreamJSONRecordDeserializer strict(type, pool_.get());
  StreamJSONRecordDeserializer ignoring(type, pool_.get(), true);
  auto output = BaseVector::create(type, 1, pool_.get());

  EXPECT_FALSE(strict.deserialize("", 0, output));
  EXPECT_FALSE(ignoring.deserialize("", 0, output));
  EXPECT_EQ(ignoring.getDeserializeFailed(), 0);

  VELOX_ASSERT_THROW(
      strict.deserialize(" \t\r\n", 0, output), "Failed to deserialize JSON");
  EXPECT_FALSE(ignoring.deserialize(" \t\r\n", 0, output));
  EXPECT_EQ(ignoring.getDeserializeFailed(), 1);
  EXPECT_TRUE(strict.deserialize(" \t{\"v\":7}\n", 0, output));
  EXPECT_TRUE(ignoring.deserialize(" \t{\"v\":7}\n", 0, output));
}

TEST_F(StreamJSONRecordDeserializerTest, acceptsRawControlsInStrings) {
  const auto type = ROW({"v"}, {VARCHAR()});
  StreamJSONRecordDeserializer strict(type, pool_.get());
  StreamJSONRecordDeserializer ignoring(type, pool_.get(), true);
  auto output = BaseVector::create(type, 1, pool_.get());
  const auto* values =
      output->as<RowVector>()->childAt(0)->asFlatVector<StringView>();
  const std::string text("a\tb\nc\0d", 7);

  for (auto* deserializer : {&strict, &ignoring}) {
    ASSERT_TRUE(deserializer->deserialize(
        "{\"v\":\"" + text + R"(\t\"\\tail"})", 0, output));
    EXPECT_EQ(values->valueAt(0).str(), text + "\t\"\\tail");
    ASSERT_TRUE(deserializer->deserialize(
        "{\"v\":\"ok\",\"skipped\":[{\"value\":\"" + text + "\"}]}",
        0,
        output));
    EXPECT_EQ(values->valueAt(0).str(), "ok");
  }
  EXPECT_EQ(ignoring.getDeserializeFailed(), 0);

  for (const auto* malformed :
       {"{\"v\":\"ok\",\"skipped\":\"a\t\\q\"}", "{\"v\":\x01\"a\tb\"}"}) {
    VELOX_ASSERT_THROW(
        strict.deserialize(malformed, 0, output), "Failed to deserialize JSON");
    EXPECT_FALSE(ignoring.deserialize(malformed, 0, output));
  }
  EXPECT_EQ(ignoring.getDeserializeFailed(), 2);
}

TEST_F(StreamJSONRecordDeserializerTest, preservesSqlTimestampNanoseconds) {
  const auto type = ROW({"v", "nested"}, {TIMESTAMP(), ARRAY(TIMESTAMP())});
  StreamJSONRecordDeserializer strict(type, pool_.get());
  StreamJSONRecordDeserializer ignoring(type, pool_.get(), true);
  auto output = BaseVector::create(type, 1, pool_.get());

  for (auto* deserializer : {&strict, &ignoring}) {
    output->prepareForReuse();
    output->resize(1);
    ASSERT_TRUE(deserializer->deserialize(
        R"({"v":"1990-10-14 12:12:43.123456789","nested":["1969-12-31 23:59:59.000000001","1970-01-01 00:00:00.1"]})",
        0,
        output));
    const auto* row = output->as<RowVector>();
    const auto timestamp =
        row->childAt(0)->asFlatVector<Timestamp>()->valueAt(0);
    const auto seconds = util::fromTimestampString(
        "1990-10-14 12:12:43", util::TimestampParseMode::kLegacyCast);
    ASSERT_TRUE(seconds.hasValue());
    EXPECT_EQ(timestamp, Timestamp(seconds.value().getSeconds(), 123456789));
    const auto* array = row->childAt(1)->as<ArrayVector>();
    const auto* elements = array->elements()->asFlatVector<Timestamp>();
    EXPECT_EQ(elements->valueAt(0), Timestamp(-1, 1));
    EXPECT_EQ(elements->valueAt(1), Timestamp(0, 100000000));
  }
}

TEST_F(StreamJSONRecordDeserializerTest, validatesEntireRecord) {
  const auto type =
      ROW({"a", "items", "values", "decimal", "flag", "text"},
          {INTEGER(),
           ARRAY(INTEGER()),
           MAP(VARCHAR(), INTEGER()),
           DECIMAL(30, 0),
           BOOLEAN(),
           VARCHAR()});
  StreamJSONRecordDeserializer strict(type, pool_.get());
  StreamJSONRecordDeserializer ignoring(type, pool_.get(), true);
  VectorPtr vector = RowVector::createEmpty(type, pool_.get());
  vector->resize(1);

  for (const std::string message :
       {R"({"a":nullX})",
        R"({"flag":nullX})",
        R"({"text":nullX})",
        R"({"items":[nullX]})",
        R"({"values":{"k":nullX}})",
        R"({"a":1,"extra":truX})",
        R"({"extra":{"nested":[0,{"invalid":"\q"}]}})",
        R"({"extra":[01]})",
        R"({"extra":[1e+]})",
        R"({"decimal":01})",
        R"({"a":{"x":[truX]}})",
        R"({"items":["bad",truX]})",
        R"({"a":"\q"})",
        R"({"text":"\q"})",
        R"({"values":{"k":{"invalid":truX}}})",
        R"({"a":1} {"a":2})"}) {
    SCOPED_TRACE(message);
    std::vector<vector_size_t> invalidRows;
    VELOX_ASSERT_THROW(
        strict.deserialize(message, 0, vector, invalidRows),
        "Failed to deserialize JSON");
    ASSERT_TRUE(invalidRows.empty());
    const auto failures = ignoring.getDeserializeFailed();
    ignoring.deserialize(message, 0, vector, invalidRows);
    ASSERT_EQ(invalidRows, std::vector<vector_size_t>{0});
    ASSERT_EQ(ignoring.getDeserializeFailed(), failures + 1);
  }
  ASSERT_EQ(strict.getDeserializeFailed(), 0);

  const std::string valid =
      R"({"a":null,"items":[null],"values":{"k":null},)"
      R"("extra":{"nested":[true,false,null,1e99999,"text",-0.25E-2]},)"
      R"("decimal":123456789012345678901,"flag":null,"text":null}  )";
  for (auto* deserializer : {&strict, &ignoring}) {
    const auto failures = deserializer->getDeserializeFailed();
    ASSERT_TRUE(deserializer->deserialize(valid, 0, vector));
    ASSERT_EQ(deserializer->getDeserializeFailed(), failures);
    const auto* row = vector->as<RowVector>();
    EXPECT_TRUE(row->childAt(0)->isNullAt(0));
    EXPECT_EQ(
        row->childAt(3)->asFlatVector<int128_t>()->valueAt(0),
        static_cast<int128_t>(1234567890123456789LL) * 100 + 1);
    EXPECT_TRUE(row->childAt(4)->isNullAt(0));
    EXPECT_TRUE(row->childAt(5)->isNullAt(0));
  }
}

TEST_F(StreamJSONRecordDeserializerTest, handlesDecimalConversionErrors) {
  const auto type =
      ROW({"decimal", "longKeys", "shortKeys"},
          {DECIMAL(38, 0),
           MAP(DECIMAL(38, 0), INTEGER()),
           MAP(DECIMAL(10, 2), INTEGER())});
  StreamJSONRecordDeserializer strict(type, pool_.get());
  StreamJSONRecordDeserializer ignoring(type, pool_.get(), true);
  VectorPtr vector = RowVector::createEmpty(type, pool_.get());
  vector->resize(1);

  const auto invalidMessages = std::vector<std::pair<std::string, int>>{
      {R"({"decimal":1e2147483648})", 0},
      {R"({"decimal":"1e-2147483649"})", 0},
      {R"({"decimal":1e-2147483648})", 0},
      {R"({"longKeys":{"2":7,"1e2147483648":8},"decimal":3})", 1},
      {R"({"shortKeys":{"1e":8}})", 2},
      {R"({"shortKeys":{"123456789.)" + std::string(247, '1') + R"(":8}})", 2},
      {R"({"shortKeys":{"99999999.995":8}})", 2},
  };
  const auto* row = vector->as<RowVector>();
  for (const auto& [message, nullColumn] : invalidMessages) {
    SCOPED_TRACE(message);
    std::vector<vector_size_t> invalidRows;
    VELOX_ASSERT_THROW(
        strict.deserialize(message, 0, vector, invalidRows),
        "Failed to deserialize JSON");
    ASSERT_TRUE(invalidRows.empty());
    row->childAt(nullColumn)->setNull(0, false);
    ignoring.deserialize(message, 0, vector, invalidRows);
    ASSERT_TRUE(invalidRows.empty());
    EXPECT_TRUE(row->childAt(nullColumn)->isNullAt(0));
    if (nullColumn == 1) {
      EXPECT_EQ(row->childAt(0)->asFlatVector<int128_t>()->valueAt(0), 3);
    }
  }
  EXPECT_EQ(strict.getDeserializeFailed(), 0);
  EXPECT_EQ(ignoring.getDeserializeFailed(), 0);

  ASSERT_FALSE(
      ignoring.deserialize(R"({"longKeys":{"bad":1,"2":truX}})", 0, vector));

  ASSERT_TRUE(ignoring.deserialize(
      R"({"decimal":1e2,"longKeys":{"2e1":7},)"
      R"("shortKeys":{"1.25e+1":8,"-1.255":9,"1.2e-10":10}})",
      0,
      vector));
  EXPECT_EQ(row->childAt(0)->asFlatVector<int128_t>()->valueAt(0), 100);
  const auto* longKeys = row->childAt(1)->as<MapVector>();
  ASSERT_EQ(longKeys->sizeAt(0), 1);
  EXPECT_EQ(
      longKeys->mapKeys()->asFlatVector<int128_t>()->valueAt(
          longKeys->offsetAt(0)),
      20);
  const auto* shortKeys = row->childAt(2)->as<MapVector>();
  ASSERT_EQ(shortKeys->sizeAt(0), 3);
  const auto* keys = shortKeys->mapKeys()->asFlatVector<int64_t>();
  const auto offset = shortKeys->offsetAt(0);
  EXPECT_EQ(keys->valueAt(offset), 1250);
  EXPECT_EQ(keys->valueAt(offset + 1), -126);
  EXPECT_EQ(keys->valueAt(offset + 2), 0);
  EXPECT_EQ(ignoring.getDeserializeFailed(), 1);
}

TEST_F(StreamJSONRecordDeserializerTest, coercesFlinkPrimitiveStrings) {
  const auto type = ROW(
      {"flag", "tiny", "small", "integer", "big", "real", "double", "items"},
      {BOOLEAN(),
       TINYINT(),
       SMALLINT(),
       INTEGER(),
       BIGINT(),
       REAL(),
       DOUBLE(),
       ARRAY(INTEGER())});
  StreamJSONRecordDeserializer strict(type, pool_.get());
  StreamJSONRecordDeserializer ignoring(type, pool_.get(), true);
  VectorPtr vector = RowVector::createEmpty(type, pool_.get());
  vector->resize(1);
  const auto* row = vector->as<RowVector>();

  const std::string valid =
      R"({"flag":" TrUE\t","tiny":"+127","small":"-32768",)"
      R"("integer":" 2147483647 ","big":"-9223372036854775808",)"
      R"("real":"0x1.4p2f","double":" 1.5 ","items":["5",null,6]})";
  for (auto* deserializer : {&strict, &ignoring}) {
    ASSERT_TRUE(deserializer->deserialize(valid, 0, vector));
    EXPECT_TRUE(row->childAt(0)->asFlatVector<bool>()->valueAt(0));
    EXPECT_EQ(row->childAt(1)->asFlatVector<int8_t>()->valueAt(0), 127);
    EXPECT_EQ(row->childAt(2)->asFlatVector<int16_t>()->valueAt(0), -32768);
    EXPECT_EQ(
        row->childAt(3)->asFlatVector<int32_t>()->valueAt(0),
        std::numeric_limits<int32_t>::max());
    EXPECT_EQ(
        row->childAt(4)->asFlatVector<int64_t>()->valueAt(0),
        std::numeric_limits<int64_t>::min());
    EXPECT_EQ(row->childAt(5)->asFlatVector<float>()->valueAt(0), 5.0f);
    EXPECT_EQ(row->childAt(6)->asFlatVector<double>()->valueAt(0), 1.5);
    const auto* items = row->childAt(7)->as<ArrayVector>();
    ASSERT_EQ(items->sizeAt(0), 3);
    const auto offset = items->offsetAt(0);
    const auto* values = items->elements()->asFlatVector<int32_t>();
    EXPECT_EQ(values->valueAt(offset), 5);
    EXPECT_TRUE(values->isNullAt(offset + 1));
    EXPECT_EQ(values->valueAt(offset + 2), 6);
  }

  ASSERT_TRUE(strict.deserialize(
      R"({"flag":"bad","real":"1e100","double":1e400,"integer":null})",
      0,
      vector));
  EXPECT_FALSE(row->childAt(0)->isNullAt(0));
  EXPECT_FALSE(row->childAt(0)->asFlatVector<bool>()->valueAt(0));
  EXPECT_TRUE(row->childAt(3)->isNullAt(0));
  EXPECT_EQ(
      row->childAt(5)->asFlatVector<float>()->valueAt(0),
      std::numeric_limits<float>::infinity());
  EXPECT_EQ(
      row->childAt(6)->asFlatVector<double>()->valueAt(0),
      std::numeric_limits<double>::infinity());

  for (const std::string message :
       {R"({"tiny":"128","flag":true})",
        R"({"small":"-32769","flag":true})",
        R"({"integer":"1.5","flag":true})",
        R"({"big":"9223372036854775808","flag":true})",
        R"({"real":"1e+","flag":true})",
        R"({"double":"invalid","flag":true})"}) {
    SCOPED_TRACE(message);
    VELOX_ASSERT_THROW(
        strict.deserialize(message, 0, vector), "Failed to deserialize JSON");
    ASSERT_TRUE(ignoring.deserialize(message, 0, vector));
    EXPECT_TRUE(row->childAt(0)->asFlatVector<bool>()->valueAt(0));
    for (const auto column : {1, 2, 3, 4, 5, 6}) {
      EXPECT_TRUE(row->childAt(column)->isNullAt(0));
    }
  }
  EXPECT_EQ(ignoring.getDeserializeFailed(), 0);
}

TEST_F(StreamJSONRecordDeserializerTest, usesFlinkDateAndDecimalConversions) {
  const auto type = ROW(
      {"date", "decimal", "rounded"}, {DATE(), DECIMAL(4, 2), DECIMAL(2, 0)});
  StreamJSONRecordDeserializer strict(type, pool_.get());
  StreamJSONRecordDeserializer ignoring(type, pool_.get(), true);
  VectorPtr vector = RowVector::createEmpty(type, pool_.get());
  vector->resize(1);
  const auto* row = vector->as<RowVector>();

  for (auto* deserializer : {&strict, &ignoring}) {
    ASSERT_TRUE(deserializer->deserialize(
        R"({"date":"2024-02-29","decimal":" 1.23 ","rounded":123})",
        0,
        vector));
    EXPECT_EQ(row->childAt(0)->asFlatVector<int32_t>()->valueAt(0), 19782);
    EXPECT_EQ(row->childAt(1)->asFlatVector<int64_t>()->valueAt(0), 123);
    EXPECT_TRUE(row->childAt(2)->isNullAt(0));
    ASSERT_TRUE(deserializer->deserialize(
        R"({"date":null,"decimal":null,"rounded":"99.5"})", 0, vector));
    EXPECT_TRUE(row->childAt(0)->isNullAt(0));
    EXPECT_TRUE(row->childAt(1)->isNullAt(0));
    EXPECT_TRUE(row->childAt(2)->isNullAt(0));
    ASSERT_TRUE(deserializer->deserialize(
        R"({"date":"1970-01-01","rounded":"-99.49"})", 0, vector));
    EXPECT_EQ(row->childAt(0)->asFlatVector<int32_t>()->valueAt(0), 0);
    EXPECT_EQ(row->childAt(2)->asFlatVector<int64_t>()->valueAt(0), -99);
    ASSERT_TRUE(deserializer->deserialize(
        R"({"date":"+999999999-01-01","decimal":"1.00","rounded":5})",
        0,
        vector));
    EXPECT_EQ(row->childAt(0)->asFlatVector<int32_t>()->valueAt(0), 169559947);
    EXPECT_EQ(row->childAt(1)->asFlatVector<int64_t>()->valueAt(0), 100);
    EXPECT_EQ(row->childAt(2)->asFlatVector<int64_t>()->valueAt(0), 5);
  }

  for (const std::string message :
       {R"({"date":"2025-9-3","rounded":5})",
        R"({"date":"2025-02-29","rounded":5})",
        R"({"date":" 2025-09-03 ","rounded":5})",
        R"({"decimal":" not-a-number ","rounded":5})"}) {
    SCOPED_TRACE(message);
    VELOX_ASSERT_THROW(
        strict.deserialize(message, 0, vector), "Failed to deserialize JSON");
    ASSERT_TRUE(ignoring.deserialize(message, 0, vector));
    EXPECT_TRUE(row->childAt(0)->isNullAt(0));
    EXPECT_TRUE(row->childAt(1)->isNullAt(0));
    EXPECT_EQ(row->childAt(2)->asFlatVector<int64_t>()->valueAt(0), 5);
  }
  EXPECT_EQ(ignoring.getDeserializeFailed(), 0);
}

TEST_F(StreamJSONRecordDeserializerTest, coercesJsonTokensToFlinkBoolean) {
  const auto type = ROW({"v"}, {BOOLEAN()});
  StreamJSONRecordDeserializer strict(type, pool_.get());
  StreamJSONRecordDeserializer ignoring(type, pool_.get(), true);
  VectorPtr vector = RowVector::createEmpty(type, pool_.get());
  vector->resize(1);

  const auto expectBool = [&](const char* json, bool expected) {
    for (auto* deserializer : {&strict, &ignoring}) {
      SCOPED_TRACE(json);
      ASSERT_TRUE(deserializer->deserialize(json, 0, vector));
      const auto* row = vector->as<RowVector>();
      ASSERT_FALSE(row->childAt(0)->isNullAt(0));
      EXPECT_EQ(row->childAt(0)->asFlatVector<bool>()->valueAt(0), expected);
    }
  };

  expectBool(R"({"v":true})", true);
  expectBool(R"({"v":false})", false);
  expectBool(R"({"v":1})", false);
  expectBool(R"({"v":0})", false);
  expectBool(R"({"v":"true"})", true);
  expectBool(R"({"v":" TrUE\t"})", true);
  expectBool(R"({"v":"trueA"})", false);
  expectBool(R"({"v":"bad"})", false);
  expectBool(R"({"v":[true,{"nested":1}],"tail":7})", false);
  expectBool(R"({"v":{"nested":[false,null]},"tail":7})", false);

  const char* malformedContainers[] = {
      R"({"v":[truX],"tail":7})",
      R"({"v":{"nested":[false,truX]},"tail":7})",
      R"({"v":{"bad" 1},"tail":7})"};
  for (const auto* json : malformedContainers) {
    SCOPED_TRACE(json);
    VELOX_ASSERT_THROW(
        strict.deserialize(json, 0, vector), "Failed to deserialize JSON");
    const auto failures = ignoring.getDeserializeFailed();
    EXPECT_FALSE(ignoring.deserialize(json, 0, vector));
    EXPECT_EQ(ignoring.getDeserializeFailed(), failures + 1);
  }
}

TEST_F(StreamJSONRecordDeserializerTest, coercesJsonValuesToFlinkVarchar) {
  const auto type = ROW({"v"}, {VARCHAR()});
  StreamJSONRecordDeserializer strict(type, pool_.get());
  StreamJSONRecordDeserializer ignoring(type, pool_.get(), true);
  VectorPtr vector = RowVector::createEmpty(type, pool_.get());
  vector->resize(1);

  const auto expectVarchar = [&](const char* json, const char* expected) {
    for (auto* deserializer : {&strict, &ignoring}) {
      SCOPED_TRACE(json);
      ASSERT_TRUE(deserializer->deserialize(json, 0, vector));
      const auto* row = vector->as<RowVector>();
      ASSERT_FALSE(row->childAt(0)->isNullAt(0));
      const auto got = row->childAt(0)->asFlatVector<StringView>()->valueAt(0);
      EXPECT_EQ(std::string(got.data(), got.size()), expected);
    }
  };

  expectVarchar(R"({"v":true})", "true");
  expectVarchar(R"({"v":123.234})", "123.234");
  expectVarchar(R"({"v":1234567})", "1234567");
  expectVarchar(R"({"v":"string field"})", "string field");
  expectVarchar(R"({"v":"[truX]","tail":7})", "[truX]");
  expectVarchar(
      R"({"v":["array data1","array data2",123,234.345]})",
      R"(["array data1","array data2",123,234.345])");
  expectVarchar(
      R"({"v":{"k1":123,"k2":234.234,"k3":"string data"}})",
      R"({"k1":123,"k2":234.234,"k3":"string data"})");
  expectVarchar(
      R"({"v":[ 1, { "s": "]}" }, 2 ], "tail":7})", R"([1,{"s":"]}"},2])");
  expectVarchar(
      R"({"v":{ "items" : [0, 1], "x" : "}" }  })",
      R"({"items":[0,1],"x":"}"})");
  expectVarchar(
      R"({"v":{ "key\u0031" : "\u0061  b\t\"\\", "key1" : -0,
                "key1" : 1.20e+8, "nested" : [ [ ], {"x": true} ] }})",
      R"({"key1":1.2E8,"nested":[[],{"x":true}]})");
  expectVarchar("{\"v\": [ \t\r\n  ]}", "[]");

  expectVarchar(
      R"({"v":{"\u0061":"\u0062","n":[-0,1e1,1e400,184467440737095516160]}})",
      R"({"a":"b","n":[0,10.0,"Infinity",184467440737095516160]})");

  expectVarchar(
      R"({"v":{"x":12345678.0,"y":[-12345678.0,0.000123456789,9999999.0,10000000.0,0.001,0.000999]}})",
      R"({"x":1.2345678E7,"y":[-1.2345678E7,1.23456789E-4,9999999.0,1.0E7,0.001,9.99E-4]})");

  const char* malformedContainers[] = {
      R"({"v":[truX],"tail":7})",
      R"({"v":{"nested":[false,truX]},"tail":7})",
      R"({"v":{"bad" 1},"tail":7})"};
  for (const auto* json : malformedContainers) {
    SCOPED_TRACE(json);
    VELOX_ASSERT_THROW(
        strict.deserialize(json, 0, vector), "Failed to deserialize JSON");
    const auto failures = ignoring.getDeserializeFailed();
    EXPECT_FALSE(ignoring.deserialize(json, 0, vector));
    EXPECT_EQ(ignoring.getDeserializeFailed(), failures + 1);
  }

  for (auto* deserializer : {&strict, &ignoring}) {
    ASSERT_TRUE(deserializer->deserialize(R"({"v":null})", 0, vector));
    EXPECT_TRUE(vector->as<RowVector>()->childAt(0)->isNullAt(0));
  }
}

TEST_F(
    StreamJSONRecordDeserializerTest,
    preservesDuplicateKeyOrderInWideObjects) {
  const auto type = ROW({"v", "tail"}, {VARCHAR(), INTEGER()});
  StreamJSONRecordDeserializer deserializer(type, pool_.get());
  auto output = BaseVector::create(type, 1, pool_.get());
  const auto message =
      R"({"v":[{"a":0,"b":1,"c":2,"d":3,"e":4,"f":5,"g":6,"h":7,"i":8,"j":9,"\u0061":{"x":0,"x":1},"i":null},{"x":0,"x":1,"y":2}],"tail":7})";
  ASSERT_TRUE(deserializer.deserialize(message, 0, output));
  const auto* row = output->as<RowVector>();
  EXPECT_EQ(
      row->childAt(0)->asFlatVector<StringView>()->valueAt(0).str(),
      R"([{"a":{"x":1},"b":1,"c":2,"d":3,"e":4,"f":5,"g":6,"h":7,"i":null,"j":9},{"x":1,"y":2}])");
  EXPECT_EQ(row->childAt(1)->asFlatVector<int32_t>()->valueAt(0), 7);
}

TEST_F(StreamJSONRecordDeserializerTest, usesSchemaDecimalModeForJsonVarchar) {
  const auto type =
      ROW({"v", "decimal", "nested"},
          {VARCHAR(), DECIMAL(20, 5), ARRAY(VARCHAR())});
  const auto nestedDecimalType =
      ROW({"v", "decimal", "nested"},
          {VARCHAR(), ARRAY(ROW({"d"}, {DECIMAL(20, 5)})), ARRAY(VARCHAR())});
  for (const auto& schema : {type, nestedDecimalType}) {
    auto output = BaseVector::create(schema, 1, pool_.get());
    for (const bool ignoreParseErrors : {false, true}) {
      StreamJSONRecordDeserializer deserializer(
          schema, pool_.get(), ignoreParseErrors);
      output->prepareForReuse();
      output->resize(1);
      ASSERT_TRUE(deserializer.deserialize(
          R"({"v":{"n":[12345678.0,0.123456789012345678901234567890,100.00,0.0000010,0.00000010,-0.000,1e400]},"nested":[{"x":-1.2345678901234567890123450e50}]})",
          0,
          output));
      const auto* row = output->as<RowVector>();
      EXPECT_EQ(
          row->childAt(0)->asFlatVector<StringView>()->valueAt(0).str(),
          R"({"n":[12345678,0.12345678901234567890123456789,1E+2,0.000001,1E-7,0,"Infinity"]})");
      const auto* array = row->childAt(2)->as<ArrayVector>();
      EXPECT_EQ(
          array->elements()->asFlatVector<StringView>()->valueAt(0).str(),
          R"({"x":-1.234567890123456789012345E+50})");
    }
  }

  auto output = BaseVector::create(type, 1, pool_.get());
  StreamJSONRecordDeserializer ignoring(type, pool_.get(), true);
  ASSERT_TRUE(
      ignoring.deserialize(R"({"v":[1e-2147483648],"decimal":1})", 0, output));
  EXPECT_TRUE(output->as<RowVector>()->childAt(0)->isNullAt(0));
  EXPECT_EQ(ignoring.getDeserializeFailed(), 0);
  EXPECT_FALSE(
      ignoring.deserialize(R"({"v":[1e-2147483648,truX]})", 0, output));
  EXPECT_EQ(ignoring.getDeserializeFailed(), 1);
}

TEST_F(StreamJSONRecordDeserializerTest, compactsContainerTextInVarcharArray) {
  const auto type = ROW({"v"}, {ARRAY(VARCHAR())});
  StreamJSONRecordDeserializer deserializer(type, pool_.get());
  VectorPtr vector = RowVector::createEmpty(type, pool_.get());
  vector->resize(1);

  ASSERT_TRUE(deserializer.deserialize(
      R"({"v":[{ "x": "first long value" },[ 2, 3 ],"text",[ 4 ],{ "y": "second long value" }]})",
      0,
      vector));
  const auto* array = vector->as<RowVector>()->childAt(0)->as<ArrayVector>();
  const auto* values = array->elements()->asFlatVector<StringView>();
  const auto offset = array->offsetAt(0);
  ASSERT_EQ(array->sizeAt(0), 5);
  EXPECT_EQ(values->valueAt(offset).str(), R"({"x":"first long value"})");
  EXPECT_EQ(values->valueAt(offset + 1).str(), "[2,3]");
  EXPECT_EQ(values->valueAt(offset + 2).str(), "text");
  EXPECT_EQ(values->valueAt(offset + 3).str(), "[4]");
  EXPECT_EQ(values->valueAt(offset + 4).str(), R"({"y":"second long value"})");
}

TEST_F(
    StreamJSONRecordDeserializerTest,
    narrowsJsonFractionalNumbersToIntegral) {
  const auto intType = ROW({"v"}, {INTEGER()});
  StreamJSONRecordDeserializer strict(intType, pool_.get());
  StreamJSONRecordDeserializer ignoring(intType, pool_.get(), true);
  VectorPtr vector = RowVector::createEmpty(intType, pool_.get());
  vector->resize(1);

  for (auto* deserializer : {&strict, &ignoring}) {
    ASSERT_TRUE(deserializer->deserialize(R"({"v":112.013})", 0, vector));
    EXPECT_EQ(
        vector->as<RowVector>()->childAt(0)->asFlatVector<int32_t>()->valueAt(
            0),
        112);
  }

  const auto bigType = ROW({"v"}, {BIGINT()});
  StreamJSONRecordDeserializer strictBig(bigType, pool_.get());
  VectorPtr bigVector = RowVector::createEmpty(bigType, pool_.get());
  bigVector->resize(1);
  ASSERT_TRUE(strictBig.deserialize(R"({"v":112.013})", 0, bigVector));
  EXPECT_EQ(
      bigVector->as<RowVector>()->childAt(0)->asFlatVector<int64_t>()->valueAt(
          0),
      112);

  ASSERT_TRUE(ignoring.deserialize(R"({"v":11211111111.013})", 0, vector));
  EXPECT_TRUE(vector->as<RowVector>()->childAt(0)->isNullAt(0));

  const auto arrayType = ROW({"items"}, {ARRAY(INTEGER())});
  StreamJSONRecordDeserializer strictArr(arrayType, pool_.get());
  VectorPtr arrVec = RowVector::createEmpty(arrayType, pool_.get());
  arrVec->resize(1);
  ASSERT_TRUE(strictArr.deserialize(R"({"items":[1.5,-2.9]})", 0, arrVec));
  const auto* items = arrVec->as<RowVector>()->childAt(0)->as<ArrayVector>();
  const auto offset = items->offsetAt(0);
  const auto* values = items->elements()->asFlatVector<int32_t>();
  EXPECT_EQ(values->valueAt(offset), 1);
  EXPECT_EQ(values->valueAt(offset + 1), -2);
}

TEST_F(StreamJSONRecordDeserializerTest, convertsBigIntByJsonTokenType) {
  const auto type = ROW({"v", "tail"}, {BIGINT(), INTEGER()});
  StreamJSONRecordDeserializer strict(type, pool_.get());
  StreamJSONRecordDeserializer ignoring(type, pool_.get(), true);
  VectorPtr vector = RowVector::createEmpty(type, pool_.get());
  vector->resize(1);
  const auto* row = vector->as<RowVector>();
  const auto* values = row->childAt(0)->asFlatVector<int64_t>();
  const auto* tail = row->childAt(1)->asFlatVector<int32_t>();

  using Limits = std::numeric_limits<int64_t>;
  const std::pair<const char*, int64_t> validNumbers[] = {
      {"9223372036854775807", Limits::max()},
      {"-9223372036854775808", Limits::min()},
      {"9223372036854775807.1", Limits::max()},
      {"-9223372036854775808.1", Limits::min()},
      {"9.223372036854775808e18", Limits::max()},
      {"-9.223372036854775808e18", Limits::min()},
      {"9007199254740993", 9007199254740993LL},
      {"9007199254740993.9", 9007199254740994LL},
      {"9007199254740993.0", 9007199254740992LL},
      {"9007199254740993.0000000000000001", 9007199254740994LL},
      {"9223372036854776832.0", Limits::max()},
      {"-1.234e+2", -123},
      {"-1e-400", 0},
      {"1e0000000000000000000002", 100},
      {"0e99999999999999999999999", 0}};
  for (const auto& [number, expected] : validNumbers) {
    SCOPED_TRACE(number);
    const auto message = fmt::format(R"({{"v":{},"tail":7}})", number);
    for (auto* deserializer : {&strict, &ignoring}) {
      ASSERT_TRUE(deserializer->deserialize(message, 0, vector));
      ASSERT_FALSE(values->isNullAt(0));
      EXPECT_EQ(values->valueAt(0), expected);
      EXPECT_EQ(tail->valueAt(0), 7);
    }
  }

  const char* outOfRangeNumbers[] = {
      "9223372036854775808",
      "-9223372036854775809",
      "1e400",
      "9223372036854776832.000001",
      "9223372036854777856.0",
      "-9223372036854777856.0",
      "1e99999999999999999999999"};
  for (const auto* number : outOfRangeNumbers) {
    SCOPED_TRACE(number);
    const auto message = fmt::format(R"({{"v":{},"tail":7}})", number);
    VELOX_ASSERT_THROW(
        strict.deserialize(message, 0, vector), "Failed to deserialize JSON");
    ASSERT_TRUE(ignoring.deserialize(message, 0, vector));
    EXPECT_TRUE(values->isNullAt(0));
    EXPECT_EQ(tail->valueAt(0), 7);
  }
  EXPECT_EQ(ignoring.getDeserializeFailed(), 0);

  for (const auto* number : {"1e+", "1.0x", "01.0", "1.e+2"}) {
    SCOPED_TRACE(number);
    const auto message = fmt::format(R"({{"v":{},"tail":7}})", number);
    VELOX_ASSERT_THROW(
        strict.deserialize(message, 0, vector), "Failed to deserialize JSON");
    EXPECT_FALSE(ignoring.deserialize(message, 0, vector));
  }
  EXPECT_EQ(ignoring.getDeserializeFailed(), 4);
}

TEST_F(
    StreamJSONRecordDeserializerTest,
    rejectsNonIntegerTokensForTinyintAndSmallint) {
  for (const auto& valueType : std::vector<TypePtr>{TINYINT(), SMALLINT()}) {
    SCOPED_TRACE(valueType->toString());
    const auto type = ROW({"v", "tail"}, {valueType, INTEGER()});
    StreamJSONRecordDeserializer strict(type, pool_.get());
    StreamJSONRecordDeserializer ignoring(type, pool_.get(), true);
    auto output = BaseVector::create(type, 1, pool_.get());
    const auto* row = output->as<RowVector>();

    for (const auto* number : {"1.5", "-1.5", "1.0", "1e0"}) {
      SCOPED_TRACE(number);
      const auto message = fmt::format(R"({{"v":{},"tail":7}})", number);
      VELOX_ASSERT_THROW(
          strict.deserialize(message, 0, output), "Failed to deserialize JSON");
      ASSERT_TRUE(ignoring.deserialize(message, 0, output));
      EXPECT_TRUE(row->childAt(0)->isNullAt(0));
      EXPECT_EQ(row->childAt(1)->asFlatVector<int32_t>()->valueAt(0), 7);
    }
    EXPECT_EQ(ignoring.getDeserializeFailed(), 0);
  }
}

TEST_F(
    StreamJSONRecordDeserializerTest,
    keepsOtherFieldsOnNarrowIntegerOverflow) {
  for (const auto& valueType :
       std::vector<TypePtr>{TINYINT(), SMALLINT(), INTEGER()}) {
    const auto type = ROW({"v", "tail"}, {valueType, INTEGER()});
    StreamJSONRecordDeserializer strict(type, pool_.get());
    StreamJSONRecordDeserializer ignoring(type, pool_.get(), true);
    auto output = BaseVector::create(type, 1, pool_.get());
    auto* row = output->as<RowVector>();
    for (const auto* value : {"1e400", "-1e400", "9223372036854775808"}) {
      const auto message = fmt::format(R"({{"v":{},"tail":7}})", value);
      VELOX_ASSERT_THROW(
          strict.deserialize(message, 0, output), "Failed to deserialize JSON");
      ASSERT_TRUE(ignoring.deserialize(message, 0, output));
      EXPECT_TRUE(row->childAt(0)->isNullAt(0));
      EXPECT_EQ(row->childAt(1)->asFlatVector<int32_t>()->valueAt(0), 7);
    }
    EXPECT_EQ(ignoring.getDeserializeFailed(), 0);
    EXPECT_FALSE(ignoring.deserialize(R"({"v":1e+,"tail":7})", 0, output));
    EXPECT_EQ(ignoring.getDeserializeFailed(), 1);
  }
}

TEST_F(StreamJSONRecordDeserializerTest, keepsValidValuesOnConversionErrors) {
  const auto nestedType = ROW({"a", "b"}, {INTEGER(), INTEGER()});
  const auto type = ROW(
      {"scalar", "items", "metrics", "nested", "badRow", "badArray", "tail"},
      {INTEGER(),
       ARRAY(INTEGER()),
       MAP(VARCHAR(), DECIMAL(10, 2)),
       nestedType,
       nestedType,
       ARRAY(INTEGER()),
       INTEGER()});
  StreamJSONRecordDeserializer strict(type, pool_.get());
  StreamJSONRecordDeserializer ignoring(type, pool_.get(), true);
  VectorPtr vector = RowVector::createEmpty(type, pool_.get());
  vector->resize(1);

  const std::string message =
      R"({"scalar":9223372036854775808,"items":[1,{"x":[2]},3,1.5],)"
      R"("metrics":{"k1":10.01,"k2":"invalid","k3":2.00},)"
      R"("nested":{"a":"bad","b":5},"badRow":[1],"badArray":{"x":1},"tail":7})";
  VELOX_ASSERT_THROW(
      strict.deserialize(message, 0, vector), "Failed to deserialize JSON");
  ASSERT_TRUE(ignoring.deserialize(message, 0, vector));
  EXPECT_EQ(ignoring.getDeserializeFailed(), 0);

  const auto* row = vector->as<RowVector>();
  EXPECT_TRUE(row->childAt(0)->isNullAt(0));
  const auto* items = row->childAt(1)->as<ArrayVector>();
  ASSERT_EQ(items->sizeAt(0), 4);
  const auto* elements = items->elements()->asFlatVector<int32_t>();
  const auto itemsOffset = items->offsetAt(0);
  EXPECT_EQ(elements->valueAt(itemsOffset), 1);
  EXPECT_TRUE(elements->isNullAt(itemsOffset + 1));
  EXPECT_EQ(elements->valueAt(itemsOffset + 2), 3);
  EXPECT_EQ(elements->valueAt(itemsOffset + 3), 1);

  const auto* metrics = row->childAt(2)->as<MapVector>();
  ASSERT_EQ(metrics->sizeAt(0), 3);
  const auto* values = metrics->mapValues()->asFlatVector<int64_t>();
  const auto metricsOffset = metrics->offsetAt(0);
  EXPECT_EQ(values->valueAt(metricsOffset), 1001);
  EXPECT_TRUE(values->isNullAt(metricsOffset + 1));
  EXPECT_EQ(values->valueAt(metricsOffset + 2), 200);

  const auto* nested = row->childAt(3)->as<RowVector>();
  EXPECT_FALSE(nested->isNullAt(0));
  EXPECT_TRUE(nested->childAt(0)->isNullAt(0));
  EXPECT_EQ(nested->childAt(1)->asFlatVector<int32_t>()->valueAt(0), 5);
  EXPECT_TRUE(row->childAt(4)->isNullAt(0));
  EXPECT_TRUE(row->childAt(5)->isNullAt(0));
  EXPECT_EQ(row->childAt(6)->asFlatVector<int32_t>()->valueAt(0), 7);

  // Write valid values into the same slot without resetting the vectors.
  ASSERT_TRUE(strict.deserialize(
      R"({"scalar":9,"nested":{"a":6},"badRow":{"a":8},"badArray":[2]})",
      0,
      vector));
  EXPECT_FALSE(row->childAt(0)->isNullAt(0));
  EXPECT_FALSE(nested->childAt(0)->isNullAt(0));
  EXPECT_FALSE(row->childAt(4)->isNullAt(0));
  EXPECT_FALSE(row->childAt(5)->isNullAt(0));
}

TEST_F(StreamJSONRecordDeserializerTest, reusesOutputRowAfterPartialWrite) {
  const auto type =
      ROW({"id", "items", "metrics", "tail"},
          {INTEGER(),
           ARRAY(ROW({"value", "extra"}, {INTEGER(), INTEGER()})),
           MAP(VARCHAR(), ARRAY(INTEGER())),
           INTEGER()});
  StreamJSONRecordDeserializer deserializer(type, pool_.get(), true);
  const auto messages = std::vector<std::string>{
      R"({"id":9,"items":[{"value":90,"extra":900}],"metrics":{"old":[901]},"tail":nullX})",
      R"({"id":1,"items":[{"value":10}],"metrics":{"first":[100]}})",
      R"({"id":8,"items":[{"value":80}],"metrics":{"stale":[800,801]},"tail":truX})",
      R"({"id":2,"items":[{"value":20,"extra":200}],"metrics":{"second":[201]}})",
  };
  VectorPtr vector = RowVector::createEmpty(type, pool_.get());
  vector->resize(messages.size());
  vector_size_t writtenRows = 0;
  for (const auto& message : messages) {
    if (deserializer.deserialize(message, writtenRows, vector)) {
      ++writtenRows;
    }
  }
  ASSERT_EQ(writtenRows, 2);
  EXPECT_EQ(deserializer.getDeserializeFailed(), 2);
  auto output = vector->slice(0, writtenRows);
  output->validate();
  const auto* row = output->as<RowVector>();
  const auto* ids = row->childAt(0)->asFlatVector<int32_t>();
  const auto* items = row->childAt(1)->as<ArrayVector>();
  const auto* elements = items->elements()->as<RowVector>();
  const auto* metrics = row->childAt(2)->as<MapVector>();
  const auto* keys = metrics->mapKeys()->asFlatVector<StringView>();
  const auto* values = metrics->mapValues()->as<ArrayVector>();
  for (vector_size_t i = 0; i < writtenRows; ++i) {
    EXPECT_EQ(ids->valueAt(i), i + 1);
    ASSERT_EQ(items->sizeAt(i), 1);
    EXPECT_EQ(
        elements->childAt(0)->asFlatVector<int32_t>()->valueAt(
            items->offsetAt(i)),
        (i + 1) * 10);
    ASSERT_EQ(metrics->sizeAt(i), 1);
    const auto metricOffset = metrics->offsetAt(i);
    EXPECT_EQ(keys->valueAt(metricOffset).str(), i == 0 ? "first" : "second");
    ASSERT_EQ(values->sizeAt(metricOffset), 1);
    EXPECT_EQ(
        values->elements()->asFlatVector<int32_t>()->valueAt(
            values->offsetAt(metricOffset)),
        i == 0 ? 100 : 201);
    EXPECT_TRUE(row->childAt(3)->isNullAt(i));
  }
  EXPECT_TRUE(elements->childAt(1)->isNullAt(items->offsetAt(0)));
  EXPECT_EQ(
      elements->childAt(1)->asFlatVector<int32_t>()->valueAt(
          items->offsetAt(1)),
      200);
}

TEST_F(
    StreamJSONRecordDeserializerTest,
    rollsBackBackingVectorsOfRejectedRows) {
  const auto type =
      ROW({"v", "m", "text", "rows", "tail"},
          {ARRAY(ARRAY(INTEGER())),
           MAP(INTEGER(), ARRAY(INTEGER())),
           VARCHAR(),
           ARRAY(ROW({"id"}, {INTEGER()})),
           INTEGER()});
  StreamJSONRecordDeserializer deserializer(type, pool_.get(), true);
  auto output = BaseVector::create(type, 2, pool_.get());
  auto* row = output->as<RowVector>();
  const auto* nested =
      row->childAt(0)->as<ArrayVector>()->elements()->as<ArrayVector>();
  const auto* mapValues =
      row->childAt(1)->as<MapVector>()->mapValues()->as<ArrayVector>();
  const auto* strings = row->childAt(2)->asFlatVector<StringView>();
  const auto* rowElements =
      row->childAt(3)->as<ArrayVector>()->elements()->as<RowVector>();

  ASSERT_TRUE(deserializer.deserialize(
      R"({"v":[[1]],"m":{"1":[2]},"text":"accepted long string","rows":[{"id":1}]})",
      0,
      output));
  ASSERT_EQ(strings->stringBuffers().size(), 1);
  const auto usedStringBytes = strings->stringBuffers().back()->size();
  for (int i = 0; i < 3; ++i) {
    EXPECT_FALSE(deserializer.deserialize(
        R"({"v":[[3,4,5]],"m":{"2":[6,7]},"text":"rejected long string","rows":[{"id":2}],"tail":truX})",
        1,
        output));
    EXPECT_EQ(nested->size(), 1);
    EXPECT_EQ(nested->elements()->size(), 1);
    EXPECT_EQ(mapValues->size(), 1);
    EXPECT_EQ(mapValues->elements()->size(), 1);
    ASSERT_EQ(strings->stringBuffers().size(), 1);
    EXPECT_EQ(strings->stringBuffers().back()->size(), usedStringBytes);
    EXPECT_EQ(strings->valueAt(0).str(), "accepted long string");
    EXPECT_EQ(rowElements->size(), 1);
    EXPECT_EQ(rowElements->childAt(0)->size(), 1);
  }
  EXPECT_TRUE(deserializer.deserialize(
      R"({"v":[],"m":{"2":[3,4],"invalid":[5]}})", 1, output));
  EXPECT_TRUE(row->childAt(1)->isNullAt(1));
  EXPECT_EQ(mapValues->size(), 1);
  EXPECT_EQ(mapValues->elements()->size(), 1);
  output->validate();
}

TEST_F(StreamJSONRecordDeserializerTest, testIgnoreJsonParseErrors) {
  auto type = ROW({"value", "items"}, {INTEGER(), ARRAY(INTEGER())});
  VectorPtr vector = RowVector::createEmpty(type, pool_.get());
  vector->resize(1);
  StreamJSONRecordDeserializer strict(type, pool_.get());
  EXPECT_THROW(
      strict.deserialize(R"({"value":1,"items":[1,"bad"]})", 0, vector),
      std::exception);
  ASSERT_EQ(strict.getDeserializeFailed(), 0);
  // The overload that records rejected indices must also fail in strict mode.
  std::vector<vector_size_t> strictInvalidRows;
  EXPECT_THROW(
      strict.deserialize(
          R"({"value":1,"items":[1,"bad"]})", 0, vector, strictInvalidRows),
      std::exception);
  ASSERT_TRUE(strictInvalidRows.empty());
  ASSERT_EQ(strict.getDeserializeFailed(), 0);

  StreamJSONRecordDeserializer ignoring(type, pool_.get(), true);
  std::vector<vector_size_t> invalidRows;
  ignoring.deserialize(
      R"({"value":1,"items":[1,truX]})", 0, vector, invalidRows);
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

TEST_F(StreamJSONRecordDeserializerTest, testEscapedFieldsAndDuplicateMapKeys) {
  auto type =
      ROW({"a", "b", "mapValue", "nested"},
          {INTEGER(),
           INTEGER(),
           MAP(VARCHAR(), INTEGER()),
           ROW({"a"}, {INTEGER()})});
  StreamJSONRecordDeserializer deserializer(type, pool_.get());
  VectorPtr vector = RowVector::createEmpty(type, pool_.get());
  vector->resize(3);

  deserializer.deserialize(
      R"({"b":2,"\u0061":1,"unused":{"x":[1,2]},"mapValue":{"k":1,"\u006b":2},"nested":{"\u0061":3}})",
      0,
      vector);
  deserializer.deserialize(
      R"({"a":4,"a":5,"mapValue":{"k":null,"k":7},"nested":{"a":4,"\u0061":5},"b":9})",
      1,
      vector);
  deserializer.deserialize(
      R"({"a":4,"b":2,"mapValue":null,"nested":null,"a":"skipped after arity"})",
      2,
      vector);

  auto row = std::dynamic_pointer_cast<RowVector>(vector);
  ASSERT_EQ(row->childAt(0)->asFlatVector<int32_t>()->valueAt(0), 1);
  ASSERT_EQ(row->childAt(0)->asFlatVector<int32_t>()->valueAt(1), 5);
  ASSERT_EQ(row->childAt(0)->asFlatVector<int32_t>()->valueAt(2), 4);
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
  ASSERT_EQ(nested->childAt(0)->asFlatVector<int32_t>()->valueAt(1), 4);
}

TEST_F(StreamJSONRecordDeserializerTest, testTypedMapKeys) {
  auto type =
      ROW({"intMap", "boolMap", "decimalMap", "dateMap"},
          {MAP(INTEGER(), VARCHAR()),
           MAP(BOOLEAN(), INTEGER()),
           MAP(DECIMAL(20, 6), INTEGER()),
           MAP(DATE(), INTEGER())});
  StreamJSONRecordDeserializer deserializer(type, pool_.get());
  VectorPtr vector = RowVector::createEmpty(type, pool_.get());
  vector->resize(1);
  deserializer.deserialize(
      R"({"intMap":{"01":"first","1":"last","-2":"negative"},"boolMap":{"true":1,"false":2},"decimalMap":{"1.00":3,"1.000000":4},"dateMap":{"2025-09-23":5}})",
      0,
      vector);

  auto row = std::dynamic_pointer_cast<RowVector>(vector);
  auto ints = std::dynamic_pointer_cast<MapVector>(row->childAt(0));
  ASSERT_EQ(ints->sizeAt(0), 2);
  ASSERT_EQ(ints->mapKeys()->asFlatVector<int32_t>()->valueAt(0), 1);
  ASSERT_EQ(
      ints->mapValues()->asFlatVector<StringView>()->valueAt(0).str(), "last");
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

} // namespace facebook::velox::connector::format::test
