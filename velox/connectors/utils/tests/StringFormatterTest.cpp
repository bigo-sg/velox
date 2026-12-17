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
#include "velox/connectors/utils/tests/StringFormatterTest.h"
#include "velox/connectors/utils/StringFormatter.h"
#include "velox/type/Type.h"
#include "velox/vector/FlatVector.h"

#include <folly/init/Init.h>
#include <gtest/gtest.h>

namespace facebook::velox::connector::test {

class StringFormatterTest : public StringFormatterTestBase {};

TEST_F(StringFormatterTest, testNormalize) {
  std::string s = "1, 2, 3";
  std::string s0 = "+I[1, 2, 3]";
  std::string s1 = "+I[1, +I[2, 3]]";
  std::string s2 = "[2, 3, 4]";
  std::string s3 = "{2=3, 3=4}";
  std::string s4 = "[2, [3, 4]]";
  StringFormatter::normalize(s, TypeKind::VARCHAR);
  StringFormatter::normalize(s1, TypeKind::ROW);
  StringFormatter::normalize(s0, TypeKind::ROW);
  StringFormatter::normalize(s2, TypeKind::ARRAY);
  StringFormatter::normalize(s3, TypeKind::MAP);
  StringFormatter::normalize(s4, TypeKind::ARRAY);
  ASSERT_TRUE(s == "1, 2, 3");
  ASSERT_TRUE(s0 == "1,2,3");
  ASSERT_TRUE(s1 == "1,+I[2,3]");
  ASSERT_TRUE(s2 == "2,3,4");
  ASSERT_TRUE(s3 == "2=3,3=4");
  ASSERT_TRUE(s4 == "2,[3,4]");
}

TEST_F(StringFormatterTest, testSplit) {
  std::string s0 = "1,2,3";
  std::string s1 = "1,+I[2,3],[3,4,5],{2=3,3=4}";
  std::string s2 = "1, +I[2, 3], [3, 4, 5], {2=3, 3=4}";
  std::string s3 = "1,[+I[1,2],+I[3,4]]";
  std::string s4 = "1,[{a=1},{b=2}]";
  std::vector<std::string> ss0 = StringFormatter::split(s0, ",");
  ASSERT_TRUE(ss0.size() == 3);
  ASSERT_TRUE(ss0[0] == "1");
  ASSERT_TRUE(ss0[1] == "2");
  ASSERT_TRUE(ss0[2] == "3");
  std::vector<std::string> ss1 = StringFormatter::split(s1, ",");
  ASSERT_TRUE(ss1.size() == 4);
  ASSERT_TRUE(ss1[0] == "1");
  ASSERT_TRUE(ss1[1] == "+I[2,3]");
  ASSERT_TRUE(ss1[2] == "[3,4,5]");
  ASSERT_TRUE(ss1[3] == "{2=3,3=4}");
  std::vector<std::string> ss2 = StringFormatter::split(s2, ", ");
  ASSERT_TRUE(ss2.size() == 4);
  ASSERT_TRUE(ss2[0] == "1");
  ASSERT_TRUE(ss2[1] == "+I[2, 3]");
  ASSERT_TRUE(ss2[2] == "[3, 4, 5]");
  ASSERT_TRUE(ss2[3] == "{2=3, 3=4}");
  std::vector<std::string> ss3 = StringFormatter::split(s3, ",");
  ASSERT_TRUE(ss3.size() == 2);
  ASSERT_TRUE(ss3[0] == "1");
  ASSERT_TRUE(ss3[1] == "[+I[1,2],+I[3,4]]");
  std::vector<std::string> ss4 = StringFormatter::split(s4, ",");
  ASSERT_TRUE(ss4.size() == 2);
}

TEST_F(StringFormatterTest, testRowFormatterToString) {
  // Top-level row: BIGINT a, ROW(BIGINT x, BIGINT y) b, BIGINT c.
  auto nestedType = ROW({{"x", BIGINT()}, {"y", BIGINT()}});
  auto rowType = ROW({{"a", BIGINT()}, {"b", nestedType}, {"c", BIGINT()}});
  auto formatter = createFormatter(rowType, tz::locateZone("UTC"));

  auto xVec =
      BaseVector::create<FlatVector<int64_t>>(BIGINT(), 1, memoryPool.get());
  auto yVec =
      BaseVector::create<FlatVector<int64_t>>(BIGINT(), 1, memoryPool.get());
  xVec->set(0, 1);
  yVec->set(0, 2);
  auto nested = std::make_shared<RowVector>(
      memoryPool.get(),
      nestedType,
      /*nulls=*/nullptr,
      1,
      std::vector<VectorPtr>{xVec, yVec});
  auto aVec =
      BaseVector::create<FlatVector<int64_t>>(BIGINT(), 1, memoryPool.get());
  aVec->set(0, 99);
  auto cVec =
      BaseVector::create<FlatVector<int64_t>>(BIGINT(), 1, memoryPool.get());
  cVec->setNull(0, true);
  auto row = std::make_shared<RowVector>(
      memoryPool.get(),
      rowType,
      /*nulls=*/nullptr,
      1,
      std::vector<VectorPtr>{aVec, nested, cVec});

  std::stringstream ssDefault;
  formatter->toString(row, rowType, 0, ssDefault);
  ASSERT_TRUE(ssDefault.str() == "+I[99, +I[1, 2], null]");

  // An explicit top-level prefix is rendered before the opening bracket while
  // the nested row keeps the +I default.
  std::stringstream ssPrefix;
  formatter->toString(row, rowType, 0, ssPrefix, "-U");
  ASSERT_TRUE(ssPrefix.str() == "-U[99, +I[1, 2], null]");
}

TEST_F(StringFormatterTest, testTinyintPrintsAsNumber) {
  auto rowType = ROW({{"b", TINYINT()}});
  auto formatter = createFormatter(rowType, tz::locateZone("UTC"));
  auto column =
      BaseVector::create<FlatVector<int8_t>>(TINYINT(), 2, memoryPool.get());
  column->asFlatVector<int8_t>()->set(0, 7);
  column->asFlatVector<int8_t>()->set(1, -1);
  auto row = std::make_shared<RowVector>(
      memoryPool.get(),
      rowType,
      /*nulls=*/nullptr,
      2,
      std::vector<VectorPtr>{column});
  std::stringstream ss;
  formatter->toString(row, rowType, 0, ss);
  ASSERT_EQ("+I[7]", ss.str());
  ss.str("");
  formatter->toString(row, rowType, 1, ss);
  ASSERT_EQ("+I[-1]", ss.str());
}

TEST_F(StringFormatterTest, testFlinkTimestampToString) {
  // A TIMESTAMP renders as java.time.LocalDateTime.toString(): seconds are
  // kept unless they and the fraction are zero, the fraction is as short as
  // 3/6/9 digits allow; a TIMESTAMP WITH LOCAL TIME ZONE renders as
  // java.time.Instant.toString() in UTC.
  auto rowType = ROW(
      {{"ts", FLINK_TIMESTAMP(6)},
       {"ltz", FLINK_TIMESTAMP_LTZ(3)},
       {"plain", TIMESTAMP()}});
  auto formatter = createFormatter(rowType, tz::locateZone("UTC"));
  std::vector<VectorPtr> children;
  for (int i = 0; i < 3; ++i) {
    children.push_back(BaseVector::create<FlatVector<Timestamp>>(
        rowType->childAt(i), 5, memoryPool.get()));
  }
  const Timestamp values[5] = {
      Timestamp(1704170096, 123456789), // 2024-01-02 04:34:56.123456789
      Timestamp(1704170096, 120000000), // 2024-01-02 04:34:56.120
      Timestamp(1704170096, 0), // 2024-01-02 04:34:56
      Timestamp(1704170100, 0), // 2024-01-02 04:35:00
      Timestamp(1704170100, 500000000), // 2024-01-02 04:35:00.500
  };
  for (int i = 0; i < 3; ++i) {
    auto flat = children[i]->asFlatVector<Timestamp>();
    for (int j = 0; j < 5; ++j) {
      flat->set(j, values[j]);
    }
  }
  auto row = std::make_shared<RowVector>(
      memoryPool.get(), rowType, /*nulls=*/nullptr, 5, children);
  const std::string expected[5] = {
      "+I[2024-01-02T04:34:56.123456789, 2024-01-02T04:34:56.123456789Z, 2024-01-02T04:34:56.123456789]",
      "+I[2024-01-02T04:34:56.120, 2024-01-02T04:34:56.120Z, 2024-01-02T04:34:56.120]",
      "+I[2024-01-02T04:34:56, 2024-01-02T04:34:56Z, 2024-01-02T04:34:56]",
      "+I[2024-01-02T04:35, 2024-01-02T04:35:00Z, 2024-01-02T04:35]",
      "+I[2024-01-02T04:35:00.500, 2024-01-02T04:35:00.500Z, 2024-01-02T04:35:00.500]",
  };
  for (int j = 0; j < 5; ++j) {
    std::stringstream ss;
    formatter->toString(row, rowType, j, ss);
    ASSERT_EQ(expected[j], ss.str()) << "row " << j;
  }
}

TEST_F(StringFormatterTest, testDoubleFormatterToString) {
  // The print connector must render doubles like Java's Double.toString so
  // dual-run comparisons stay exact. The old `ss << t` path kept only 6
  // significant digits and corrupted 647568.82 into 647569.
  auto doubleType = DOUBLE();
  auto formatter =
      createFormatter(ROW({{"d", doubleType}}), tz::locateZone("UTC"));

  auto makeRow = [&](std::vector<double> values) {
    auto vec = BaseVector::create<FlatVector<double>>(
        doubleType, values.size(), memoryPool.get());
    for (size_t i = 0; i < values.size(); ++i) {
      vec->set(i, values[i]);
    }
    auto rowType = ROW({{"d", doubleType}});
    return std::make_shared<RowVector>(
        memoryPool.get(),
        rowType,
        /*nulls=*/nullptr,
        values.size(),
        std::vector<VectorPtr>{vec});
  };

  struct Case {
    double input;
    std::string expected;
  };
  std::vector<Case> cases = {
      {647568.82, "647568.82"}, // >6 significant digits (the regression)
      {2.675, "2.675"},
      {28.0, "28.0"},
      {0.0, "0.0"},
      {-2.5, "-2.5"},
      {1234.789, "1234.789"},
      // Plain-range values whose shortest form is scientific: must stay
      // plain like Java's Double.toString, not "1e+05.0"-style output.
      {100000.0, "100000.0"},
      {1000000.0, "1000000.0"},
      {9000000.0, "9000000.0"},
      {9999999.0, "9999999.0"}, // last plain magnitude
      {12345678.0, "1.2345678E7"}, // first scientific magnitude
      {0.001, "0.001"}, // smallest plain magnitude
      {0.0001, "1.0E-4"}, // first scientific below plain range
  };
  std::vector<double> inputs;
  for (const auto& c : cases) {
    inputs.push_back(c.input);
  }
  auto row = makeRow(inputs);
  auto rowType = ROW({{"d", doubleType}});
  for (size_t i = 0; i < cases.size(); ++i) {
    std::stringstream ss;
    formatter->toString(row, rowType, i, ss);
    // createFormatter(ROW(...)) is the print connector's RowFormatter: every
    // row renders as the change-kind prefix followed by the bracketed fields
    // (+I[...]). What this test pins is the double's own text inside that
    // wrapper - the wrapper itself is covered by testRowFormatterToString.
    ASSERT_EQ("+I[" + cases[i].expected + "]", ss.str())
        << "input double bit pattern: " << std::hexfloat << cases[i].input;
  }
}

TEST_F(StringFormatterTest, testStringToTimestamp) {
  DefaultFormatter<Timestamp> formatter;
  TypePtr timestampType = std::make_shared<TimestampType>();
  VectorPtr vec =
      FlatVector<Timestamp>::create(timestampType, 3, memoryPool.get());
  formatter.fromString("2025-09-08T19:14:12", timestampType, 0, vec);
  formatter.fromString("2025-09-08T19:14:12.100", timestampType, 1, vec);
  formatter.fromString("2025-09-08T19:14:12Z", timestampType, 2, vec);
  TimestampToStringOptions options{.skipTrailingZeros = true};
  std::string s0 = vec->asFlatVector<Timestamp>()->valueAt(0).toString(options);
  std::string s1 = vec->asFlatVector<Timestamp>()->valueAt(1).toString(options);
  std::string s2 = vec->asFlatVector<Timestamp>()->valueAt(2).toString(options);
  ASSERT_TRUE(s0 == "2025-09-08T19:14:12");
  ASSERT_TRUE(s1 == "2025-09-08T19:14:12.1");
  ASSERT_TRUE(s2 == "2025-09-08T19:14:12");
  DefaultFormatter<Timestamp> formatter0(tz::locateZone("America/Los_Angeles"));
  VectorPtr vec0 =
      FlatVector<Timestamp>::create(timestampType, 2, memoryPool.get());
  formatter0.fromString("2025-09-08T19:14:12", timestampType, 0, vec0);
  formatter0.fromString("2025-09-08T19:14:12.100", timestampType, 1, vec0);
  std::string s3 =
      vec0->asFlatVector<Timestamp>()->valueAt(0).toString(options);
  std::string s4 =
      vec0->asFlatVector<Timestamp>()->valueAt(1).toString(options);
  ASSERT_TRUE(s3 == "2025-09-09T02:14:12");
  ASSERT_TRUE(s4 == "2025-09-09T02:14:12.1");
  DefaultFormatter<Timestamp> formatter1(tz::locateZone("Asia/Shanghai"));
  VectorPtr vec1 =
      FlatVector<Timestamp>::create(timestampType, 6, memoryPool.get());
  formatter1.fromString(
      "2025-09-08T19:14:12America/Los_Angeles", timestampType, 0, vec1);
  formatter1.fromString("2025-09-08T19:14:12.1Z", timestampType, 1, vec1);
  formatter1.fromString("2025-09-08T19:14:12+03:00", timestampType, 2, vec1);
  formatter1.fromString("2025-09-08T19:14:12-03:00", timestampType, 3, vec1);
  formatter1.fromString("2025-09-08T19:14:12+03:15", timestampType, 4, vec1);
  formatter1.fromString("2025-09-08T19:14:12-03:15", timestampType, 5, vec1);
  std::string s5 =
      vec1->asFlatVector<Timestamp>()->valueAt(0).toString(options);
  std::string s6 =
      vec1->asFlatVector<Timestamp>()->valueAt(1).toString(options);
  std::string s7 =
      vec1->asFlatVector<Timestamp>()->valueAt(2).toString(options);
  std::string s8 =
      vec1->asFlatVector<Timestamp>()->valueAt(3).toString(options);
  std::string s9 =
      vec1->asFlatVector<Timestamp>()->valueAt(4).toString(options);
  std::string s10 =
      vec1->asFlatVector<Timestamp>()->valueAt(5).toString(options);
  ASSERT_TRUE(s5 == "2025-09-09T02:14:12");
  ASSERT_TRUE(s6 == "2025-09-08T19:14:12.1");
  ASSERT_TRUE(s7 == "2025-09-08T16:14:12");
  ASSERT_TRUE(s8 == "2025-09-08T22:14:12");
  ASSERT_TRUE(s9 == "2025-09-08T15:59:12");
  ASSERT_TRUE(s10 == "2025-09-08T22:29:12");
}

} // namespace facebook::velox::connector::test

int main(int argc, char* argv[]) {
  testing::InitGoogleTest(&argc, argv);
  folly::Init init(&argc, &argv, false);
  gflags::ParseCommandLineFlags(&argc, &argv, true); // Parse gflags
  return RUN_ALL_TESTS();
}
