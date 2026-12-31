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
#include <cstdint>
#include "velox/core/Expressions.h"
#include "velox/core/QueryConfig.h"
#include "velox/experimental/stateful/udf/Register.h"
#include "velox/functions/prestosql/tests/utils/FunctionBaseTest.h"
#include "velox/parse/TypeResolver.h"

#include <folly/init/Init.h>
#include <gtest/gtest.h>

namespace facebook::velox::udf::test {

class UDFTest : public functions::test::FunctionBaseTest {
 protected:
  static void SetUpTestCase() {
    parse::registerTypeResolver();
    // stateful::udf::registerFunctions("");
    memory::MemoryManager::testingSetInstance({});
  }

  // Build expression tree directly since 'extract' is a SQL keyword
  // and cannot be parsed by DuckDB as a function call.
  core::TypedExprPtr makeExtractExpr(
      const std::string& field,
      const TypePtr& timestampType,
      const std::string& functionName = "extract") {
    return std::make_shared<core::CallTypedExpr>(
        BIGINT(),
        std::vector<core::TypedExprPtr>{
            std::make_shared<core::ConstantTypedExpr>(
                VARCHAR(), variant(field)),
            std::make_shared<core::FieldAccessTypedExpr>(timestampType, "c0")},
        functionName);
  }

  std::optional<int64_t> extractField(
      const std::string& field,
      std::optional<Timestamp> timestamp,
      const std::string& functionName = "extract",
      const TypePtr& timestampType = TIMESTAMP()) {
    auto rowVector = makeRowVector({
        makeNullableFlatVector<Timestamp>({timestamp}, timestampType),
    });
    auto expr = makeExtractExpr(field, timestampType, functionName);
    auto result = evaluate(expr, rowVector);
    auto* flatResult = result->asFlatVector<int64_t>();
    if (flatResult->isNullAt(0)) {
      return std::nullopt;
    }
    return flatResult->valueAt(0);
  }
};

// 2026-06-08 09:40:30 UTC (Monday)
static constexpr int64_t kMondayTs = 1780911630;

// 2026-06-07 00:00:00 UTC (Sunday)
static constexpr int64_t kSundayTs = 1780790400;

TEST_F(UDFTest, extractAllFields) {
  auto ts = Timestamp(kMondayTs, 0);
  stateful::udf::registerFunctions("");

  struct Case {
    std::string lower;
    std::string upper;
    std::string mixed;
    int64_t expected;
  };

  const std::vector<Case> fields = {
      {"year", "YEAR", "Year", 2026},
      {"quarter", "QUARTER", "Quarter", 2},
      {"month", "MONTH", "Month", 6},
      {"day", "DAY", "Day", 8},
      {"day_of_month", "DAY_OF_MONTH", "Day_Of_Month", 8},
      {"hour", "HOUR", "Hour", 9},
      {"minute", "MINUTE", "Minute", 40},
      {"second", "SECOND", "Second", 30},
      {"day_of_week", "DAY_OF_WEEK", "Day_Of_Week", 2},
      {"dow", "DOW", "Dow", 2},
      {"isodow", "ISODOW", "IsoDow", 1},
      {"day_of_year", "DAY_OF_YEAR", "Day_Of_Year", 159},
      {"doy", "DOY", "Doy", 159},
      {"week", "WEEK", "Week", 24},
      {"week_of_year", "WEEK_OF_YEAR", "Week_Of_Year", 24},
  };

  for (const auto& f : fields) {
    EXPECT_EQ(f.expected, extractField(f.lower, ts).value())
        << "field: " << f.lower;
    EXPECT_EQ(f.expected, extractField(f.upper, ts).value())
        << "field: " << f.upper;
    EXPECT_EQ(f.expected, extractField(f.mixed, ts).value())
        << "field: " << f.mixed;
  }

  auto sunday = Timestamp(kSundayTs, 0);
  for (const auto& name :
       {"day_of_week", "DAY_OF_WEEK", "Day_Of_Week", "dow", "DOW", "Dow"}) {
    EXPECT_EQ(1, extractField(name, sunday).value()) << "field: " << name;
  }
  for (const auto& name : {"isodow", "ISODOW", "IsoDow"}) {
    EXPECT_EQ(7, extractField(name, sunday).value()) << "field: " << name;
  }
}

TEST_F(UDFTest, extractSubSecondFields) {
  stateful::udf::registerFunctions("");
  auto ts = Timestamp(kMondayTs, 123'456'789);

  EXPECT_EQ(123, extractField("millisecond", ts).value());
  EXPECT_EQ(123456, extractField("MICROSECOND", ts).value());
  EXPECT_EQ(123456789, extractField("Nanosecond", ts).value());
  EXPECT_EQ(0, extractField("microsecond", Timestamp(kMondayTs, 0)).value());

  // Flink starts from the signed remainder of the epoch milliseconds: before
  // 1970 the sub-second fields are negative.
  auto preEpoch = Timestamp(-1, 123'456'789);
  EXPECT_EQ(-877, extractField("millisecond", preEpoch).value());
  EXPECT_EQ(-876544, extractField("microsecond", preEpoch).value());
  EXPECT_EQ(-876543211, extractField("nanosecond", preEpoch).value());

  // The timestamp of the smallest millisecond value: the sum of the epoch
  // milliseconds does not fit an int64.
  auto smallest = Timestamp::fromMillis(std::numeric_limits<int64_t>::min());
  EXPECT_EQ(-808, extractField("millisecond", smallest).value());
  EXPECT_EQ(-808000000, extractField("nanosecond", smallest).value());
}

TEST_F(UDFTest, extractReadsTheTimezoneKindFromTheType) {
  stateful::udf::registerFunctions("");
  queryCtx_->testingOverrideConfigUnsafe(
      {{core::QueryConfig::kSessionTimezone, "Asia/Shanghai"}});
  auto ts = Timestamp(kMondayTs, 0);

  // 2026-06-08 09:40:30 UTC is 17:40:30 in Asia/Shanghai. The fields of a
  // TIMESTAMP WITH LOCAL TIME ZONE are read from its session-timezone wall
  // clock, through extract and through the extract_ltz alias; the same value
  // typed TIMESTAMP is a wall clock itself.
  EXPECT_EQ(
      17, extractField("hour", ts, "extract", FLINK_TIMESTAMP_LTZ(3)).value());
  EXPECT_EQ(
      17,
      extractField("hour", ts, "extract_ltz", FLINK_TIMESTAMP_LTZ(3)).value());
  EXPECT_EQ(9, extractField("hour", ts, "extract_ltz", TIMESTAMP()).value());
}

TEST_F(UDFTest, extractUnknownFieldReturnsNull) {
  auto ts = Timestamp(kMondayTs, 0);
  stateful::udf::registerFunctions("");

  EXPECT_FALSE(extractField("unknown_field", ts).has_value());
  EXPECT_FALSE(extractField("UNKNOWN", ts).has_value());
}

TEST_F(UDFTest, extractFromDate) {
  stateful::udf::registerFunctions("");

  const int32_t kMondayDate = kMondayTs / 86400;

  // (size, valueAt, ...) overload: ({n}, type) hits the size_t overload via
  // standard conversion and ends up allocating n uninitialized slots.
  auto rowVector = makeRowVector({makeFlatVector<int32_t>(
      1,
      [kMondayDate](vector_size_t) { return kMondayDate; },
      nullptr,
      DATE())});

  const std::vector<std::pair<std::string, int64_t>> fields = {
      {"year", 2026},
      {"month", 6},
      {"quarter", 2},
      {"day", 8},
      {"day_of_month", 8},
      {"day_of_week", 2},
      {"dow", 2},
      {"isodow", 1},
      {"day_of_year", 159},
      {"doy", 159},
      {"week", 24},
      {"week_of_year", 24},
  };

  for (const auto& [field, expected] : fields) {
    auto expr = makeExtractExpr(field, DATE());
    auto result = evaluate(expr, rowVector);
    EXPECT_EQ(expected, result->asFlatVector<int64_t>()->valueAt(0))
        << "field: " << field;
  }
}

TEST_F(UDFTest, extractWeekIsoYearBoundaries) {
  stateful::udf::registerFunctions("");

  // ISO-8601 week: Jan 1 can fall in the previous year's last week, and Dec 31
  // can belong to the current year's week 53. (timestamp, expected week):
  // 2026-06-08 Mon -> W24, 2026-06-07 Sun -> W23,
  // 2026-01-01 Thu -> W01, 2025-12-31 Wed -> W01 (belongs to 2026-W01),
  // 2027-01-01 Fri -> W53 (belongs to 2026-W53), 2026-12-31 Thu -> W53.
  const std::vector<std::pair<int64_t, int64_t>> cases = {
      {kMondayTs, 24},
      {kSundayTs, 23},
      {1767225600, 1},
      {1767139200, 1},
      {1798761600, 53},
      {1798675200, 53}};

  for (const auto& name :
       {"week", "WEEK", "Week", "week_of_year", "WEEK_OF_YEAR"}) {
    for (const auto& [ts, expected] : cases) {
      EXPECT_EQ(expected, extractField(name, Timestamp(ts, 0)).value())
          << "field: " << name << ", timestamp: " << ts;
    }
  }
}

TEST_F(UDFTest, splitIndex) {
  const auto splitIndex = [&](const std::optional<std::string>& a,
                              const std::optional<std::string>& d,
                              const std::optional<int64_t>& i) {
    return evaluateOnce<std::string>("split_index(c0, c1, c2)", a, d, i);
  };
  EXPECT_EQ(splitIndex("a/b/c", "/", 1), "a");
  EXPECT_EQ(splitIndex("a/b/c", "/", 2), "b");
  const std::optional<std::string> res0 = splitIndex("a/b/c", "/", 0);
  const std::optional<std::string> res1 = splitIndex("a/b/c", "/", -1);
  const std::optional<std::string> res2 = splitIndex("a/b/c", "/", 4);
  EXPECT_EQ(res0.has_value(), false);
  EXPECT_EQ(res1.has_value(), false);
  EXPECT_EQ(res2.has_value(), false);
}

} // namespace facebook::velox::udf::test

int main(int argc, char* argv[]) {
  testing::InitGoogleTest(&argc, argv);
  folly::Init init(&argc, &argv, false);
  gflags::ParseCommandLineFlags(&argc, &argv, true); // Parse gflags
  return RUN_ALL_TESTS();
}
