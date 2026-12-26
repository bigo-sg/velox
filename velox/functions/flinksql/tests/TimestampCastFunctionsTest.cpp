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
#include "velox/functions/flinksql/tests/FlinkFunctionBaseTest.h"

namespace facebook::velox::functions::flinksql::test {

class TimestampCastFunctionsTest : public FlinkFunctionBaseTest {
 protected:
  void setSessionTimezone(const std::string& tz) {
    queryCtx_->testingOverrideConfigUnsafe(
        {{core::QueryConfig::kSessionTimezone, tz}});
  }

  std::string toString(Timestamp ts, const TypePtr& type) {
    auto input = makeRowVector({makeFlatVector<Timestamp>({ts}, type)});
    return evaluate<SimpleVector<StringView>>("timestamp_to_string(c0)", input)
        ->valueAt(0)
        .str();
  }

  std::optional<Timestamp> toTimestamp(
      const std::string& s,
      const std::string& expr) {
    auto input =
        makeRowVector({makeNullableFlatVector<std::string>({s}, VARCHAR())});
    auto result = evaluate(expr, input);
    if (result->isNullAt(0)) {
      return std::nullopt;
    }
    return result->asFlatVector<Timestamp>()->valueAt(0);
  }

  std::optional<Timestamp> evaluateTimestamp(
      const std::string& expr,
      Timestamp ts,
      const TypePtr& type) {
    auto input = makeRowVector({makeFlatVector<Timestamp>({ts}, type)});
    auto result = evaluate(expr, input);
    if (result->isNullAt(0)) {
      return std::nullopt;
    }
    return result->asFlatVector<Timestamp>()->valueAt(0);
  }
};

// 2024-01-02 04:34:56.123456789
static Timestamp kTs() {
  return Timestamp(1704170096, 123456789);
}

TEST_F(TimestampCastFunctionsTest, TimestampToStringKeepsDeclaredPrecision) {
  setSessionTimezone("Asia/Shanghai");

  // Trailing zeros are dropped, but never below the declared precision: a
  // value finer than its type keeps all its digits.
  EXPECT_EQ(
      "2024-01-02 04:34:56.123456789", toString(kTs(), FLINK_TIMESTAMP(3)));
  EXPECT_EQ(
      "2024-01-02 04:34:56.123456789", toString(kTs(), FLINK_TIMESTAMP(6)));
  EXPECT_EQ(
      "2024-01-02 04:34:56.123",
      toString(Timestamp(1704170096, 123000000), FLINK_TIMESTAMP(3)));
  EXPECT_EQ(
      "2024-01-02 04:34:56.123",
      toString(Timestamp(1704170096, 123000000), FLINK_TIMESTAMP(0)));
  EXPECT_EQ(
      "2024-01-02 04:34:56.123000",
      toString(Timestamp(1704170096, 123000000), FLINK_TIMESTAMP(6)));
  EXPECT_EQ(
      "2024-01-02 04:34:56.000000",
      toString(Timestamp(1704170096, 0), FLINK_TIMESTAMP(6)));
  EXPECT_EQ(
      "2024-01-02 04:34:56.000",
      toString(Timestamp(1704170096, 0), FLINK_TIMESTAMP(3)));
  EXPECT_EQ(
      "2024-01-02 04:34:56",
      toString(Timestamp(1704170096, 0), FLINK_TIMESTAMP(0)));
}

TEST_F(TimestampCastFunctionsTest, TimestampToStringOfLtzUsesSessionTimezone) {
  setSessionTimezone("Asia/Shanghai");

  // 2024-01-02 04:34:56 UTC is 12:34:56 in Asia/Shanghai.
  EXPECT_EQ(
      "2024-01-02 12:34:56.000",
      toString(Timestamp(1704170096, 0), FLINK_TIMESTAMP_LTZ(3)));
  EXPECT_EQ(
      "2024-01-02 12:34:56.123456789", toString(kTs(), FLINK_TIMESTAMP_LTZ(6)));
}

TEST_F(
    TimestampCastFunctionsTest,
    FlinkTimestampMetadataSurvivesDeduplication) {
  setSessionTimezone("Asia/Shanghai");

  // The same instant as TIMESTAMP(3) and as TIMESTAMP_LTZ(3) in one
  // expression: the two types are not identical, so the two calls are not
  // deduplicated into one and keep their own time-zone semantics.
  // The separator column keeps the top-level call from being folded, so the
  // two calls are evaluated inside one expression set.
  const variant epoch(Timestamp(0, 0));
  std::vector<core::TypedExprPtr> parts;
  for (const auto& type : {FLINK_TIMESTAMP(3), FLINK_TIMESTAMP_LTZ(3)}) {
    parts.push_back(std::make_shared<core::CallTypedExpr>(
        VARCHAR(),
        std::vector<core::TypedExprPtr>{
            std::make_shared<core::ConstantTypedExpr>(type, epoch)},
        "timestamp_to_string"));
    parts.push_back(
        std::make_shared<core::FieldAccessTypedExpr>(VARCHAR(), "c0"));
  }
  parts.pop_back();
  auto expr = std::make_shared<core::CallTypedExpr>(
      VARCHAR(), std::move(parts), "concat");
  auto result =
      evaluate(expr, makeRowVector({makeFlatVector<std::string>({"|"})}));
  EXPECT_EQ(
      "1970-01-01 00:00:00.000|1970-01-01 08:00:00.000",
      result->asFlatVector<StringView>()->valueAt(0).str());
}

TEST_F(
    TimestampCastFunctionsTest,
    StringToTimestampParsesAtTheTargetPrecision) {
  setSessionTimezone("Asia/Shanghai");

  // Flink's CAST parses the string at the target precision: the fraction is
  // floored while parsing, so a nanosecond does not survive a cast to
  // TIMESTAMP(6).
  EXPECT_EQ(
      kTs(),
      toTimestamp(
          "2024-01-02 04:34:56.123456789", "string_to_timestamp(c0, 9)"));
  EXPECT_EQ(
      Timestamp(1704170096, 123000000),
      toTimestamp(
          "2024-01-02 04:34:56.123456789", "string_to_timestamp(c0, 3)"));
  EXPECT_EQ(
      Timestamp(1704170096, 0),
      toTimestamp(
          "2024-01-02 04:34:56.000000001", "string_to_timestamp(c0, 6)"));

  // The digit rule of the timestamp-to-timestamp casts keeps that nanosecond.
  EXPECT_EQ(
      Timestamp(1704170096, 1),
      toTimestamp(
          "2024-01-02 04:34:56.000000001",
          "truncate_timestamp(string_to_timestamp(c0, 9), 6)"));

  // A string that cannot be parsed fails the CAST; the TRY_CAST variant
  // yields NULL.
  ASSERT_ANY_THROW(evaluate(
      "string_to_timestamp(c0, 3)",
      makeRowVector(
          {makeNullableFlatVector<std::string>({"abc"}, VARCHAR())})));
  EXPECT_EQ(std::nullopt, toTimestamp("abc", "try_string_to_timestamp(c0, 3)"));
  EXPECT_EQ(
      Timestamp(1704170096, 0),
      toTimestamp("2024-01-02 04:34:56", "try_string_to_timestamp(c0, 3)"));
}

TEST_F(TimestampCastFunctionsTest, StringToTimestampLtzUsesSessionTimezone) {
  setSessionTimezone("Asia/Shanghai");

  // The wall clock is a Shanghai local time: 12:34:56 there is 04:34:56 UTC.
  // A TIMESTAMP_LTZ target is the kind conversion of the parsed wall clock.
  EXPECT_EQ(
      Timestamp(1704170096, 0),
      toTimestamp(
          "2024-01-02 12:34:56",
          "timestamp_to_ltz(string_to_timestamp(c0, 3))"));
}

TEST_F(TimestampCastFunctionsTest, TruncateTimestampFloorsTheFraction) {
  EXPECT_EQ(
      Timestamp(1704170096, 123000000),
      evaluateTimestamp(
          "truncate_timestamp(c0, 3)", kTs(), FLINK_TIMESTAMP(9)));
  EXPECT_EQ(
      Timestamp(1704170096, 123456000),
      evaluateTimestamp(
          "truncate_timestamp(c0, 6)", kTs(), FLINK_TIMESTAMP(9)));
  EXPECT_EQ(
      kTs(),
      evaluateTimestamp(
          "truncate_timestamp(c0, 9)", kTs(), FLINK_TIMESTAMP(9)));
  EXPECT_EQ(
      Timestamp(1704170096, 0),
      evaluateTimestamp(
          "truncate_timestamp(c0, 0)", kTs(), FLINK_TIMESTAMP(9)));

  // Before 1970 the truncated milliseconds split with floor semantics: the
  // signed remainder would wrap as the nanos argument.
  EXPECT_EQ(
      Timestamp(-1, 123000000),
      evaluateTimestamp(
          "truncate_timestamp(c0, 3)",
          Timestamp(-1, 123456789),
          FLINK_TIMESTAMP(9)));
  // Flink zeroes the last digits of the epoch milliseconds toward zero, so
  // -877 ms truncates to 0 at precision 0.
  EXPECT_EQ(
      Timestamp(0, 0),
      evaluateTimestamp(
          "truncate_timestamp(c0, 0)",
          Timestamp(-1, 123456789),
          FLINK_TIMESTAMP(9)));
}

TEST_F(TimestampCastFunctionsTest, FixedOffsetWithMinutesIsKept) {
  // Flink accepts a fixed offset with minutes (GMT+05:30) as the session
  // timezone; the minute part must not be dropped when reading a wall clock.
  queryCtx_->testingOverrideConfigUnsafe(
      {{core::QueryConfig::kSessionTimezone, "GMT+05:30"}});
  EXPECT_EQ(
      Timestamp(1704047400, 0),
      evaluateTimestamp(
          "timestamp_to_ltz(c0)",
          Timestamp(1704067200, 0),
          FLINK_TIMESTAMP(6)));
  EXPECT_EQ(
      Timestamp(1704067200, 0),
      evaluateTimestamp(
          "ltz_to_timestamp(c0)",
          Timestamp(1704047400, 0),
          FLINK_TIMESTAMP_LTZ(6)));
  EXPECT_EQ(
      "1970-01-01 05:30:00.000",
      toString(Timestamp(0, 0), FLINK_TIMESTAMP_LTZ(3)));
}

TEST_F(TimestampCastFunctionsTest, TruncateSmallestMillisecondTimestamp) {
  // The whole seconds of this timestamp multiplied by 1000 do not fit an
  // int64.
  const auto smallest =
      Timestamp::fromMillis(std::numeric_limits<int64_t>::min());
  auto input = makeRowVector(
      {makeFlatVector<Timestamp>({smallest}, FLINK_TIMESTAMP(9))});
  auto result = evaluate("truncate_timestamp(c0, 3)", input);
  EXPECT_EQ(smallest, result->asFlatVector<Timestamp>()->valueAt(0));
  // Flink truncates the milliseconds toward zero.
  result = evaluate("truncate_timestamp(c0, 0)", input);
  EXPECT_EQ(
      Timestamp(-9'223'372'036'854'775, 0),
      result->asFlatVector<Timestamp>()->valueAt(0));
}

TEST_F(TimestampCastFunctionsTest, TruncateFollowsFlinksDigitRule) {
  // Flink keeps the fraction when the nanos printed without padding have at
  // most the target precision digits, however small the value is.
  EXPECT_EQ(
      Timestamp(1704170096, 1),
      evaluateTimestamp(
          "truncate_timestamp(c0, 6)",
          Timestamp(1704170096, 1),
          FLINK_TIMESTAMP(9)));
  EXPECT_EQ(
      Timestamp(1704170096, 123456000),
      evaluateTimestamp(
          "truncate_timestamp(c0, 6)",
          Timestamp(1704170096, 123456789),
          FLINK_TIMESTAMP(9)));
  EXPECT_EQ(
      Timestamp(1704170096, 0),
      evaluateTimestamp(
          "truncate_timestamp(c0, 3)",
          Timestamp(1704170096, 1234),
          FLINK_TIMESTAMP(9)));
}

TEST_F(TimestampCastFunctionsTest, KindConversionUsesSessionTimezone) {
  setSessionTimezone("Asia/Shanghai");

  // 12:34:56 in Asia/Shanghai is 04:34:56 UTC, and back.
  EXPECT_EQ(
      Timestamp(1704170096, 0),
      evaluateTimestamp(
          "timestamp_to_ltz(c0)",
          Timestamp(1704170096 + 8 * 3600, 0),
          FLINK_TIMESTAMP(3)));
  EXPECT_EQ(
      Timestamp(1704170096 + 8 * 3600, 0),
      evaluateTimestamp(
          "ltz_to_timestamp(c0)",
          Timestamp(1704170096, 0),
          FLINK_TIMESTAMP_LTZ(3)));
}

TEST_F(TimestampCastFunctionsTest, TimestampToDateUsesTheInputKind) {
  setSessionTimezone("Asia/Shanghai");

  // 2024-01-02 20:00:00 as a wall clock is 2024-01-02 (19724); the instant
  // 2024-01-02 16:30:00 UTC is already 2024-01-03 (19725) in Asia/Shanghai.
  const Timestamp evening(1704206400, 0);
  auto input =
      makeRowVector({makeFlatVector<Timestamp>({evening}, FLINK_TIMESTAMP(3))});
  EXPECT_EQ(
      19724,
      evaluate("timestamp_to_date(c0)", input)
          ->asFlatVector<int32_t>()
          ->valueAt(0));

  auto ltzInput = makeRowVector({makeFlatVector<Timestamp>(
      {Timestamp(1704221400, 0)}, FLINK_TIMESTAMP_LTZ(3))});
  EXPECT_EQ(
      19725,
      evaluate("timestamp_to_date(c0)", ltzInput)
          ->asFlatVector<int32_t>()
          ->valueAt(0));
}

TEST_F(TimestampCastFunctionsTest, DateToTimestampUsesTheTargetKind) {
  setSessionTimezone("Asia/Shanghai");

  // 2024-01-02 (19724): its midnight as a wall clock, and the instant of that
  // midnight in Asia/Shanghai (2024-01-01T16:00:00 UTC).
  auto input = makeRowVector(
      {makeFlatVector<int32_t>(std::vector<int32_t>{19724}, DATE())});
  EXPECT_EQ(
      Timestamp(1704153600, 0),
      evaluate("date_to_timestamp(c0)", input)
          ->asFlatVector<Timestamp>()
          ->valueAt(0));
  EXPECT_EQ(
      Timestamp(1704124800, 0),
      evaluate("timestamp_to_ltz(date_to_timestamp(c0))", input)
          ->asFlatVector<Timestamp>()
          ->valueAt(0));
}

TEST_F(TimestampCastFunctionsTest, WallClockInsideDstGapShiftsForward) {
  setSessionTimezone("America/New_York");

  // 2024-03-10 02:30:00 does not exist in America/New_York (the clocks jump to
  // 03:00); java.time resolves it to 03:30, i.e. 07:30 UTC.
  EXPECT_EQ(
      Timestamp(1710055800, 0),
      evaluateTimestamp(
          "timestamp_to_ltz(c0)",
          Timestamp(1710037800, 0),
          FLINK_TIMESTAMP(3)));
  EXPECT_EQ(
      Timestamp(1710055800, 0),
      toTimestamp(
          "2024-03-10 02:30:00",
          "timestamp_to_ltz(string_to_timestamp(c0, 3))"));
}

} // namespace facebook::velox::functions::flinksql::test
