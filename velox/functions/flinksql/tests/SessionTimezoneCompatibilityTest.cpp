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

// Regression suite for Gluten-Flink session time zone mapping
// (table.local-time-zone -> session_timezone + adjust_timestamp_to_session_timezone).
// See velox/docs/develop/gluten_flink_session_timezone.rst.
//
// Overlap with DateTimeFunctionsTest: from_unixtime/unix_timestamp goldens also
// live there; this file pins the *pair* of Gluten streaming session keys plus
// cast(varchar AS timestamp) and current_date under the same config bundle.

#include <date/date.h>
#include <chrono>

#include "velox/core/Expressions.h"
#include "velox/functions/flinksql/tests/FlinkFunctionBaseTest.h"
#include "velox/parse/TypeResolver.h"
#include "velox/type/Timestamp.h"
#include "velox/type/tz/TimeZoneMap.h"

namespace facebook::velox::functions::flinksql::test {
namespace {

class SessionTimezoneCompatibilityTest : public FlinkFunctionBaseTest {
 protected:
  static void SetUpTestCase() {
    FlinkFunctionBaseTest::SetUpTestCase();
    parse::registerTypeResolver();
  }

  // Mirrors org.apache.gluten.table.runtime.config.VeloxQueryConfig for streaming.
  void applyGlutenFlinkStreamingSession(const std::string& sessionZoneId) {
    queryCtx_->testingOverrideConfigUnsafe({
        {core::QueryConfig::kSessionTimezone, sessionZoneId},
        {core::QueryConfig::kAdjustTimestampToTimezone, "true"},
    });
  }

  std::optional<std::string> fromUnixtime(int64_t seconds) {
    return evaluateOnce<std::string>(
        "from_unixtime(c0)", std::optional{seconds});
  }

  std::optional<int64_t> unixTimestamp(const std::string& s) {
    return evaluateOnce<int64_t>("unix_timestamp(c0)", std::optional{s});
  }

  std::optional<Timestamp> castStringToTimestamp(const std::string& s) {
    return evaluateOnce<Timestamp>("cast(c0 as timestamp)", std::optional{s});
  }

  int32_t evaluateCurrentDate() {
    auto expr = std::make_shared<core::CallTypedExpr>(
        DATE(), std::vector<core::TypedExprPtr>{}, "current_date");
    auto result = evaluate(expr, makeRowVector(ROW({}), 1));
    return result->as<SimpleVector<int32_t>>()->valueAt(0);
  }

  static int32_t expectedDateInZone(const tz::TimeZone& zone) {
    auto now = Timestamp::now();
    now.toTimezone(zone);
    const std::chrono::
        time_point<std::chrono::system_clock, std::chrono::milliseconds>
            localTimepoint(std::chrono::milliseconds(now.toMillis()));
    const auto daysSinceEpoch =
        std::chrono::floor<date::days>(localTimepoint.time_since_epoch())
            .count();
    return static_cast<int32_t>(daysSinceEpoch);
  }
};

// Golden values probed against Flink 1.19.x SQL (same as DateTimeFunctionsTest).
TEST_F(SessionTimezoneCompatibilityTest, glutenConfig_fromUnixtimeAndUnixTimestamp) {
  applyGlutenFlinkStreamingSession("Asia/Shanghai");
  EXPECT_EQ("2025-10-09 16:53:20", fromUnixtime(1'760'000'000));
  EXPECT_EQ(1'789'092'000, unixTimestamp("2026-09-11 10:00:00"));

  applyGlutenFlinkStreamingSession("UTC");
  EXPECT_EQ("2025-10-09 08:53:20", fromUnixtime(1'760'000'000));
  EXPECT_EQ(1'760'000'000, unixTimestamp("2025-10-09 08:53:20"));
}

TEST_F(SessionTimezoneCompatibilityTest, fromUnixtimeUsesSessionZoneEvenWhenAdjustOff) {
  queryCtx_->testingOverrideConfigUnsafe({
      {core::QueryConfig::kSessionTimezone, "Asia/Shanghai"},
      {core::QueryConfig::kAdjustTimestampToTimezone, "false"},
  });
  EXPECT_EQ("1970-01-01 08:00:00", fromUnixtime(0));
}

TEST_F(SessionTimezoneCompatibilityTest, adjustFlagControlsVarcharToTimestampCast) {
  const std::string kLiteral = "1970-01-01 00:00:00";

  applyGlutenFlinkStreamingSession("America/Los_Angeles");
  ASSERT_EQ(Timestamp(28'800, 0), castStringToTimestamp(kLiteral));

  queryCtx_->testingOverrideConfigUnsafe({
      {core::QueryConfig::kSessionTimezone, "America/Los_Angeles"},
      {core::QueryConfig::kAdjustTimestampToTimezone, "false"},
  });
  ASSERT_EQ(Timestamp(0, 0), castStringToTimestamp(kLiteral));
}

TEST_F(SessionTimezoneCompatibilityTest, currentDateFollowsSessionTimezone) {
  applyGlutenFlinkStreamingSession("Asia/Shanghai");
  EXPECT_EQ(
      expectedDateInZone(*tz::locateZone("Asia/Shanghai")), evaluateCurrentDate());

  applyGlutenFlinkStreamingSession("America/Los_Angeles");
  EXPECT_EQ(
      expectedDateInZone(*tz::locateZone("America/Los_Angeles")),
      evaluateCurrentDate());
}

} // namespace
} // namespace facebook::velox::functions::flinksql::test
