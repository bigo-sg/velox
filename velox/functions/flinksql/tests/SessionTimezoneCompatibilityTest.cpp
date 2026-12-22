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

#include "velox/functions/flinksql/tests/FlinkFunctionBaseTest.h"
#include "velox/parse/TypeResolver.h"
#include "velox/type/Timestamp.h"

namespace facebook::velox::functions::flinksql::test {
namespace {

class SessionTimezoneCompatibilityTest : public FlinkFunctionBaseTest {
 protected:
  static void SetUpTestCase() {
    FlinkFunctionBaseTest::SetUpTestCase();
    parse::registerTypeResolver();
  }

  // Exercise the native cast with the Velox query settings set directly.
  void setCastSession(
      const std::string& sessionTimeZone,
      bool adjustTimestamp) {
    queryCtx_->testingOverrideConfigUnsafe({
        {core::QueryConfig::kSessionTimezone, sessionTimeZone},
        {core::QueryConfig::kAdjustTimestampToTimezone,
         adjustTimestamp ? "true" : "false"},
    });
  }

  std::optional<Timestamp> castStringToTimestamp(const std::string& value) {
    return evaluateOnce<Timestamp>(
        "cast(c0 as timestamp)", std::optional{value});
  }
};

TEST_F(
    SessionTimezoneCompatibilityTest,
    adjustFlagControlsVarcharToTimestampCast) {
  const std::string kLiteral = "1970-01-01 00:00:00";

  setCastSession("America/Los_Angeles", true);
  ASSERT_EQ(Timestamp(28'800, 0), castStringToTimestamp(kLiteral));

  setCastSession("America/Los_Angeles", false);
  ASSERT_EQ(Timestamp(0, 0), castStringToTimestamp(kLiteral));
}

} // namespace
} // namespace facebook::velox::functions::flinksql::test
