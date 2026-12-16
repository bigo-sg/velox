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
#include "velox/functions/flinksql/registration/RegistrationFunctions.h"

#include "velox/functions/Registerer.h"
#include "velox/functions/flinksql/TimestampCastFunctions.h"

namespace facebook::velox::functions::flinksql {

void registerTimestampCastFunctions(const std::string& prefix) {
  // The Flink CAST shapes over timestamp types; the gluten planner routes
  // them by name (the generic velox cast carries Spark semantics).
  registerFunction<TimestampToStringFunction, Varchar, Timestamp>(
      {prefix + "timestamp_to_string"});
  registerFunction<StringToTimestampFunction, Timestamp, Varchar, int64_t>(
      {prefix + "string_to_timestamp"});
  registerFunction<TryStringToTimestampFunction, Timestamp, Varchar, int64_t>(
      {prefix + "try_string_to_timestamp"});
  registerFunction<StringToTimestampLtzFunction, Timestamp, Varchar>(
      {prefix + "string_to_timestamp_ltz"});
  registerFunction<TruncateTimestampFunction, Timestamp, Timestamp, int64_t>(
      {prefix + "truncate_timestamp"});
  registerFunction<TimestampToLtzFunction, Timestamp, Timestamp>(
      {prefix + "timestamp_to_ltz"});
  registerFunction<LtzToTimestampFunction, Timestamp, Timestamp>(
      {prefix + "ltz_to_timestamp"});
  registerFunction<TimestampToDateFunction, Date, Timestamp>(
      {prefix + "timestamp_to_date"});
  registerFunction<DateToTimestampFunction, Timestamp, Date>(
      {prefix + "date_to_timestamp"});
  registerFunction<DateToTimestampLtzFunction, Timestamp, Date>(
      {prefix + "date_to_timestamp_ltz"});
}

} // namespace facebook::velox::functions::flinksql
