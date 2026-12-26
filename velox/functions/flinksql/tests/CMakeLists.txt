# Copyright (c) Facebook, Inc. and its affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

add_executable(
  velox_functions_flinksql_test
  ArithmeticFunctionsTest.cpp
  ConditionalFunctionsTest.cpp
  DateFormatTest.cpp
  DateTimeFunctionsTest.cpp
  HashFunctionsTest.cpp
  IntervalArithmeticTest.cpp
  LogicalFunctionsTest.cpp
  StringFunctionsTest.cpp
  TemporalFunctionsTest.cpp
  SessionTimezoneCompatibilityTest.cpp
  ToDateTest.cpp
  ToTimestampTest.cpp
  ToTimestampLtzTest.cpp
  TimestampCastFunctionsTest.cpp
  JsonFunctionsTest.cpp)

add_test(velox_functions_flinksql_test velox_functions_flinksql_test)

target_link_libraries(
  velox_functions_flinksql_test
  velox_functions_flink
  velox_functions_test_lib
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_common_base
  fmt::fmt
  GTest::gtest
  GTest::gtest_main
  GTest::gmock)

if(${VELOX_ENABLE_AGGREGATES})
  target_sources(
    velox_functions_flinksql_test
    PRIVATE AverageAggregationTest.cpp CountAggregationTest.cpp
            MinMaxAggregationTest.cpp SumAggregationTest.cpp)
  target_link_libraries(
    velox_functions_flinksql_test velox_functions_flink_aggregates
    velox_functions_aggregates_test_lib velox_aggregates)
endif()
