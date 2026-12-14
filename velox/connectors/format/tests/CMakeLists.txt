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

add_executable(velox_connector_format_test StreamJSONRecordDeserializerTest.cpp)
add_test(velox_connector_format_test velox_connector_format_test)

velox_link_libraries(
  velox_connector_format_test
  velox_connector_format
  velox_vector
  velox_memory
  velox_type
  velox_exception
  velox_common_base
  simdjson::simdjson
  double-conversion::double-conversion
  Folly::folly
  glog::glog
  GTest::gtest_main)

if(VELOX_FOLLY_LIBUNWIND)
  target_link_libraries(velox_connector_format_test ${VELOX_FOLLY_LIBUNWIND})
endif()

add_executable(
  velox_connector_format_json_deser_perf
  StreamJSONRecordDeserializerPerfTest.cpp
  baseline/StreamJSONRecordDeserializerBaseline.cpp)

velox_link_libraries(
  velox_connector_format_json_deser_perf
  velox_connector_format
  velox_vector
  velox_vector_test_lib
  velox_memory
  velox_type
  velox_expression
  velox_exception
  velox_common_base
  simdjson::simdjson
  double-conversion::double-conversion
  Folly::folly
  Folly::follybenchmark
  glog::glog
  GTest::gtest)

if(VELOX_FOLLY_LIBUNWIND)
  target_link_libraries(velox_connector_format_json_deser_perf
                        ${VELOX_FOLLY_LIBUNWIND})
endif()

add_test(
  NAME velox_connector_format_json_deser_perf_sanity
  COMMAND velox_connector_format_json_deser_perf
          --gtest_filter=StreamJSONRecordDeserializerPerfTest.*)

set_tests_properties(velox_connector_format_json_deser_perf_sanity PROPERTIES
                     LABELS perf)