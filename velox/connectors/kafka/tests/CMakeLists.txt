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
  velox_kafka_connector_test
  KafkaConnectorTest.cpp
  KafkaConnectorBrokerTest.cpp
  KafkaConnectorTestMain.cpp)

# Broker tests require a running Kafka; run them via integration script or
# `velox_kafka_connector_test --gtest_filter=KafkaConnectorBrokerTest.*`.
add_test(
  NAME velox_kafka_connector_test
  COMMAND velox_kafka_connector_test --gtest_filter=-KafkaConnectorBrokerTest.*)

target_link_libraries(
  velox_kafka_connector_test
  velox_kafka_connector
  velox_connector_format
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_common_base
  velox_common_config
  velox_exception
  CppKafka::cppkafka
  Folly::folly
  glog::glog
  gflags::gflags)

if(VELOX_FOLLY_LIBUNWIND)
  target_link_libraries(velox_kafka_connector_test ${VELOX_FOLLY_LIBUNWIND})
endif()

option(VELOX_ENABLE_KAFKA_INTEGRATION_TESTS
       "Enable Kafka connector standalone integration tests." OFF)

if(${VELOX_ENABLE_KAFKA_INTEGRATION_TESTS})
  add_test(
    NAME velox_kafka_connector_integration_test
    COMMAND
      bash ${CMAKE_CURRENT_SOURCE_DIR}/run_kafka_connector_integration_test.sh
      ${CMAKE_BINARY_DIR})
  set_tests_properties(velox_kafka_connector_integration_test PROPERTIES
                       LABELS integration)
endif()
