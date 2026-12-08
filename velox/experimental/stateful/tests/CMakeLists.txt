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

add_executable(velox_stateful_watermark_generator_test
               WatermarkGeneratorTest.cpp)

add_executable(velox_stateful_combined_watermark_status_test
               CombinedWatermarkStatusTest.cpp ../CombinedWatermarkStatus.cpp)

add_executable(velox_stateful_watermark_idle_tracker_test
               WatermarkIdleTrackerTest.cpp ../WatermarkIdleTracker.cpp)

add_executable(velox_stateful_idle_timer_manager_test IdleTimerManagerTest.cpp)

add_executable(velox_stateful_source_operator_test
               StatefulSourceOperatorTest.cpp)

add_executable(velox_stateful_stream_partition_test StreamPartitionTest.cpp)

add_executable(velox_stateful_stream_record_test StreamRecordTest.cpp)

add_executable(velox_stateful_calc_operator_test StatefulCalcOperatorTest.cpp)

add_executable(velox_stateful_record_clock_refresh_test
               RecordClockRefreshTest.cpp)

add_test(velox_stateful_watermark_generator_test
         velox_stateful_watermark_generator_test)

add_test(velox_stateful_combined_watermark_status_test
         velox_stateful_combined_watermark_status_test)

add_test(velox_stateful_watermark_idle_tracker_test
         velox_stateful_watermark_idle_tracker_test)

add_test(velox_stateful_idle_timer_manager_test
         velox_stateful_idle_timer_manager_test)

add_test(velox_stateful_source_operator_test
         velox_stateful_source_operator_test)

add_test(velox_stateful_stream_partition_test
         velox_stateful_stream_partition_test)

add_test(velox_stateful_stream_record_test velox_stateful_stream_record_test)

add_test(velox_stateful_calc_operator_test velox_stateful_calc_operator_test)

add_test(velox_stateful_record_clock_refresh_test
         velox_stateful_record_clock_refresh_test)

target_link_libraries(
  velox_stateful_combined_watermark_status_test velox_common_base GTest::gtest
  GTest::gtest_main)

target_link_libraries(
  velox_stateful_watermark_idle_tracker_test velox_common_base GTest::gtest
  GTest::gtest_main)

target_link_libraries(
  velox_stateful_idle_timer_manager_test velox_common_base GTest::gtest
  GTest::gtest_main)

target_link_libraries(
  velox_stateful_watermark_generator_test
  velox_stateful_exec
  velox_stateful_agg
  velox_stateful_join
  velox_stateful_rank
  velox_stateful_state
  velox_stateful_window
  velox_stateful_udf
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_common_base
  GTest::gtest
  GTest::gtest_main)

add_executable(velox_stateful_stream_record_timestamp_inserter_test
               StreamRecordTimestampInserterTest.cpp)

add_test(velox_stateful_stream_record_timestamp_inserter_test
         velox_stateful_stream_record_timestamp_inserter_test)

target_link_libraries(
  velox_stateful_stream_record_timestamp_inserter_test
  velox_stateful_exec
  velox_stateful_agg
  velox_stateful_join
  velox_stateful_rank
  velox_stateful_state
  velox_stateful_window
  velox_stateful_udf
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_common_base
  GTest::gtest
  GTest::gtest_main)

target_link_libraries(
  velox_stateful_source_operator_test
  velox_stateful_exec
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_common_base
  GTest::gtest
  GTest::gtest_main)

target_link_libraries(
  velox_stateful_stream_partition_test
  velox_stateful_exec
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_common_base
  GTest::gtest
  GTest::gtest_main)

target_link_libraries(
  velox_stateful_stream_record_test
  velox_stateful_exec
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_common_base
  GTest::gtest
  GTest::gtest_main)

target_link_libraries(
  velox_stateful_calc_operator_test
  velox_stateful_exec
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_common_base
  GTest::gtest
  GTest::gtest_main)

# W4 evaluates the real flinksql temporal functions inside a stateful chain, so
# the flinksql function library is linked in.
target_link_libraries(
  velox_stateful_record_clock_refresh_test
  velox_stateful_exec
  velox_functions_flink
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_common_base
  GTest::gtest
  GTest::gtest_main)

add_executable(velox_stateful_sink_operator_test StatefulSinkOperatorTest.cpp)

add_test(velox_stateful_sink_operator_test velox_stateful_sink_operator_test)

target_link_libraries(
  velox_stateful_sink_operator_test
  velox_stateful_exec
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_common_base
  GTest::gtest
  GTest::gtest_main)

add_executable(velox_stateful_state_key_serializer_test
               StateKeySerializerTest.cpp)

add_test(velox_stateful_state_key_serializer_test
         velox_stateful_state_key_serializer_test)

target_link_libraries(
  velox_stateful_state_key_serializer_test
  velox_stateful_exec
  velox_stateful_agg
  velox_stateful_join
  velox_stateful_rank
  velox_stateful_state
  velox_stateful_window
  velox_stateful_udf
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_common_base
  GTest::gtest
  GTest::gtest_main)

add_executable(velox_stateful_key_selector_test KeySelectorTest.cpp)

add_test(velox_stateful_key_selector_test velox_stateful_key_selector_test)

target_link_libraries(
  velox_stateful_key_selector_test
  velox_stateful_exec
  velox_stateful_agg
  velox_stateful_join
  velox_stateful_rank
  velox_stateful_state
  velox_stateful_window
  velox_stateful_udf
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_common_base
  GTest::gtest
  GTest::gtest_main)

add_executable(velox_stateful_state_backend_test StateBackendTest.cpp)

add_test(velox_stateful_state_backend_test velox_stateful_state_backend_test)

target_link_libraries(
  velox_stateful_state_backend_test
  velox_stateful_exec
  velox_stateful_agg
  velox_stateful_join
  velox_stateful_rank
  velox_stateful_state
  velox_stateful_window
  velox_stateful_udf
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_aggregates
  velox_core
  velox_common_base
  GTest::gtest
  GTest::gtest_main)

add_executable(velox_stateful_compact_row_value_test CompactRowValueTest.cpp)

add_test(velox_stateful_compact_row_value_test
         velox_stateful_compact_row_value_test)

target_link_libraries(
  velox_stateful_compact_row_value_test
  velox_stateful_exec
  velox_stateful_agg
  velox_stateful_join
  velox_stateful_rank
  velox_stateful_state
  velox_stateful_window
  velox_stateful_udf
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_aggregates
  velox_core
  velox_common_base
  GTest::gtest
  GTest::gtest_main)

add_executable(velox_stateful_keyed_state_backend_contract_test
               KeyedStateBackendContractTest.cpp)

add_test(velox_stateful_keyed_state_backend_contract_test
         velox_stateful_keyed_state_backend_contract_test)

target_link_libraries(
  velox_stateful_keyed_state_backend_contract_test
  velox_stateful_exec
  velox_stateful_agg
  velox_stateful_join
  velox_stateful_rank
  velox_stateful_state
  velox_stateful_window
  velox_stateful_udf
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_aggregates
  velox_core
  velox_common_base
  GTest::gtest
  GTest::gtest_main)

add_executable(velox_stateful_checkpoint_format_test CheckpointFormatTest.cpp)

add_test(velox_stateful_checkpoint_format_test
         velox_stateful_checkpoint_format_test)

target_link_libraries(
  velox_stateful_checkpoint_format_test
  velox_stateful_exec
  velox_stateful_agg
  velox_stateful_join
  velox_stateful_rank
  velox_stateful_state
  velox_stateful_window
  velox_stateful_udf
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_common_base
  GTest::gtest
  GTest::gtest_main)

add_executable(velox_stateful_operator_checkpoint_test
               StatefulOperatorCheckpointTest.cpp)

add_test(velox_stateful_operator_checkpoint_test
         velox_stateful_operator_checkpoint_test)

add_executable(velox_stateful_append_only_topn_ranker_test
               AppendOnlyTopNRankerTest.cpp)

add_test(velox_stateful_append_only_topn_ranker_test
         velox_stateful_append_only_topn_ranker_test)

target_link_libraries(
  velox_stateful_append_only_topn_ranker_test
  velox_stateful_exec
  velox_stateful_agg
  velox_stateful_join
  velox_stateful_rank
  velox_stateful_state
  velox_stateful_window
  velox_stateful_udf
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_common_base
  GTest::gtest
  GTest::gtest_main)

add_executable(velox_stateful_append_only_firstn_ranker_test
               AppendOnlyFirstNRankerTest.cpp)

add_test(velox_stateful_append_only_firstn_ranker_test
         velox_stateful_append_only_firstn_ranker_test)

target_link_libraries(
  velox_stateful_append_only_firstn_ranker_test
  velox_stateful_exec
  velox_stateful_agg
  velox_stateful_join
  velox_stateful_rank
  velox_stateful_state
  velox_stateful_window
  velox_stateful_udf
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_common_base
  GTest::gtest
  GTest::gtest_main)

add_executable(velox_stateful_fast_top1_ranker_test FastTop1RankerTest.cpp)

add_test(velox_stateful_fast_top1_ranker_test
         velox_stateful_fast_top1_ranker_test)

target_link_libraries(
  velox_stateful_fast_top1_ranker_test
  velox_stateful_exec
  velox_stateful_agg
  velox_stateful_join
  velox_stateful_rank
  velox_stateful_state
  velox_stateful_window
  velox_stateful_udf
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_common_base
  GTest::gtest
  GTest::gtest_main)

target_link_libraries(
  velox_stateful_operator_checkpoint_test
  velox_stateful_exec
  velox_vector_test_lib
  velox_exec_test_lib
  velox_exec
  velox_common_base
  GTest::gtest
  GTest::gtest_main)
