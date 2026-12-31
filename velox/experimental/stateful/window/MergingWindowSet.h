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
#pragma once
#include <cstdint>

#include <folly/container/EvictingCacheMap.h>
#include <map>
#include <set>
#include "velox/experimental/stateful/state/StateKeyHandle.h"
#include "velox/experimental/stateful/window/GroupWindowAssigner.h"
#include "velox/experimental/stateful/window/Window.h"
#include "velox/experimental/stateful/window/WindowProcessFunction.h"

namespace facebook::velox::stateful {

class MergingFunction;
class DefaultAccMergingConsumer;

/// Hash over StateKeyHandle::hash(), the value identity the key carries.
struct StateKeyHandleHasher {
  size_t operator()(const StateKeyHandle& key) const {
    return key.hash();
  }
};

// This class is relevant to Flink MergingWindowSet.
class MergingWindowSet {
 public:
  MergingWindowSet(
      std::shared_ptr<MergingWindowAssigner> windowAssigner,
      std::shared_ptr<SessionWindowMappingState> mapping);

  void initializeCache(const StateKeyHandle& key);

  TimeWindow addWindow(
      const StateKeyHandle& key,
      TimeWindow newWindow,
      std::shared_ptr<MergingFunction> mergeFunction);

  void retireWindow(const StateKeyHandle& key, TimeWindow window);

  TimeWindow getStateWindow(const StateKeyHandle& key, TimeWindow window);

  /// The in-flight window that intersects 'window'. A merge drops the merged
  /// window names from the mapping, so a window recorded before a merge is
  /// resolved through the in-flight window that covers it. The in-flight
  /// windows are pairwise disjoint, so at most one intersects; it is located
  /// by a lookup in the sorted in-flight set, not by materializing the
  /// mapping. Fails loud when none intersects.
  TimeWindow getInFlightWindowIntersecting(
      const StateKeyHandle& key,
      TimeWindow window);

  /// Drops the in-flight window cache. Called at the batch boundary: cached
  /// keys are row views whose rows may be reclaimed once the key's last
  /// state entry is gone, so views must not survive the batch that produced
  /// them (the mapping state reloads on the next initializeCache).
  void clearCache();

  void close();

 private:
  static const int MAPPING_CACHE_SIZE = 10000;
  std::shared_ptr<MergingWindowAssigner> windowAssigner_;
  std::shared_ptr<SessionWindowMappingState> mapping_;

  folly::EvictingCacheMap<
      StateKeyHandle,
      std::shared_ptr<std::set<TimeWindow>>,
      /*Hash=*/StateKeyHandleHasher>
      cachedSortedWindows_;
  std::shared_ptr<std::set<TimeWindow>> sortedWindows_;
};

// This class is relevant to Flink MergingFunctionImpl in
// MergingWindowProcessFunction.
class MergingFunction {
 public:
  MergingFunction(
      std::shared_ptr<DefaultAccMergingConsumer> accMergingConsumer,
      std::shared_ptr<FunctionContext<TimeWindow>> ctx,
      int64_t allowedLateness,
      bool isEventTime);

  void merge(
      TimeWindow mergeResult,
      std::set<TimeWindow>& mergedWindows,
      TimeWindow stateWindowResult,
      std::vector<TimeWindow>& stateWindowsToBeMerged);

 private:
  std::shared_ptr<DefaultAccMergingConsumer> accMergingConsumer_;
  std::shared_ptr<FunctionContext<TimeWindow>> ctx_;
  int64_t allowedLateness_;
  bool isEventTime_;
};

} // namespace facebook::velox::stateful
