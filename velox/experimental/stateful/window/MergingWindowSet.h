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
#include "velox/experimental/stateful/state/StateKey.h"
#include "velox/experimental/stateful/window/GroupWindowAssigner.h"
#include "velox/experimental/stateful/window/Window.h"
#include "velox/experimental/stateful/window/WindowProcessFunction.h"

namespace facebook::velox::stateful {

class MergingFunction;
class DefaultAccMergingConsumer;

/// Hash / equality over the key row views for the in-flight window cache:
/// value identity through the StateKey interface (the cached views stay
/// valid within the batch that produced them; clearCache runs at the batch
/// boundary).
struct RowContainerStateKeyHash {
  size_t operator()(const RowContainerStateKey& key) const {
    return std::hash<uint64_t>()(key.hash());
  }
};

struct RowContainerStateKeyEqual {
  bool operator()(
      const RowContainerStateKey& lhs,
      const RowContainerStateKey& rhs) const {
    return lhs.equals(rhs);
  }
};

// This class is relevant to Flink MergingWindowSet.
// [group-window-agg 代码标注] 会话窗口的在途窗口集（per-key 的"实际窗口
// 到状态窗口"映射管理器），对应 Flink 的 MergingWindowSet.java。改了什么：
// 1. key 从 uint32_t 改为 RowContainerStateKey——和 WindowProcessFunction
//    同一原因（类型化状态框架的 key 寻址要求）。
// 2. 新增下方 RowContainerStateKeyHash / RowContainerStateKeyEqual 两个结构：
//    每批算子从 KeySelector 拿到的 key 是"行视图"（指向 key 表里某行的
//    临时指针），缓存里存这些视图需要 hash 和相等比较——都转发到
//    RowContainerStateKey 自带的缓存哈希值和 StateKey::equals 虚函数上。
// 3. 构造函数多了 mapping 句柄注入（原来的旧 stateHandler 路径不存在了）。
// 4. clearCache 语义：批边界必须清缓存——缓存的 key 是行视图，行视图的
//    生命周期只保证到本批结束（批结束后算子可能回收 key 行），视图跨批
//    就是悬垂指针。缓存清除后下一批同 key 来时 initializeCache 会从权威
//    映射状态重新加载。上游有一个缓存不回写的 bug 我们修了（见 cpp 标注）。
class MergingWindowSet {
 public:
  MergingWindowSet(
      std::shared_ptr<MergingWindowAssigner> windowAssigner,
      std::shared_ptr<SessionWindowMappingState> mapping);

  void initializeCache(const RowContainerStateKey& key);

  TimeWindow addWindow(
      const RowContainerStateKey& key,
      TimeWindow newWindow,
      std::shared_ptr<MergingFunction> mergeFunction);

  void retireWindow(const RowContainerStateKey& key, TimeWindow window);

  TimeWindow getStateWindow(const RowContainerStateKey& key, TimeWindow window);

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
      RowContainerStateKey,
      std::set<TimeWindow>,
      /*Hash=*/RowContainerStateKeyHash,
      /*KeyEqual=*/RowContainerStateKeyEqual>
      cachedSortedWindows_;
  std::set<TimeWindow> sortedWindows_;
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
