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
#include "velox/experimental/stateful/window/WindowProcessFunction.h"
#include <cstdint>
#include "velox/experimental/stateful/window/GroupWindowAggsHandler.h"
#include "velox/experimental/stateful/window/MergingWindowSet.h"

namespace facebook::velox::stateful {

MergingWindowProcessFunction::MergingWindowProcessFunction(
    std::shared_ptr<MergingWindowAssigner> windowAssigner,
    GroupWindowAggsHandler* windowAggregator,
    int64_t allowedLateness,
    std::shared_ptr<SessionWindowMappingState> mapping)
    : WindowProcessFunction<TimeWindow>(
          windowAssigner,
          windowAggregator,
          allowedLateness),
      mapping_(std::move(mapping)) {}

void MergingWindowProcessFunction::open(
    std::shared_ptr<FunctionContext<TimeWindow>> ctx) {
  WindowProcessFunction<TimeWindow>::open(ctx);
  // The operator injects the typed mapping handle (no
  // getPartitionedState round trip through the state handler).
  mergingWindows_ = std::make_shared<MergingWindowSet>(
      std::dynamic_pointer_cast<MergingWindowAssigner>(windowAssigner_),
      mapping_);
  mergingFunction_ = std::make_shared<MergingFunction>(
      std::make_shared<DefaultAccMergingConsumer>(ctx, windowAggregator_),
      ctx,
      allowedLateness_,
      windowAssigner_->isEventTime());
}

// [group-window-agg 标注] 窗口归属入口（每行数据都走）：对新事件的
// 时间戳做窗口归属判定，返回该事件应该写入的状态窗口列表。
//
// 流程：
//   ① assignWindows(nullptr, timestamp)：拿到该时间戳的初始窗口列表
//     （SESSION：只有一个 [ts, ts+gap)；TUMBLE/HOP：一个或多个覆盖窗口）
//   ② initializeCache(key)：把该 key 的活跃窗口集合从缓存/状态加载好
//   ③ 对每个初始窗口调 addWindow → 合并数学（可能和已有窗口合并成
//     更大的窗口，也可能自成一个新窗口）
//   ④ 迟到过滤：合并后的窗口如果已经迟到（isWindowLate——cleanupTime ≤
//     算子自持的 lastWatermark），撤掉刚插入的映射并跳过——迟到计数加
//     一但不累加不发射（Flink late-fire disabled 语义）
//   ⑤ 收集存活窗口的"实际窗口列表"（reuseActualWindows_）
//   ⑥ 对每个实际窗口查映射（getStateWindow）得到它的状态窗口——返回
//     状态窗口列表（算子的 addInput 用它定位累加器行）
//
// 为什么"归属"和"实际窗口"分两步返回：合并可能改变窗口身份——新事件本来
// 归属 [104,114)，但合并后实际归属 [100,114)（更大的窗口）；算子拿到的是
// 合并后的实际窗口和它对应的状态窗口。
std::vector<TimeWindow> MergingWindowProcessFunction::assignStateNamespace(
    const RowContainerStateKey& key,
    int64_t timestamp) {
  std::vector<TimeWindow> elementWindows =
      windowAssigner_->assignWindows(nullptr, timestamp);
  mergingWindows_->initializeCache(key);
  reuseActualWindows_.clear();
  for (TimeWindow window : elementWindows) {
    // adding the new window might result in a merge, in that case the
    // actualWindow is the merged window and we work with that. If we don't
    // merge then actualWindow == window
    TimeWindow actualWindow =
        mergingWindows_->addWindow(key, window, mergingFunction_);

    // drop if the window is already late
    if (isWindowLate(actualWindow)) {
      mergingWindows_->retireWindow(key, actualWindow);
    } else {
      reuseActualWindows_.push_back(actualWindow);
    }
  }
  // The state windows of the kept actual windows, in the same order; the
  // vector is reserved empty (no pre-filled default TimeWindow(-1, -1)
  // entries - the ghost-window bug: a default-constructed window must never
  // reach state resolution).
  std::vector<TimeWindow> affectedWindows;
  affectedWindows.reserve(reuseActualWindows_.size());
  for (TimeWindow actual : reuseActualWindows_) {
    affectedWindows.push_back(mergingWindows_->getStateWindow(key, actual));
  }
  return affectedWindows;
}

std::vector<TimeWindow> MergingWindowProcessFunction::assignActualWindows() {
  return reuseActualWindows_;
}

// [group-window-agg 标注] 窗口清理（定时器到期发射后的清理调用链）：
// isCleanupTime（当前时间恰好等于该窗口的清理时间——allowedLateness=0
// 下 fire 和 cleanup 是同一个时刻所以只 pop 一次）时执行三步：
//   ① clearTrigger：删触发器状态（AfterEndOfWindow 的 timer 队列条目）
//   ② 查映射找该窗口的状态窗口 → clearWindowState：删累加器行（状态的
//     remove）
//   ③ retireWindow：删映射条目和有序集合条目
// 这样窗口的生命周期完整闭合——数据、映射、定时器三面同步清理。
void MergingWindowProcessFunction::cleanWindowIfNeeded(
    TimeWindow window,
    int64_t currentTime) {
  if (isCleanupTime(window, currentTime)) {
    ctx_->clearTrigger(window);
    TimeWindow stateWindow =
        mergingWindows_->getStateWindow(ctx_->currentKey(), window);
    ctx_->clearWindowState(stateWindow);
    // retire expired window
    mergingWindows_->initializeCache(ctx_->currentKey());
    mergingWindows_->retireWindow(ctx_->currentKey(), window);
    // do not need to clear previous state, previous state is disabled in
    // session window
  }
}

// [group-window-agg 标注] 发射前的存在性探测：查该窗口的状态窗口，
// 经 FunctionContext::getWindowAccumulators（存在性读，miss 返回 nullptr
// 不物化）拿累加器行。null = 空窗口 → 算子不发射（Flink acc == null
// 空窗抑制语义的执行点）。返回非 null = 算子走 emitWindowResult 发射。
char* MergingWindowProcessFunction::prepareAggregateAccumulatorForEmit(
    const RowContainerStateKey& key,
    TimeWindow window) {
  TimeWindow stateWindow = mergingWindows_->getStateWindow(key, window);
  // Existence read: an empty window reports nullptr and never materializes
  // state (the empty-window suppression).
  return ctx_->getWindowAccumulators(stateWindow);
}

void MergingWindowProcessFunction::clearCache() {
  if (mergingWindows_) {
    mergingWindows_->clearCache();
  }
}

void MergingWindowProcessFunction::close() {
  WindowProcessFunction<TimeWindow>::close();
  if (mergingWindows_) {
    mergingWindows_->close();
  }
  mergingFunction_.reset();
  mergingWindows_.reset();
}

DefaultAccMergingConsumer::DefaultAccMergingConsumer(
    std::shared_ptr<FunctionContext<TimeWindow>> ctx,
    GroupWindowAggsHandler* windowAggregator)
    : ctx_(std::move(ctx)), windowAggregator_(windowAggregator) {}

void DefaultAccMergingConsumer::accept(
    TimeWindow stateWindowResult,
    std::vector<TimeWindow> stateWindowsToBeMerged) {
  // The merge result's state window hosts the merged accumulators; a miss
  // materializes a fresh initialized row.
  char* target = ctx_->getOrCreateWindowAccumulators(stateWindowResult);
  for (TimeWindow w : stateWindowsToBeMerged) {
    char* acc = ctx_->getWindowAccumulators(w);
    if (acc != nullptr) {
      windowAggregator_->mergeAccumulators(target, acc);
    }
    // clear merged window
    ctx_->clearWindowState(w);
    ctx_->clearPreviousState(w);
  }
}

} // namespace facebook::velox::stateful
