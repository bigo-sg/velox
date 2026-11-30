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
#include "velox/experimental/stateful/window/MergingWindowSet.h"
#include <cstdint>
#include "velox/experimental/stateful/window/TimeWindowUtil.h"
#include "velox/experimental/stateful/window/WindowProcessFunction.h"

namespace facebook::velox::stateful {

MergingWindowSet::MergingWindowSet(
    std::shared_ptr<MergingWindowAssigner> windowAssigner,
    std::shared_ptr<SessionWindowMappingState> mapping)
    : windowAssigner_(std::move(windowAssigner)),
      mapping_(std::move(mapping)),
      cachedSortedWindows_(MAPPING_CACHE_SIZE) {}

// [group-window-agg 标注] 窗口缓存初始化（每批每 key 首次到达时调）：
// 缓存命中（本批同 key 已来过）→ 直接用缓存的有序窗口集合。缓存未命中
// （本 key 本批首见）→ 从权威映射状态（MapState，存"实际窗口到状态窗口"
// 的键值对）加载该 key 的全部活跃窗口，放进 std::set（有序、红黑树，后续
// mergeWindows 的 ceiling/floor 查找依赖有序性），缓存起来。
// 为什么需要缓存：同一批里同 key 多行会反复调 initializeCache，每次都从
// 状态表加载太贵；批内缓存足够（批边界 clearCache 清掉——行视图的生命
// 周期到批结束）。
void MergingWindowSet::initializeCache(const RowContainerStateKey& key) {
  auto sortedWindowsItr = cachedSortedWindows_.find(key);
  if (sortedWindowsItr == cachedSortedWindows_.end()) {
    sortedWindows_ = std::set<TimeWindow>();
    std::map<TimeWindow, TimeWindow> keyValues =
        mapping_->entries(key, VoidNamespace::instance());
    for (auto [windowKey, value] : keyValues) {
      sortedWindows_.insert(windowKey);
    }
    cachedSortedWindows_.set(key, sortedWindows_);
  } else {
    // if the cache is not empty, we can use the cached sorted windows
    sortedWindows_ = sortedWindowsItr->second;
  }
}

// [group-window-agg 标注] 窗口合并核心（每个事件都走——SESSION 的
// 归属判定＋状态迁移全在这一个方法里）。返回值是该事件归属的最终窗口。
//
// 完整流程（七步）：
//   ① mergeWindows(newWindow, sortedWindows_, collector)：SessionWindowAssigner
//     在有序集合里找到与新窗口 [ts, ts+gap) 相交的已有窗口（最多两个：
//     ceiling 和 floor——一个在上方一个在下方，因为集合里的窗口两两不相交
//     且每个窗口跨度 ≥ gap）。每个相交簇输出一个"合并结果窗口"（cover：
//     所有成员窗口的并集）到 collector。
//   ② 遍历每个合并簇：判断新窗口是否被合并（是→resultWindow 改为合并结果
//     窗口；新窗口和自己不算合并——单独一个窗口进集合不调 mergeFunction）。
//   ③ 选一个"状态窗口"：从簇里任取一个成员，查它的映射（它当前用的是哪
//     个状态窗口的累加器）。合并后整个簇统一用这一个状态窗口——多个窗口
//     共享一个累加器。
//   ④ 逐成员迁移：删成员的映射（实际窗口→状态窗口）和集合条目，收集它们
//     的旧状态窗口号（不含目标状态窗口自己）。
//   ⑤ 建新映射：合并结果窗口 → 目标状态窗口。集合里删旧窗口、插合并
//     结果窗口。
//   ⑥ 调 mergeFunction->merge(mergeResult, mergedWindows, stateNamespace,
//     mergedStateWindows)：把旧窗口的累加器逐个折进目标状态窗口的累加器
//     （这是 GroupWindowAggsHandler::mergeRow 的触发点——真正做 COUNT/SUM
//     合并的地方）；同时由 MergingFunction 清旧窗口的定时器（删 fire 和
//     cleanup timer——防止旧窗口到期时误发射）。
//   ⑦ 如果新窗口没合并任何已有窗口（collector 空）→ 新窗口自己一个映射
//     （实际窗口=状态窗口）插进集合。后续事件来了才会和它合并。
//
// 一个事件合并时的例子（gap=10，key=k1）：
//   已有集合：[100,110) → 状态窗口 [100,110)（累积了 count=2）
//   新事件 ts=104 → 新窗口 [104,114)
//   mergeWindows 找到 [100,110) 和 [104,114) 相交 → 合并结果 [100,114)
//   ④ 删 [100,110) 的映射；⑤ 建 [100,114)→[100,110)（沿用旧累加器）
//   ⑥ mergeFunction 把... 这里只有一个成员没有别人要折进来所以不调 merge
//   ⑦（新窗口自己不合并的情况走这里）
//   下一个事件 ts=108 → 新窗口 [108,118) → 和 [100,114) 合并 → [100,118)
//   ...
//   结果：所有间隔 < gap 的事件共享一个不断扩张的会话窗口，直到间隔 ≥ gap
//   才拆开成独立会话。
TimeWindow MergingWindowSet::addWindow(
    const RowContainerStateKey& key,
    TimeWindow newWindow,
    std::shared_ptr<MergingFunction> mergeFunction) {
  MergeResultCollector collector;
  windowAssigner_->mergeWindows(newWindow, sortedWindows_, collector);

  TimeWindow resultWindow = newWindow;
  bool isNewWindowMerged = false;

  // perform the merge
  for (auto [mergeResult, mergedWindows] : collector.mergeResults()) {
    // if our new window is in the merged windows make the merge result the
    // result window
    if (mergedWindows.erase(newWindow)) {
      isNewWindowMerged = true;
      resultWindow = mergeResult;
    }

    // if our new window is the same as a pre-existing window, nothing to do
    if (mergedWindows.empty()) {
      continue;
    }

    // pick any of the merged windows and choose that window's state window
    // as the state window for the merge result. Every merged window comes
    // from the sorted window set, whose windows always have a mapping entry.
    auto mergedStateNamespaceOpt =
        mapping_->get(key, VoidNamespace::instance(), *mergedWindows.begin());
    VELOX_CHECK(
        mergedStateNamespaceOpt.has_value(),
        "merge-state window lookup missed for window {}",
        mergedWindows.begin()->toString());
    TimeWindow mergedStateNamespace = *mergedStateNamespaceOpt;

    // figure out the state windows that we are merging
    std::vector<TimeWindow> mergedStateWindows;
    for (TimeWindow mergedWindow : mergedWindows) {
      if (auto res =
              mapping_->get(key, VoidNamespace::instance(), mergedWindow)) {
        mapping_->remove(key, VoidNamespace::instance(), mergedWindow);
        sortedWindows_.erase(mergedWindow);
        // don't put the target state window into the merged windows
        if (!(*res == mergedStateNamespace)) {
          mergedStateWindows.push_back(*res);
        }
      }
    }

    mapping_->put(
        key, VoidNamespace::instance(), mergeResult, mergedStateNamespace);
    sortedWindows_.insert(mergeResult);

    // don't merge the new window itself, it never had any state associated with
    // it i.e. if we are only merging one pre-existing window into itself
    // without extending the pre-existing window
    if (!(mergedWindows.find(mergeResult) != mergedWindows.end() &&
          mergedWindows.size() == 1)) {
      mergeFunction->merge(
          mergeResult, mergedWindows, mergedStateNamespace, mergedStateWindows);
    }
  }

  // [group-window-agg 代码标注] 这里修了第二个上游潜伏缺陷：原实现
  // 把 in-flight 窗口集作为成员拷贝缓存起来，但改完之后从不写回缓存——
  // 同一批里同 key 的第二行来初始化缓存时读到的还是旧快照，本行刚发生的
  // 合并对下一行不可见，同批同 key 的合并会丢失。现在每次 addWindow 改完
  // 后都把新集合写回缓存。
  // The in-flight set of this key is a member copy of the cached snapshot;
  // write it back so the next initializeCache of the same batch (another
  // row of the same key) sees this row's windows. The mapping state carries
  // the authoritative (actual -> state) pairs across batches.
  cachedSortedWindows_.set(key, sortedWindows_);

  // the new window created a new, self-contained window without merging
  if (collector.mergeResults().empty() ||
      (resultWindow == newWindow && !isNewWindowMerged)) {
    mapping_->put(key, VoidNamespace::instance(), resultWindow, resultWindow);
    sortedWindows_.insert(resultWindow);
    cachedSortedWindows_.set(key, sortedWindows_);
  }

  return resultWindow;
}

TimeWindow MergingWindowSet::getStateWindow(
    const RowContainerStateKey& key,
    TimeWindow window) {
  // Callers pass windows that addWindow just mapped, so a miss here is a
  // bookkeeping bug, not an expected miss.
  auto result = mapping_->get(key, VoidNamespace::instance(), window);
  VELOX_CHECK(
      result.has_value(),
      "state window lookup missed for window {}",
      window.toString());
  return *result;
}

// [group-window-标注] 窗口退场：从映射和有序集合里删掉一个窗口。谁调：
// ① 迟到窗口的丢弃路径（assignStateNamespace 判 isWindowLate 后调这里把
// 刚插入的新窗口撤掉）；② cleanWindowIfNeeded 里清理过期窗口。删的是
// "实际窗口→状态窗口"的映射——累加器的删除由算子侧的 clearWindowState 做。
void MergingWindowSet::retireWindow(
    const RowContainerStateKey& key,
    TimeWindow window) {
  mapping_->remove(key, VoidNamespace::instance(), window);
  VELOX_CHECK(
      sortedWindows_.erase(window),
      "Window " + window.toString() + " is not in in-flight window set.");
  cachedSortedWindows_.set(key, sortedWindows_);
}

void MergingWindowSet::clearCache() {
  cachedSortedWindows_.clear();
  sortedWindows_.clear();
}

void MergingWindowSet::close() {
  clearCache();
  // Dead path by design - do not wire it back on. Nothing reaches this method
  // today: the operator tears windowFunction_ down via unique_ptr::reset
  // (destructor only, no close() call). And if this were ever called, the
  // clear() below would wipe the authoritative (actual -> state) window
  // mapping of EVERY key at once - the per-window retireWindow() is the only
  // sanctioned removal during the operator lifetime (CODE_REVIEW r1 item 4,
  // annotation-only fix; removing the call is deferred to a later round).
  mapping_->clear();
}

MergingFunction::MergingFunction(
    std::shared_ptr<DefaultAccMergingConsumer> accMergingConsumer,
    std::shared_ptr<FunctionContext<TimeWindow>> ctx,
    int64_t allowedLateness,
    bool isEventTime)
    : accMergingConsumer_(std::move(accMergingConsumer)),
      ctx_(std::move(ctx)),
      allowedLateness_(allowedLateness),
      isEventTime_(isEventTime) {}

void MergingFunction::merge(
    TimeWindow mergeResult,
    std::set<TimeWindow>& mergedWindows,
    TimeWindow stateWindowResult,
    std::vector<TimeWindow>& stateWindowsToBeMerged) {
  int64_t mergeResultMaxTs = TimeWindowUtil::toEpochMillsForTimer(
      mergeResult.maxTimestamp(), ctx_->getShiftTimeZone());
  // The merge guard kept as a fail-loud VELOX_CHECK (user gate 1 decision
  // #15): a merging window may not become earlier than the current
  // watermark - same observable behavior as Flink's
  // UnsupportedOperationException.
  VELOX_CHECK(
      !(isEventTime_ &&
        mergeResultMaxTs + allowedLateness_ <= ctx_->currentWatermark()),
      std::string(
          "The end timestamp of an "
          "event-time window cannot become earlier than the current watermark "
          "by merging. Current watermark: ") +
          std::to_string(ctx_->currentWatermark()) + std::string(" window: ") +
          mergeResult.toString());
  VELOX_CHECK(
      !(!isEventTime_ && mergeResultMaxTs <= ctx_->currentProcessingTime()),
      std::string(
          "The end timestamp of a "
          "processing-time window cannot become earlier than the current processing time "
          "by merging. Current processing time: ") +
          std::to_string(ctx_->currentProcessingTime()) +
          std::string(" window: ") + mergeResult.toString());

  ctx_->onMerge(mergeResult, stateWindowsToBeMerged);

  // clear registered timers
  for (TimeWindow m : mergedWindows) {
    ctx_->clearTrigger(m);
    ctx_->deleteCleanupTimer(m);
  }

  // merge the merged state windows into the newly resulting state window
  if (!stateWindowsToBeMerged.empty()) {
    accMergingConsumer_->accept(stateWindowResult, stateWindowsToBeMerged);
  }
}

} // namespace facebook::velox::stateful
