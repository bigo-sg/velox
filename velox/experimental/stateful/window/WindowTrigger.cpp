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
#include "velox/experimental/stateful/window/WindowTrigger.h"
#include <cstdint>
#include "velox/experimental/stateful/window/TimeWindowUtil.h"

namespace facebook::velox::stateful {

int64_t WindowTrigger::triggerTime(TimeWindow window) {
  return TimeWindowUtil::toEpochMillsForTimer(
      window.maxTimestamp(), ctx_->getShiftTimeZone());
}

// [group-window-agg 标注] AfterEndOfWindow 触发器（Flink
// AfterEndOfWindowTrigger 的对位）：onElement 时注册 fire timer 在
// 窗口的 maxTimestamp（= end - 1，Flink 的触发时刻语义），onEventTime
// 判断"当前时间恰好等于触发时间"返回 true 触发发射，clear 删 timer
// （合并窗口时由 MergingFunction 调 onMerge→clear 把被合并窗口的 timer
// 清掉）。key 参数从 uint32_t 改为 RowContainerStateKey（类型化框架的
// key 寻址要求，说明见 WindowTrigger.h 标注）。
void AfterEndOfWindow::open(std::shared_ptr<TriggerContext> ctx) {
  ctx_ = ctx;
}

bool AfterEndOfWindow::onElement(
    const RowContainerStateKey& key,
    RowVectorPtr element,
    int64_t timestamp,
    TimeWindow window) {
  if (triggerTime(window) <= ctx_->getCurrentWatermark()) {
    // if the watermark is already past the window fire immediately
    return true;
  } else {
    ctx_->registerEventTimeTimer(key, window, triggerTime(window));
    return false;
  }
}

bool AfterEndOfWindow::onProcessingTime(TimeWindow window, int64_t time) {
  return false;
}

bool AfterEndOfWindow::onEventTime(TimeWindow window, int64_t time) {
  return time == triggerTime(window);
}

void AfterEndOfWindow::clear(
    const RowContainerStateKey& key,
    TimeWindow window) {
  ctx_->deleteEventTimeTimer(key, window, triggerTime(window));
}

bool AfterEndOfWindow::canMerge() {
  return true;
}

void AfterEndOfWindow::onMerge(
    const RowContainerStateKey& key,
    TimeWindow window,
    std::shared_ptr<TriggerContext> mergeContext) {
  ctx_->registerEventTimeTimer(key, window, triggerTime(window));
}

} // namespace facebook::velox::stateful
