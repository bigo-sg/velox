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

#include "velox/experimental/stateful/state/State.h"
#include "velox/experimental/stateful/state/StateDescriptor.h"
#include "velox/experimental/stateful/state/StateKey.h"
#include "velox/experimental/stateful/window/Window.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::stateful {

class TriggerContext;

/// This class is relevant to Flink WindowTrigger.
// [group-window-agg 代码标注] 触发器接口的 key 参数从 uint32_t 改为
// RowContainerStateKey——和 WindowProcessFunction.h 的 FunctionContext 改动是
// 同一个原因：类型化状态框架要求 key 是"key 行视图"才能在状态表里寻址条目，
// uint32_t 没有 key 行、没有 StateKey 接口实现（equals/hash），状态表定位不了
// 任何条目。AfterEndOfWindow（窗口结束触发器）是本算子唯一的实现，语义和
// Flink 的 AfterEndOfWindowTrigger 一一对应：onElement 注册 fire timer，
// onEventTime 判断"到窗口结束时间没有"返回 true 触发发射，clear 删 timer。
// 接口本身的四个方法名和时序（onElement / onEventTime / onMerge / clear）
// 与 Flink Trigger 对齐，未改时序语义。
class WindowTrigger {
 public:
  virtual void open(std::shared_ptr<TriggerContext> ctx) = 0;

  virtual bool onElement(
      const RowContainerStateKey& key,
      RowVectorPtr element,
      int64_t timestamp,
      TimeWindow window) = 0;

  virtual bool onProcessingTime(TimeWindow window, int64_t time) = 0;

  virtual bool onEventTime(TimeWindow window, int64_t time) = 0;

  virtual bool canMerge() {
    return false;
  }

  // Use TriggerContext instead of OnMergeContext.
  virtual void onMerge(
      const RowContainerStateKey& key,
      TimeWindow window,
      std::shared_ptr<TriggerContext> mergeContext) = 0;

  virtual void clear(const RowContainerStateKey& key, TimeWindow window) = 0;

  virtual int64_t triggerTime(TimeWindow window);

 protected:
  std::shared_ptr<TriggerContext> ctx_;
};

class AfterEndOfWindow : public WindowTrigger {
 public:
  void open(std::shared_ptr<TriggerContext> ctx);

  bool onElement(
      const RowContainerStateKey& key,
      RowVectorPtr element,
      int64_t timestamp,
      TimeWindow window) override;

  bool onProcessingTime(TimeWindow window, int64_t time) override;

  bool onEventTime(TimeWindow window, int64_t time) override;

  void clear(const RowContainerStateKey& key, TimeWindow window) override;

  bool canMerge() override;

  void onMerge(
      const RowContainerStateKey& key,
      TimeWindow window,
      std::shared_ptr<TriggerContext> mergeContext) override;
};

class TriggerContext : public std::enable_shared_from_this<TriggerContext> {
 public:
  virtual void open() = 0;

  virtual bool onElement(
      const RowContainerStateKey& key,
      RowVectorPtr row,
      int64_t timestamp,
      TimeWindow window) = 0;

  virtual bool onProcessingTime(TimeWindow window, int64_t time) = 0;

  virtual bool onEventTime(TimeWindow window, int64_t time) = 0;

  virtual void onMerge(const RowContainerStateKey& key, TimeWindow window) = 0;

  virtual int64_t getCurrentProcessingTime() = 0;

  virtual int64_t getCurrentWatermark() = 0;

  // TODO: support it
  // MetricGroup getMetricGroup()
  virtual void registerProcessingTimeTimer(
      const RowContainerStateKey& key,
      TimeWindow window,
      int64_t time) = 0;

  virtual void registerEventTimeTimer(
      const RowContainerStateKey& key,
      TimeWindow window,
      int64_t time) = 0;

  virtual void deleteProcessingTimeTimer(
      const RowContainerStateKey& key,
      TimeWindow window,
      int64_t time) = 0;

  virtual void deleteEventTimeTimer(
      const RowContainerStateKey& key,
      TimeWindow window,
      int64_t time) = 0;

  virtual int getShiftTimeZone() = 0;

  virtual void clear(const RowContainerStateKey& key, TimeWindow window) = 0;

  virtual StatePtr getPartitionedState(StateDescriptor& stateDescriptor) = 0;

  virtual void mergePartitionedState(StateDescriptor& stateDescriptor) = 0;
};
} // namespace facebook::velox::stateful
