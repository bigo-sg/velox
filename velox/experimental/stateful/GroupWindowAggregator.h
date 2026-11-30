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
#include <optional>
#include <vector>

#include "velox/experimental/stateful/InternalTimerService.h"
#include "velox/experimental/stateful/KeySelector.h"
#include "velox/experimental/stateful/RowKind.h"
#include "velox/experimental/stateful/StatefulOperator.h"
#include "velox/experimental/stateful/StatefulPlanNode.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/experimental/stateful/Triggerable.h"
#include "velox/experimental/stateful/state/HeapKeyedStateBackend.h"
#include "velox/experimental/stateful/state/StateBackend.h"
#include "velox/experimental/stateful/state/StateKey.h"
#include "velox/experimental/stateful/window/GroupWindowAggsHandler.h"
#include "velox/experimental/stateful/window/GroupWindowAssigner.h"
#include "velox/experimental/stateful/window/Window.h"
#include "velox/experimental/stateful/window/WindowProcessFunction.h"
#include "velox/experimental/stateful/window/WindowTrigger.h"

namespace facebook::velox::stateful {

/// [group-window-agg 代码标注] TimerKey：定时器堆的 key 适配类型（算子侧）。
///
/// 背景：上游框架的 TimerHeapInternalTimer 把 key 作为值成员存放
/// （K key_），堆的上下浮动操作（堆排序的交换）要求这个类型"可赋值"。
/// 但窗口算子用的 key 类型 RowContainerStateKey 是一个不可变的视图
/// 对象（成员都是 const 的，指向 key 表里的某一行），它没有拷贝赋值
/// 运算符，也没有 operator==。
///
/// 这里做了什么：TimerKey 在算子自己的头文件里定义（框架的
/// TimerHeapInternalTimer.h 已经回退到上游原样，一行业务改动都没有），
/// 内部用一个 shared_ptr 持有 const 的 RowContainerStateKey——这样
/// TimerKey 本身是可赋值的（赋值只是复制指针），同时值语义不变（解引用
/// 拿到的还是原来的 key，相等性比较走指针指向的对象）。下面两个模板
/// 特化（HeapTimerHasher 和 HeapTimerEquals）配套地把哈希和相等性路由
/// 到 RowContainerStateKey 自己缓存的哈希值和 StateKey::equals 虚函数
/// 上。MergingWindowSet 的窗口缓存用的是同一套适配思路。
///
/// 为什么不直接改框架：最初的做法是把框架的 TimerHeapInternalTimer.h
/// 里 key_ 改成 shared_ptr<const K>，后来按"算子不改框架"的约束回退了
/// 框架文件，把适配整体移到这里——这就是约束落地的一个实例。
struct TimerKey {
  std::shared_ptr<const RowContainerStateKey> key;

  TimerKey() = default;
  explicit TimerKey(const RowContainerStateKey& k)
      : key(std::make_shared<RowContainerStateKey>(k)) {}

  const RowContainerStateKey& operator*() const {
    return *key;
  }
};

template <>
struct HeapTimerHasher<TimerKey, TimeWindow> {
  size_t operator()(const TimerHeapInternalTimer<TimerKey, TimeWindow>& a) const {
    return bits::hashMix(a.timestamp(), a.key().key->hash());
  }
};

template <>
struct HeapTimerEquals<TimerKey, TimeWindow> {
  bool operator()(
      const TimerHeapInternalTimer<TimerKey, TimeWindow>& a,
      const TimerHeapInternalTimer<TimerKey, TimeWindow>& b) const {
    return a.timestamp() == b.timestamp() &&
        a.key().key->equals(*b.key().key) && a.ns() == b.ns();
  }
};

/// Group-window aggregation with Flink session-window semantics (relevant
/// to Flink AggregateWindowOperator on the MergingWindowProcessFunction
/// path): per (key, state-window) one accumulator row in the typed
/// AggregatingState under the TimeWindow namespace, the session in-flight
/// set in a typed MapState (actual window -> state window, VoidNamespace),
/// and watermark-driven firing - elements accumulate immediately, each
/// element's window registers its end-of-window fire / cleanup timer, and
/// the watermark advancement pops the due timers and emits one INSERT row
/// per non-empty window. Late elements (window end at or before the last
/// watermark) are dropped with a counter; empty windows are suppressed
/// through the non-materializing existence read (user gate 1 decision #11,
/// scheme A); merging windows never let the merge result slip past the
/// watermark (the retained VELOX_CHECK guard, decision #15).
class GroupWindowAggregator
    : public StatefulOperator,
      public Triggerable<TimerKey, TimeWindow> {
 public:
  GroupWindowAggregator(
      std::unique_ptr<GroupWindowAggsHandler> windowAggsHandler,
      std::vector<StatefulOperatorPtr> targets,
      const std::shared_ptr<const GroupWindowAggregationNode>& node);

  /// [group-window-agg 标注] 算子生命周期四件套——对应 Flink
  /// AggregateWindowOperator 的运行时行为（open/processElement/
  /// processWatermark/发射）。initialize 建窗口设施（assigner 按
  /// windowType 分派、InternalTimerService 门面、AfterEndOfWindow 触发器
  /// 上下文）；initializeStateBackend 建 keyed backend＋typed 句柄＋
  /// 窗口进程函数注入；addInput 是主流程（每批逐行：提取 rowtime、
  /// 探测 key、窗口归属、累加、挂 timer、批边界清理）；processWatermark
  /// 先推进算子自持的 lastWatermark（迟到判定读它而非 timer 服务的最早
  /// 待触发视图——Flink currentWatermark 语义对位），再弹到期 timer。
  void initialize() override;

  void initializeStateBackend(StateBackend* stateBackend) override;

  void addInput(StreamElementPtr input) override;

  /// Event-time operator: advances the operator-held last watermark first
  /// (the isWindowLate / trigger decisions read it - C5), then pops the due
  /// timers, then cascades the watermark downstream.
  void processWatermark(int64_t timestamp) override;

  void onEventTime(
      std::shared_ptr<TimerHeapInternalTimer<TimerKey, TimeWindow>>
          timer) override;

  void close() override;

  std::string name() const override {
    return "GroupWindowAggregator";
  }

  /// Test / observability hooks over the in-memory timer queue.
  bool timersEmpty() const {
    return windowTimerService_ == nullptr || windowTimerService_->eventTimeTimerService().empty();
  }

  size_t timersSize() const {
    return windowTimerService_ == nullptr ? 0 : windowTimerService_->eventTimeTimerService().size();
  }

  /// Test / observability hook: the late-element counter (equivalent of
  /// Flink's lateRecordsDroppedRate, carried on the operator).
  uint64_t numLateRecordsDropped() const {
    return numLateRecordsDropped_;
  }

 private:
  /// Step 1: cast + rowKind validation (P0 accepts append-only and INSERT
  /// only; every other kind is a fail-loud L6 rejection).
  void checkInputRowKinds(const StreamRecord& record) const;

  /// The TriggerContext of the AfterEndOfWindow trigger.
  class WindowTriggerContext : public TriggerContext {
   public:
    explicit WindowTriggerContext(GroupWindowAggregator* owner)
        : owner_(owner) {}

    void open() override;

    bool onElement(
        const RowContainerStateKey& key,
        RowVectorPtr row,
        int64_t timestamp,
        TimeWindow window) override;

    bool onProcessingTime(TimeWindow window, int64_t time) override;

    bool onEventTime(TimeWindow window, int64_t time) override;

    void onMerge(const RowContainerStateKey& key, TimeWindow window) override;

    int64_t getCurrentProcessingTime() override;

    /// C5 compensation: the operator-held last watermark, not the timer
    /// service's earliest-pending-timer view.
    int64_t getCurrentWatermark() override;

    void registerProcessingTimeTimer(
        const RowContainerStateKey& key,
        TimeWindow window,
        int64_t time) override;

    void registerEventTimeTimer(
        const RowContainerStateKey& key,
        TimeWindow window,
        int64_t time) override;

    void deleteProcessingTimeTimer(
        const RowContainerStateKey& key,
        TimeWindow window,
        int64_t time) override;

    void deleteEventTimeTimer(
        const RowContainerStateKey& key,
        TimeWindow window,
        int64_t time) override;

    int getShiftTimeZone() override;

    void clear(const RowContainerStateKey& key, TimeWindow window) override;

    StatePtr getPartitionedState(StateDescriptor& stateDescriptor) override;

    void mergePartitionedState(StateDescriptor& stateDescriptor) override;

   private:
    GroupWindowAggregator* owner_;
  };

  /// The FunctionContext of the window process function: routes the
  /// context's state access to the operator's typed handles.
  class WindowContext : public FunctionContext<TimeWindow> {
   public:
    explicit WindowContext(GroupWindowAggregator* owner) : owner_(owner) {}

    const RowContainerStateKey& currentKey() override;

    int64_t currentProcessingTime() override;

    int64_t currentWatermark() override;

    int getShiftTimeZone() override;

    char* getWindowAccumulators(TimeWindow window) override;

    char* getOrCreateWindowAccumulators(TimeWindow window) override;

    void clearWindowState(TimeWindow window) override;

    void clearPreviousState(TimeWindow window) override;

    void clearTrigger(TimeWindow window) override;

    void onMerge(TimeWindow newWindow, std::vector<TimeWindow>& mergedWindows)
        override;

    void deleteCleanupTimer(TimeWindow window) override;

   private:
    GroupWindowAggregator* owner_;
  };

  void registerCleanupTimer(const RowContainerStateKey& key, TimeWindow window);

  /// Emits the window's result row: key columns from the key row container,
  /// aggregate values from the state row, and every declared window
  /// property column from the window (the start / end boundaries; rowtime =
  /// the window's maxTimestamp; the proctime attribute null, the Flink
  /// semantics). Suppressed when the window has no state entry (the D1
  /// existence read).
  void emitWindowResult(const RowContainerStateKey& key, TimeWindow window);

  const std::shared_ptr<const GroupWindowAggregationNode> node_;
  GroupWindowAggsHandler* windowAggsHandler_;

  // Session window facilities, built in initialize() / wired in
  // initializeStateBackend().
  std::shared_ptr<GroupWindowAssigner<TimeWindow>> windowAssigner_;
  std::unique_ptr<WindowProcessFunction<TimeWindow>> windowFunction_;
  std::shared_ptr<WindowTrigger> trigger_;
  std::shared_ptr<WindowTriggerContext> triggerContext_;
  std::shared_ptr<WindowContext> windowContext_;
  std::shared_ptr<InternalTimerService<TimerKey, TimeWindow>>
      windowTimerService_;

  // Typed keyed state, five steps of initializeStateBackend.
  std::unique_ptr<HeapKeyedStateBackend<RowContainerStateKey>> keyedBackend_;
  std::unique_ptr<KeySelector> keySelector_;
  std::shared_ptr<AggregatingState<RowContainerStateKey, TimeWindow>> state_;
  std::shared_ptr<SessionWindowMappingState> mappingState_;

  // The last watermark this operator has processed (C5: the isWindowLate
  // and trigger decisions read it, never the timer service's view).
  // INT64_MIN is Flink InternalTimerServiceImpl's initial watermark: no
  // window is late before the first watermark arrives.
  int64_t lastWatermark_ = INT64_MIN;
  // True while this operator processes a popped timer inside
  // EventTimeTimerService::advanceWatermark: the service serializes queue
  // access with the Triggerable mutex and holds it across the onEventTime
  // callback, so a queue call that re-enters during the callback would
  // deadlock the plain mutex. The cleanup chain of the fired window
  // (clearTrigger -> deleteEventTimeTimer) targets exactly the popped
  // registration - firedTimer_ carries it, and the matching delete is the
  // no-op skip; any other re-entrant queue mutation fails loud (see
  // WindowTriggerContext::registerEventTimeTimer /
  // deleteEventTimeTimer).
  bool inTimerCallback_ = false;
  // The registration whose onEventTime callback is running (see
  // inTimerCallback_); null outside the callback.
  std::shared_ptr<TimerHeapInternalTimer<TimerKey, TimeWindow>>
      firedTimer_;
  // The key whose row / windows the process function operates on (engaged
  // before the first assignStateNamespace / onEventTime of every row and
  // timer).
  std::optional<RowContainerStateKey> currentKey_;
  // The late-element counter (Flink lateRecordsDroppedRate equivalent).
  uint64_t numLateRecordsDropped_ = 0;
};

} // namespace facebook::velox::stateful
