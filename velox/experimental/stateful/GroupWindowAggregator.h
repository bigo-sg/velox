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
#include "velox/experimental/stateful/state/KeyedStateBackend.h"
#include "velox/experimental/stateful/state/StateBackend.h"
#include "velox/experimental/stateful/state/StateKeyHandle.h"
#include "velox/experimental/stateful/state/TypedState.h"
#include "velox/experimental/stateful/window/GroupWindowAggsHandler.h"
#include "velox/experimental/stateful/window/GroupWindowAssigner.h"
#include "velox/experimental/stateful/window/Window.h"
#include "velox/experimental/stateful/window/WindowProcessFunction.h"
#include "velox/experimental/stateful/window/WindowTrigger.h"

namespace facebook::velox::stateful {

template <>
struct HeapTimerHasher<StateKeyHandle, TimeWindow> {
  size_t operator()(
      const TimerHeapInternalTimer<StateKeyHandle, TimeWindow>& a) const {
    return bits::hashMix(a.timestamp(), a.key().hash());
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
/// watermark) are dropped with a counter; a window without an accumulator
/// emits nothing; merging windows never let the merge result slip past the
/// watermark (a VELOX_CHECK guard).
class GroupWindowAggregator : public StatefulOperator,
                              public Triggerable<StateKeyHandle, TimeWindow> {
 public:
  GroupWindowAggregator(
      std::unique_ptr<GroupWindowAggsHandler> windowAggsHandler,
      std::vector<StatefulOperatorPtr> targets,
      const std::shared_ptr<const GroupWindowAggregationNode>& node);

  void initialize() override;

  void initializeStateBackend(StateBackend* stateBackend) override;

  void addInput(StreamElementPtr input) override;

  /// Advances the operator-held watermark, pops the due timers, then
  /// cascades the watermark downstream.
  void processWatermark(int64_t timestamp) override;

  /// Releases the state handles while the owned keyed state backend is still
  /// open, then closes the backend while the aggregate handler is still
  /// alive, then releases the remaining members. Safe to call more than
  /// once.
  void close() override;

  /// Calls close(): close() is not guaranteed to run before destruction.
  ~GroupWindowAggregator() override;

  std::string name() const override {
    return "GroupWindowAggregator";
  }

  void onEventTime(
      std::shared_ptr<TimerHeapInternalTimer<StateKeyHandle, TimeWindow>> timer)
      override;

  /// Test / observability hooks over the in-memory timer queue.
  bool timersEmpty() const {
    return windowTimerService_ == nullptr ||
        windowTimerService_->eventTimeTimerService().empty();
  }

  size_t timersSize() const {
    return windowTimerService_ == nullptr
        ? 0
        : windowTimerService_->eventTimeTimerService().size();
  }

  /// Test / observability hook: the late-element counter (equivalent of
  /// Flink's lateRecordsDroppedRate, carried on the operator).
  uint64_t numLateRecordsDropped() const {
    return numLateRecordsDropped_;
  }

 private:
  /// The operator accepts append-only input; every other row kind is
  /// rejected.
  void checkInputRowKinds(const StreamRecord& record) const;

  /// The TriggerContext of the AfterEndOfWindow trigger.
  class WindowTriggerContext : public TriggerContext {
   public:
    explicit WindowTriggerContext(GroupWindowAggregator* owner)
        : owner_(owner) {}

    void open() override;

    bool onElement(
        const StateKeyHandle& key,
        RowVectorPtr row,
        int64_t timestamp,
        TimeWindow window) override;

    bool onProcessingTime(TimeWindow window, int64_t time) override;

    bool onEventTime(TimeWindow window, int64_t time) override;

    void onMerge(const StateKeyHandle& key, TimeWindow window) override;

    int64_t getCurrentProcessingTime() override;

    /// The operator-held last watermark, not the timer service's
    /// earliest-pending-timer view.
    int64_t getCurrentWatermark() override;

    void registerProcessingTimeTimer(
        const StateKeyHandle& key,
        TimeWindow window,
        int64_t time) override;

    void registerEventTimeTimer(
        const StateKeyHandle& key,
        TimeWindow window,
        int64_t time) override;

    void deleteProcessingTimeTimer(
        const StateKeyHandle& key,
        TimeWindow window,
        int64_t time) override;

    void deleteEventTimeTimer(
        const StateKeyHandle& key,
        TimeWindow window,
        int64_t time) override;

    int getShiftTimeZone() override;

    void clear(const StateKeyHandle& key, TimeWindow window) override;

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

    const StateKeyHandle& currentKey() override;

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

  void registerCleanupTimer(const StateKeyHandle& key, TimeWindow window);

  /// Emits the window's result row; suppressed when the window has no
  /// state entry.
  void emitWindowResult(const StateKeyHandle& key, TimeWindow window);

  const std::shared_ptr<const GroupWindowAggregationNode> node_;
  GroupWindowAggsHandler* windowAggsHandler_;

  // Session window facilities, built in initialize() / wired in
  // initializeStateBackend().
  std::shared_ptr<GroupWindowAssigner<TimeWindow>> windowAssigner_;
  std::unique_ptr<WindowProcessFunction<TimeWindow>> windowFunction_;
  std::shared_ptr<WindowTrigger> trigger_;
  std::shared_ptr<WindowTriggerContext> triggerContext_;
  std::shared_ptr<WindowContext> windowContext_;
  std::shared_ptr<InternalTimerService<StateKeyHandle, TimeWindow>>
      windowTimerService_;

  // The keyed state backend lives in the StatefulOperator base slot, so that
  // the base close lifecycle and the checkpoint walk reach it through
  // ownedKeyedStateBackend().

  // Typed keyed state, built in initializeStateBackend().
  std::unique_ptr<KeySelector> keySelector_;
  std::shared_ptr<TypedAggregatingState<TimeWindow>> state_;
  std::shared_ptr<SessionWindowMappingState> mappingState_;

  // The last watermark this operator has processed; the lateness and
  // trigger decisions read it, never the timer service's view. INT64_MIN
  // (Flink's initial watermark): no window is late before the first
  // watermark arrives.
  int64_t lastWatermark_ = INT64_MIN;
  // True inside onEventTime, which runs under the timer service's queue
  // lock: a re-entrant queue mutation would deadlock, so it fails loud
  // except for deleting the fired registration itself.
  bool inTimerCallback_ = false;
  // The registration whose onEventTime callback is running.
  std::shared_ptr<TimerHeapInternalTimer<StateKeyHandle, TimeWindow>>
      firedTimer_;
  // The key whose row / windows the process function operates on (engaged
  // before the first assignStateNamespace / onEventTime of every row and
  // timer).
  std::optional<StateKeyHandle> currentKey_;
  // The late-element counter (Flink lateRecordsDroppedRate equivalent).
  uint64_t numLateRecordsDropped_ = 0;
};

} // namespace facebook::velox::stateful
