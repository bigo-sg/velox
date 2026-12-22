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

#include <algorithm>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "velox/exec/AggregateInfo.h"
#include "velox/exec/Operator.h"
#include "velox/experimental/stateful/EmptyOperator.h"
#include "velox/experimental/stateful/InternalTimerService.h"
#include "velox/experimental/stateful/KeySelector.h"
#include "velox/experimental/stateful/ProcessingTimeScheduler.h"
#include "velox/experimental/stateful/StatefulOperator.h"
#include "velox/experimental/stateful/StatefulPlanNode.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/experimental/stateful/TimerHeapInternalTimer.h"
#include "velox/experimental/stateful/Triggerable.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/WindowAggregatorHopMerge.h"
#include "velox/experimental/stateful/state/Namespace.h"
#include "velox/experimental/stateful/state/State.h"
#include "velox/experimental/stateful/state/StateKeyHandle.h"
#include "velox/experimental/stateful/state/TypedState.h"
#include "velox/experimental/stateful/window/WindowNamespace.h"
#include "velox/experimental/stateful/window/WindowSliceAssigner.h"

namespace facebook::velox::stateful {

/// Processing-time scheduler handed to the framework's InternalTimerService.
/// The service owns the pending processing-time timers (its heap, deduplicated
/// by key, namespace and timestamp) and asks this scheduler to call it back at
/// the next due time. Operator state is single-threaded on the task thread, so
/// the callback must not run on a scheduler thread: registerTimer only arms
/// the wake-up that asks Java to drain the task, and runDue() delivers the
/// stored callback once the task thread runs (Flink defers processing-time
/// callbacks into the task mailbox the same way).
class TaskThreadProcessingTimeScheduler : public ProcessingTimeScheduler {
 public:
  explicit TaskThreadProcessingTimeScheduler(
      std::function<void(int64_t)> wakeUp)
      : wakeUp_(std::move(wakeUp)) {}

  std::optional<std::string> registerTimer(
      int64_t timestamp,
      ProcessingTimerTask target) override {
    task_ = std::move(target);
    armedDueTs_ = timestamp;
    wakeUp_(timestamp);
    return std::nullopt;
  }

  void close() override {
    task_.reset();
    armedDueTs_ = std::numeric_limits<int64_t>::max();
  }

  /// Task thread only: delivers the stored callback when it is due. The
  /// callback drains the service's due timers and registers the next head,
  /// so this loops until the next pending wake-up is in the future.
  void runDue(int64_t now) {
    while (task_.has_value() && armedDueTs_ <= now) {
      auto task = std::move(task_).value();
      task_.reset();
      armedDueTs_ = std::numeric_limits<int64_t>::max();
      task();
    }
  }

  int64_t armedDueTs() const {
    return armedDueTs_;
  }

 private:
  std::function<void(int64_t)> wakeUp_;
  std::optional<ProcessingTimerTask> task_;
  int64_t armedDueTs_ = std::numeric_limits<int64_t>::max();
};

/// The state key of a window timer, as the bytes the key serializer
/// encodes it with. A key handle is valid only inside the batch it was
/// probed in, and a window timer outlives its batch: the key leaves the
/// batch serialized (the framework's rule for data that must outlive the
/// batch) and is constructed again when the timer fires. Flink's timers
/// hold a copy of the serialized key the same way.
class SerializedStateKey {
 public:
  SerializedStateKey() = default;

  explicit SerializedStateKey(std::string bytes)
      : bytes_(std::move(bytes)), hash_(std::hash<std::string>{}(bytes_)) {}

  uint64_t hash() const {
    return hash_;
  }

  /// Equality of the key bytes.
  bool equals(const SerializedStateKey& other) const {
    return bytes_ == other.bytes_;
  }

  friend bool operator==(
      const SerializedStateKey& a,
      const SerializedStateKey& b) {
    return a.equals(b);
  }

  friend bool operator!=(
      const SerializedStateKey& a,
      const SerializedStateKey& b) {
    return !(a == b);
  }

  const std::string& bytes() const {
    return bytes_;
  }

 private:
  std::string bytes_;
  uint64_t hash_{0};
};

/// Timer hashing for the serialized state key: the framework's
/// HeapTimerHasher hashMixes (timestamp, key) and is written for
/// uint64-convertible keys; this key hashes through its cached hash. The
/// specialization lives with the operator, not the framework headers.
template <typename N>
struct HeapTimerHasher<SerializedStateKey, N> {
  size_t operator()(
      const TimerHeapInternalTimer<SerializedStateKey, N>& a) const {
    return bits::hashMix(a.timestamp(), a.key().hash());
  }
};

/// The event-time progress of a key-group range: the last watermark a
/// subtask had advanced to when it took the snapshot, and the key groups
/// its state covered.
struct KeyGroupProgress {
  uint32_t startKeyGroup;
  uint32_t numKeyGroups;
  int64_t progress;
};

/// The plan-side operator of WindowAggregator. Besides standing in for the
/// wrapped operator, it carries the operator's firing progress in the
/// checkpoint records: the keyed state keeps the slices a fired HOP
/// window leaves behind, and a restore needs the progress to tell the
/// windows that already fired from the ones still pending.
/// A scale-down restore hands this operator the records of several former
/// subtasks. The progress travels per key-group range, because those
/// subtasks need not have advanced to the same watermark: with a single
/// value for all of them, either the windows a subtask ahead of the others
/// had already fired reopen, or the windows still pending at a subtask
/// behind close. A record without a range was written before ranges were
/// kept and stands for every key group.
class WindowAggPlanOperator : public EmptyOperator {
 public:
  WindowAggPlanOperator(
      int32_t operatorId,
      exec::DriverCtx* driverCtx,
      const core::PlanNodePtr& node)
      : EmptyOperator(operatorId, driverCtx, node) {}

  /// The reader yields the progress by ranges of key groups at equal
  /// progress; the writer applies the ranges of the restored records, once.
  void setProgressAccessors(
      std::function<std::vector<KeyGroupProgress>()> reader,
      std::function<void(std::vector<KeyGroupProgress>)> writer) {
    progressReader_ = std::move(reader);
    progressWriter_ = std::move(writer);
  }

  std::vector<std::string> snapshotState(int64_t /*checkpointId*/) override {
    std::vector<std::string> records;
    for (const auto& range : progressReader_()) {
      records.push_back(
          recordPrefix() + std::to_string(range.startKeyGroup) + ":" +
          std::to_string(range.numKeyGroups) + ":" +
          std::to_string(range.progress));
    }
    return records;
  }

  void restoreState(
      const std::vector<std::string>& checkpointRecords) override {
    std::vector<KeyGroupProgress> ranges;
    for (const auto& record : checkpointRecords) {
      if (auto range = progressOf(record)) {
        ranges.push_back(*range);
      }
    }
    if (!ranges.empty()) {
      progressWriter_(std::move(ranges));
    }
  }

 private:
  // The records of the task's checkpoint walk are broadcast to every
  // operator: the plan node id picks this operator's own records out (one
  // per former subtask on a scale-down restore), and a record without the
  // keyed backend's envelope is skipped by the backend's routing.
  std::string recordPrefix() const {
    return "VS_WINDOW_PROGRESS:" + planNodeId() + ":";
  }

  // A record is "<start>:<count>:<progress>". The records of an earlier
  // version carry the progress alone and stand for every key group.
  std::optional<KeyGroupProgress> progressOf(const std::string& record) const {
    const auto prefix = recordPrefix();
    if (record.compare(0, prefix.size(), prefix) != 0) {
      return std::nullopt;
    }
    const auto body = std::string_view(record).substr(prefix.size());
    const auto first = body.find(':');
    if (first == std::string_view::npos) {
      return KeyGroupProgress{
          0,
          std::numeric_limits<uint32_t>::max(),
          std::stoll(std::string(body))};
    }
    const auto second = body.find(':', first + 1);
    VELOX_CHECK_NE(
        second, std::string_view::npos, "malformed window progress record");
    return KeyGroupProgress{
        static_cast<uint32_t>(std::stoul(std::string(body.substr(0, first)))),
        static_cast<uint32_t>(std::stoul(
            std::string(body.substr(first + 1, second - first - 1)))),
        std::stoll(std::string(body.substr(second + 1)))};
  }

  std::function<std::vector<KeyGroupProgress>()> progressReader_;
  std::function<void(std::vector<KeyGroupProgress>)> progressWriter_;
};

/// Streaming window TVF aggregation (TUMBLE / HOP) over the keyed state
/// backend, the counterpart of Flink's WindowAggOperator with a tumbling
/// or hopping window assigner. The grouping key row is the state key and
/// the slice end is the state namespace, as in Flink. A TUMBLE window is
/// one slice; a HOP window covers several slices that merge when the
/// window fires. A window that received data registers one timer per
/// (key, window): event-time timers are
/// dispatched by InternalTimerService::advanceWatermark to onEventTime(),
/// processing-time timers to onProcessingTime() on the task thread. The
/// timers are not persisted; completeRestore() re-registers them from the
/// live state entries. The timer key outlives the batch that produced it,
/// so it is the serialized state key.
class WindowAggregator : public StatefulOperator,
                         public Triggerable<SerializedStateKey, SliceEndNs> {
 public:
  WindowAggregator(
      std::vector<StatefulOperatorPtr> targets,
      std::shared_ptr<const StreamWindowAggregationNode> node,
      exec::DriverCtx* driverCtx);

  /// Closes the operator. close() is not guaranteed to run before the
  /// operator is destroyed (a failed task is destroyed without it), and
  /// the keyed state reaches into this operator's members, so the backend
  /// must be closed here as well (see StatefulOperator).
  ~WindowAggregator() override;

  void initialize() override;

  /// Builds the keyed state backend from the plan's StateKeySpec and
  /// registers the aggregating state on it; the task then restores into
  /// that state before completeRestore().
  void initializeStateBackend(StateBackend* stateBackend) override;

  /// End of the restore walk: the backend is running and every restored
  /// entry is in place, so the window timers - which are not persisted -
  /// are re-registered from the live entries here. The task calls this
  /// with or without a checkpoint, so a fresh and a restored operator
  /// take the same path.
  void completeRestore() override;

  void addInput(StreamElementPtr input) override;

  void advance() override;

  void close() override;

  std::string name() const override {
    return "WindowAggregator";
  }

  /// Fires all windows whose dueTs <= watermark, then propagates the
  /// watermark downstream. Fire precedes propagation (Flink semantics).
  void processWatermark(int64_t timestamp) override;

  /// Event-time timer dispatch: one due (key, window) timer from the
  /// InternalTimerService's event-time queue (drained by advanceWatermark).
  void onEventTime(
      std::shared_ptr<TimerHeapInternalTimer<SerializedStateKey, SliceEndNs>>
          timer) override;

  /// Processing-time timer dispatch: one due (key, window) timer from the
  /// InternalTimerService, delivered on the task thread through
  /// TaskThreadProcessingTimeScheduler.
  void onProcessingTime(
      std::shared_ptr<TimerHeapInternalTimer<SerializedStateKey, SliceEndNs>>
          timer) override;

  /// Processing-time tick on the task thread: StatefulTask::next invokes
  /// this on its drains. Every pending processing-time timer whose due
  /// time has passed fires here.
  void checkWatermarkStatus(int64_t now) override;

  /// Rows dropped by the late check (every owning window fired).
  uint64_t lateDroppedRows() const {
    return lateDroppedRows_;
  }

  /// Test/diagnostic: the due time of the currently armed proc-time
  /// wake-up, or int64 max when none is armed.
  int64_t armedWakeUpDueTs() const {
    return wakeUpScheduler_ ? wakeUpScheduler_->armedDueTs()
                            : std::numeric_limits<int64_t>::max();
  }

  /// Re-registers the window timers from the live state entries.
  /// completeRestore() calls it once the backend is running.
  void rebuildFireIndex();

  KeyedStateBackend& keyedStateBackend() {
    return *keyedBackend_;
  }

 private:
  /// A (key, slice end) or (key, window end) pair: the identity of a
  /// slice with data and of a window with a pending timer.
  struct FireKey {
    SerializedStateKey key;
    int64_t windowEnd;

    bool operator==(const FireKey& other) const {
      return windowEnd == other.windowEnd && key.equals(other.key);
    }
  };

  struct FireKeyHash {
    size_t operator()(const FireKey& fireKey) const {
      return bits::hashMix(fireKey.key.hash(), fireKey.windowEnd);
    }
  };

  /// Fires the window ending at 'windowEnd' of 'key': constructs the state
  /// key from the timer key's bytes, emits the result unless the window is
  /// empty, then drops what the fired window no longer needs (its only
  /// slice for TUMBLE, its first slice for HOP). A window without a
  /// pending fire is a no-op.
  void fireWindow(const SerializedStateKey& key, int64_t windowEnd);

  /// Fires the HOP window ending at 'windowEnd' of 'key' (Flink
  /// SliceSharedWindowAggProcessor#fireWindow): merges the accumulators of
  /// the covered slices into a fresh accumulator, emits unless the window
  /// is empty, drops the window's first slice (Flink expiredSlices) and
  /// continues the chain into the next window when that one has data
  /// (Flink nextTriggerWindow). A window without any slice is empty: no
  /// emission and no chain.
  void fireHopWindow(const StateKeyHandle& key, int64_t windowEnd);

  /// The first window at or after 'sliceEnd' that has not fired yet, or
  /// nullopt when every window owning the slice fired. Event time only:
  /// the late check of a row and the timer rebuild after a restore use it.
  /// A TUMBLE slice owns one window.
  /// The end of the first window owning the slice that has not fired, by
  /// the progress of 'keyGroup' (the lowest progress without a key group).
  std::optional<int64_t> firstUnfiredWindowEnd(
      int64_t sliceEnd,
      uint32_t keyGroup) const;
  std::optional<int64_t> firstUnfiredWindowEnd(int64_t sliceEnd) const;

  // The loop of both forms above over the windows owning the slice.
  template <typename IsFired>
  std::optional<int64_t> firstUnfiredWindowEndWith(
      int64_t sliceEnd,
      IsFired&& isFired) const {
    if (!isHop_) {
      return isFired(sliceEnd) ? std::nullopt : std::optional(sliceEnd);
    }
    // The windows owning the slice end at sliceEnd, at sliceEnd + slide,
    // ..., up to sliceEnd + size - slide.
    int64_t windowEnd = sliceEnd;
    const int64_t lastWindowEnd = sliceEnd + node_->size() - sliceSize_;
    while (windowEnd < lastWindowEnd && isFired(windowEnd)) {
      windowEnd += sliceSize_;
    }
    return isFired(windowEnd) ? std::nullopt : std::optional(windowEnd);
  }

  /// True when the window ending at 'windowEnd' has fired: its due time
  /// (window_end - 1) is not behind the progress.
  bool isWindowFired(int64_t windowEnd) const;
  bool isWindowFired(int64_t windowEnd, uint32_t keyGroup) const;

  /// Writes the restored ranges into keyGroupProgress_: a key group takes
  /// the lowest progress of the ranges that cover it, and one that no
  /// record covered keeps the initial progress, so its windows stay open.
  void restoreKeyGroupProgress(std::vector<KeyGroupProgress> ranges);

  /// Advances every key group to 'watermark' and recomputes the lowest
  /// progress and the uniformity.
  void advanceProgress(int64_t watermark);

  /// The progress as ranges of key groups at equal progress, narrowest
  /// first.
  std::vector<KeyGroupProgress> keyGroupProgressRanges() const;

  /// True when the HOP window ending at 'windowEnd' of 'key' has a slice
  /// with data.
  bool hopWindowHasData(const SerializedStateKey& key, int64_t windowEnd) const;

  /// Registers the fire of 'windowEnd' for 'key' unless a timer for it is
  /// pending already. While a dispatch is running a registration cannot
  /// enter the timer service (the dispatch holds its mutex): a window
  /// that is due already fires right away, so that it does not end up
  /// behind the timers still queued; a later one is registered once the
  /// dispatch is over.
  void registerHopChainFire(
      const StateKeyHandle& key,
      const SerializedStateKey& serialized,
      int64_t windowEnd);

  /// Registers the timer of 'windowEnd' for the serialized key and
  /// remembers it as pending.
  void registerFireTimer(const SerializedStateKey& key, int64_t windowEnd);

  /// Applies the timer registrations that were deferred by a dispatch.
  /// Called when the dispatch is over.
  void flushPendingTimers();

  /// Releases the keyed state and closes the backend. Runs on both ways
  /// out of close(), including the way of an exception.
  void releaseState() noexcept;

  /// Dispatches the event-time timers that 'watermark' makes due, with
  /// the HOP chain's re-registrations handled (see registerHopChainFire).
  void dispatchEventTimeTimers(int64_t watermark);

  /// Runs the processing-time timers due at 'now' on the task thread,
  /// with the HOP chain's re-registrations handled the same way.
  void runDueProcessingTimeTimers(int64_t now);

  /// Emits the result row: the key columns, window_start and window_end
  /// and the aggregate values, each at the position the output
  /// projection declares.
  void emitWindowResult(
      const StateKeyHandle& key,
      int64_t windowStart,
      int64_t windowEnd,
      char* row);

  /// Window start from window end (TUMBLE: end - size).
  int64_t windowStart(int64_t windowEnd) const;

  /// Registers the fire of the window ending at 'windowEnd' for 'key',
  /// whose timer carries the serialized state key: event time goes to the
  /// InternalTimerService's event-time queue, processing time to its
  /// processing-time queue, both with due time window_end - 1 (Flink's
  /// maxTimestamp). The timer service deduplicates repeated registrations of
  /// one (key, window).
  void registerFire(const StateKeyHandle& key, int64_t windowEnd);

  /// Batch accumulator initialization for freshly materialized state rows.
  void initializeRows(char** rows, size_t numRows);

  /// Merges intermediate columns into a state row (restore path).
  void mergeRow(char* row, const std::vector<VectorPtr>& columns);

  const std::shared_ptr<const StreamWindowAggregationNode> node_;
  std::vector<exec::AggregateInfo> aggregates_;
  std::unique_ptr<KeySelector> keySelector_;
  /// The key space's serializer: encodes a probed key for a timer and
  /// constructs the state key again when the timer fires.
  std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer_;
  std::unique_ptr<WindowSliceAssigner> sliceAssigner_;
  /// The aggregating state through its typed face: the operator does not
  /// depend on the state backend type. The fire path uses row() and
  /// remove(); the restore path walks the live entries through
  /// forEachEntry().
  TypedAggregatingState<SliceEndNs>* state_ = nullptr;
  /// The windows with a pending fire timer. A timer only exists for a
  /// live state entry and is consumed when it fires, so membership tells
  /// fireWindow() that the fired window still has its entry. The
  /// accumulator row itself is looked up again at fire time: a row handle
  /// stays valid only until the next rows()/row() call or the next
  /// commit()/reclaim() on the backend.
  std::unordered_set<FireKey, FireKeyHash> pendingFires_;
  /// The slices that hold data (HOP only): the fire path asks which of a
  /// window's slices exist without creating state entries. Rebuilt with
  /// the timers on restore.
  std::unordered_set<FireKey, FireKeyHash> slicesWithData_;
  /// Timer registrations deferred by a dispatch (see
  /// registerHopChainFire).
  std::vector<FireKey> deferredTimers_;
  /// True while a timer dispatch is on the call stack.
  bool inTimerDispatch_{false};
  WindowAggPlanOperator* planOperator_ = nullptr;
  /// Source rows of one HOP fire merge, latest slice first (Flink's
  /// merge order).
  std::vector<const char*> hopMergeSourceRows_;
  std::vector<VectorPtr> hopMergeScratchColumns_;
  /// The namespace of a HOP fire's fresh accumulator: an entry no window
  /// uses, created and dropped again for every fire.
  static constexpr int64_t kMergeScratchSliceEnd =
      std::numeric_limits<int64_t>::min();
  /// Ownership of state_.
  std::shared_ptr<TypedAggregatingState<SliceEndNs>> stateHandle_;
  std::unique_ptr<InternalTimerService<SerializedStateKey, SliceEndNs>>
      timerService_;

  /// The scheduler handed to the timer service above (owned by it). The
  /// service keeps the pending processing-time timers; the operator only
  /// pumps the stored wake-up callback on the task thread.
  TaskThreadProcessingTimeScheduler* wakeUpScheduler_ = nullptr;

  /// The key column count in the output projection (the grouping keys).
  int32_t outputKeyCount_ = 0;

  /// Output positions of window_start and window_end in the output
  /// projection.
  int32_t windowStartIdx_ = 0;
  int32_t windowEndIdx_ = 1;

  /// The shift time zone resolved once from the plan node (nullptr =
  /// no shift, plain UTC window math).
  const tzdb::time_zone* tz_ = nullptr;

  /// Event-time progress by key group over this operator's key-group
  /// range, entry 0 being the range's first key group: Flink's
  /// currentProgress, kept per key group after a restore from subtasks
  /// that were not at the same watermark. Every entry is equal except
  /// between such a restore and the first watermark that passes all of
  /// them. Processing-time windows never advance it.
  std::vector<int64_t> keyGroupProgress_;

  /// The lowest entry of keyGroupProgress_. The timer service advances
  /// with a watermark beyond it, so the timers a subtask behind left
  /// pending fire; it is also the progress of a key group that no restored
  /// record covered.
  int64_t currentProgress_ = std::numeric_limits<int64_t>::min();

  /// True while every entry of keyGroupProgress_ is equal: the late check
  /// then applies to a whole slice at once.
  bool uniformProgress_ = true;

  /// The processing-time progress: the latest time the task-thread timers
  /// ran at, starting at Long.MIN_VALUE. With the event-time progress it
  /// tells a fired window from a pending one (Flink isWindowFired).
  int64_t procTimeProgress_ = std::numeric_limits<int64_t>::min();
  /// The last watermark forwarded downstream. An outdated watermark never
  /// moves it backwards (Flink forwards the current watermark instead).
  int64_t lastWatermark_ = std::numeric_limits<int64_t>::min();
  bool closed_{false};
  /// The slice interval: the window size for TUMBLE, the slide for HOP.
  int64_t sliceSize_{0};
  bool isHop_{false};
  uint64_t lateDroppedRows_ = 0;
  int32_t numLeadingColumns_ = 0;
  RowVectorPtr input_;
  std::vector<char*> stateRows_;
  std::vector<char*> rowGroups_;
  std::unordered_map<const void*, vector_size_t> rowToDistinct_;
  std::vector<char> keyLive_;
  std::vector<StateKeyHandle> liveKeys_;
  std::vector<int64_t> fireEndOfDistinct_;

  /// The zero-argument COUNT call in the aggregate list (Flink's
  /// indexOfCountStar), or -1 when there is none. A window whose count
  /// star reads 0 emits nothing (Flink WindowIsEmptySupplier); without a
  /// count star the empty check is disabled.
  int32_t countStarIndex_ = -1;

  /// Reused single-argument vector for the per-aggregate merge call
  /// (intermediate results).
  std::vector<VectorPtr> singleIntermediateArg_{1};

  static constexpr vector_size_t kZeroIndex = 0;
};

/// Count-star helpers implemented in WindowAggregatorCountStar.cpp.
/// 'requireCountStar' fails loud when there is no count star.
int32_t findCountStarIndex(
    const std::vector<core::AggregationNode::Aggregate>& aggregates,
    bool requireCountStar = false);
/// Empty-window check through the count star's aggregate function (Flink
/// WindowIsEmptySupplier): true when the count reads 0. Backend-agnostic -
/// reads the value the way a result row does instead of a raw accumulator
/// offset.
bool countStarIsZero(
    exec::Aggregate& countStar,
    char* row,
    memory::MemoryPool* pool);

} // namespace facebook::velox::stateful
