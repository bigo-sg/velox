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
#include <functional>
#include <limits>
#include <optional>
#include <string>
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
#include "velox/experimental/stateful/state/LogicalKey.h"
#include "velox/experimental/stateful/state/Namespace.h"
#include "velox/experimental/stateful/state/State.h"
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

/// A state key kept beyond the probe that produced it. Window timers
/// outlive their batch, and a key handle is only guaranteed for the
/// batch (a heap index pins its key table rows, a byte-keyed index does
/// not), so the handle is materialized through the key's own ops - the
/// framework's rule for a key that must outlive its probe. Timer queues
/// store their elements by value and assign them, so the owning part is
/// shared between the copies of one key; hashing and equality go through
/// the key.
class PinnedKey {
 public:
  PinnedKey() = default;

  explicit PinnedKey(const LogicalKey& key)
      : owned_(std::make_shared<OwnedLogicalKey>(key.ops()->materialize(key))),
        key_(owned_->key()) {}

  uint64_t hash() const {
    return key_.hash();
  }

  /// Equality of the physical keys; an empty key equals only another
  /// empty key (a default-constructed placeholder has no ops to ask).
  bool equals(const PinnedKey& other) const {
    if (key_.empty() || other.key_.empty()) {
      return key_.empty() == other.key_.empty();
    }
    return key_.equals(other.key_);
  }

  friend bool operator==(const PinnedKey& a, const PinnedKey& b) {
    return a.equals(b);
  }

  friend bool operator!=(const PinnedKey& a, const PinnedKey& b) {
    return !(a == b);
  }

  /// The key every state call takes.
  const LogicalKey& key() const {
    return key_;
  }

 private:
  std::shared_ptr<OwnedLogicalKey> owned_;
  LogicalKey key_;
};

/// Timer hashing for the state key: the framework's HeapTimerHasher
/// hashMixes (timestamp, key) and is written for uint64-convertible keys;
/// a state key hashes through its cached hash. The specialization lives
/// with the operator, not the framework headers.
template <typename N>
struct HeapTimerHasher<PinnedKey, N> {
  size_t operator()(const TimerHeapInternalTimer<PinnedKey, N>& a) const {
    return bits::hashMix(a.timestamp(), a.key().hash());
  }
};

/// Streaming window TVF aggregation (TUMBLE) over the keyed state
/// backend, the counterpart of Flink's WindowAggOperator with a TUMBLE
/// window assigner. The grouping key row is the state key and the window
/// end is the state namespace, as in Flink. A window that received data
/// registers one timer per (key, window): event-time timers are
/// dispatched by InternalTimerService::advanceWatermark to onEventTime(),
/// processing-time timers to onProcessingTime() on the task thread. The
/// timers are not persisted; completeRestore() re-registers them from the
/// live state entries. The timer key outlives the batch that produced it,
/// so it is a PinnedKey.
class WindowAggregator : public StatefulOperator,
                         public Triggerable<PinnedKey, SliceEndNs> {
 public:
  WindowAggregator(
      std::vector<StatefulOperatorPtr> targets,
      std::shared_ptr<const StreamWindowAggregationNode> node,
      exec::DriverCtx* driverCtx);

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
      std::shared_ptr<TimerHeapInternalTimer<PinnedKey, SliceEndNs>> timer)
      override;

  /// Processing-time timer dispatch: one due (key, window) timer from the
  /// InternalTimerService, delivered on the task thread through
  /// TaskThreadProcessingTimeScheduler.
  void onProcessingTime(
      std::shared_ptr<TimerHeapInternalTimer<PinnedKey, SliceEndNs>> timer)
      override;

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
  /// One window with a pending fire timer: the materialized key and the
  /// window end.
  struct FireKey {
    PinnedKey key;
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

  /// Fires the window ending at 'windowEnd' of 'key': looks the
  /// accumulator row up in the state, emits the result unless the window
  /// is empty, then drops the state entry. A window without a pending
  /// fire is a no-op.
  void fireWindow(const PinnedKey& key, int64_t windowEnd);

  /// Emits the result row: the key columns, window_start and window_end
  /// and the aggregate values, each at the position the output
  /// projection declares.
  void emitWindowResult(
      const LogicalKey& key,
      int64_t windowStart,
      int64_t windowEnd,
      char* row);

  /// Window start from window end (TUMBLE: end - size).
  int64_t windowStart(int64_t windowEnd) const;

  /// Registers the fire of the window ending at 'windowEnd' for 'key':
  /// event time goes to the InternalTimerService's event-time queue,
  /// processing time to its processing-time queue, both with due time
  /// window_end - 1 (Flink's maxTimestamp). The timer service
  /// deduplicates repeated registrations of one (key, window).
  void registerFire(const LogicalKey& key, int64_t windowEnd);

  /// Batch accumulator initialization for freshly materialized state rows.
  void initializeRows(char** rows, size_t numRows);

  /// Merges intermediate columns into a state row (restore path).
  void mergeRow(char* row, const std::vector<VectorPtr>& columns);

  const std::shared_ptr<const StreamWindowAggregationNode> node_;
  std::vector<exec::AggregateInfo> aggregates_;
  std::unique_ptr<KeySelector> keySelector_;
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
  /// is valid only until the next state access.
  std::unordered_set<FireKey, FireKeyHash> pendingFires_;
  /// Ownership of state_.
  std::shared_ptr<TypedAggregatingState<SliceEndNs>> stateHandle_;
  std::unique_ptr<InternalTimerService<PinnedKey, SliceEndNs>> timerService_;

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

  /// Event-time progress: the last watermark the operator saw, starting
  /// at Long.MIN_VALUE (Flink currentProgress).
  int64_t currentProgress_ = std::numeric_limits<int64_t>::min();
  uint64_t lateDroppedRows_ = 0;
  int32_t numLeadingColumns_ = 0;
  RowVectorPtr input_;
  std::vector<char*> stateRows_;
  std::vector<char*> rowGroups_;
  std::unordered_map<const void*, vector_size_t> rowToDistinct_;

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
int32_t findCountStarIndex(
    const std::vector<core::AggregationNode::Aggregate>& aggregates);
/// Empty-window check through the count star's aggregate function (Flink
/// WindowIsEmptySupplier): true when the count reads 0. Backend-agnostic -
/// reads the value the way a result row does instead of a raw accumulator
/// offset.
bool countStarIsZero(
    exec::Aggregate& countStar,
    char* row,
    memory::MemoryPool* pool);

} // namespace facebook::velox::stateful
