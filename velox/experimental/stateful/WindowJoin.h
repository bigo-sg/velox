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
#include <folly/Range.h>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_set>
#include <vector>

#include "velox/experimental/stateful/InternalTimerService.h"
#include "velox/experimental/stateful/KeySelector.h"
#include "velox/experimental/stateful/StatefulOperator.h"
#include "velox/experimental/stateful/StatefulPlanNode.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/experimental/stateful/TimerHeapInternalTimer.h"
#include "velox/experimental/stateful/Triggerable.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/KeyedStateBackend.h"
#include "velox/experimental/stateful/state/Namespace.h"
#include "velox/experimental/stateful/state/State.h"
#include "velox/experimental/stateful/state/StateDescriptor.h"
#include "velox/experimental/stateful/state/StateKeyHandle.h"
#include "velox/experimental/stateful/state/TypedState.h"
#include "velox/experimental/stateful/window/TimeWindowUtil.h"

namespace facebook::velox::stateful {

// The velox counterpart of Flink's WindowJoinOperator for TUMBLE windows: an
// INNER join without a residual condition, where rows pair only inside
// their window. A window fires once when the combined watermark reaches one
// millisecond before its end, emits its matches and clears both sides'
// state. The state key is the composite (equi-join key..., window end): the
// window end rides the key row, so the upstream exchange, the state
// bucketing and the timer key all agree on one key. The state lives in the
// operator-owned keyed backend (the framework checkpoint walk snapshots and
// restores it); keys are the backend's opaque StateKeyHandles and timers
// fire off the in-memory InternalTimerService. The timer heap does not
// checkpoint, so the operator keeps its pending timers itself: they ride
// the walk as the record of the operator it wraps and re-register on the
// restored keys once the backend is back.
class WindowJoin : public StatefulOperator,
                   public Triggerable<StateKeyHandle, int64_t> {
 public:
  // 'probe' is the velox operator the plan carries for the node; the join
  // evaluates nothing through it, and takes its plan node id and context
  // for the operator it wraps.
  WindowJoin(
      std::unique_ptr<exec::Operator> leftInput,
      std::unique_ptr<exec::Operator> rightInput,
      std::unique_ptr<exec::Operator> probe,
      std::vector<std::unique_ptr<StatefulOperator>> targets,
      std::shared_ptr<const StreamWindowJoinNode> node);

  void initialize() override;

  bool isFinished() override;

  void advance() override;

  void close() override;

  ~WindowJoin() override;

  // Creates the operator-owned keyed backend, binds both key selectors to
  // its key table and takes the two list states and the timer service. An
  // INNER join without a residual condition is the supported shape.
  void initializeStateBackend(StateBackend* stateBackend) override;

  std::string name() const override {
    return "WindowJoin";
  }

  void onEventTime(
      std::shared_ptr<TimerHeapInternalTimer<StateKeyHandle, int64_t>> timer)
      override;

  uint64_t leftLateRecordsDropped() const {
    return leftLateRecordsDropped_;
  }

  uint64_t rightLateRecordsDropped() const {
    return rightLateRecordsDropped_;
  }

  // Fire due windows before the base propagates the combined watermark:
  // fired records must reach downstream ahead of the watermark.
  void processWatermark(int64_t timestamp, int32_t index) override;

  // An input that goes idle stops holding the combined watermark back and
  // one that comes back active resumes: the due windows fire here, ahead of
  // the combined watermark the base emits for the status change.
  void processWatermarkStatus(bool idle, int32_t index) override;

  // The walk restored the backend's streams and it runs again: its entries
  // pin their keys, and the timers of the checkpoint re-register on those
  // keys. Before this point a restored key is not pinned.
  void completeRestore() override;

  // End of input fires every window still pending under the last advanced
  // watermark, so a bounded source ending before the watermark reaches the
  // last windows' ends loses no rows.
  void finish() override;

 protected:
  int numInputs() const override {
    return 2;
  }

 private:
  using JoinListState = TypedListState<VoidNamespace, RowVectorPtr>;
  using JoinTimer = TimerHeapInternalTimer<StateKeyHandle, int64_t>;

  void fileRecord(
      const StreamRecord& record,
      KeySelector* keySelector,
      int windowEndIndex,
      JoinListState* state,
      uint64_t* lateRecordsDropped);

  void join(const StateKeyHandle& key, int64_t window);

  // Fills the reusable per-batch window-end buffer (BIGINT millis or
  // TIMESTAMP-to-millis) for the given window-end column.
  void fillWindowEnds(const RowVectorPtr& rows, int windowEndIndex);

  // One window's cross product over its merged sides: dictionary views,
  // in batches of a bounded number of rows.
  void emitCrossProduct(
      const std::vector<RowVectorPtr>& leftRows,
      const std::vector<RowVectorPtr>& rightRows);

  // One batch of the product: 'numRows' pairs of one stored batch of
  // either side, left row i with right row j for the indices i and j.
  void emitCrossBatch(
      const RowVectorPtr& left,
      const RowVectorPtr& right,
      const BufferPtr& leftIdx,
      const BufferPtr& rightIdx,
      vector_size_t numRows);

  // Gathers the rows of every distinct key of the batch in input order:
  // groupRows_[groupOffsets_[d] .. groupOffsets_[d + 1]) are the rows of
  // the d-th distinct key, 'distinctOf' naming the key of every row.
  void gatherGroups(
      vector_size_t numRows,
      size_t numGroups,
      folly::Range<const vector_size_t*> distinctOf);

  void flushCrossOutputs();

  // The combined watermark is the smallest one over the active inputs; when
  // it advances, the due windows fire before anything else observes it.
  void advanceCombinedWatermark();

  // The checkpoint plane of the operator WindowJoin wraps (WindowJoin.cpp):
  // the pending timers leave as one record framed under the timer id, and
  // the records the walk hands back wait for completeRestore().
  std::vector<std::string> snapshotTimers(int64_t checkpointId);
  void stashTimerRecords(const std::vector<std::string>& checkpointRecords);

  // The timer record's payload: every pending timer as its key's serialized
  // bytes and its window end.
  std::string serializeTimers() const;
  void restoreTimers(std::string_view payload);

  // The id the timer record is framed under: distinct from the node id the
  // walk routes the backend's own record by.
  std::string timerRecordId() const;

  const std::unique_ptr<exec::Operator> leftInput_;
  const std::unique_ptr<exec::Operator> rightInput_;
  const std::shared_ptr<const StreamWindowJoinNode> node_;
  std::unique_ptr<KeySelector> leftKeySelector_;
  std::unique_ptr<KeySelector> rightKeySelector_;
  std::shared_ptr<JoinListState> leftState_;
  std::shared_ptr<JoinListState> rightState_;
  std::unique_ptr<InternalTimerService<StateKeyHandle, int64_t>> timerService_;
  // Every timer the service holds: the heap cannot be read back for a
  // snapshot. A fired timer leaves both.
  std::unordered_set<
      JoinTimer,
      HeapTimerHasher<StateKeyHandle, int64_t>,
      HeapTimerEquals<StateKeyHandle, int64_t>>
      pendingTimers_;
  // The timer record payloads the walk handed over on restore, consumed
  // once the backend finished restoring.
  std::vector<std::string> stashedTimerPayloads_;
  // The input scans' blocking futures, taken through isBlocked() when a
  // side comes back empty; a side is not polled again before its future is
  // ready.
  ContinueFuture leftWait_;
  ContinueFuture rightWait_;
  int64_t leftMinWatermark_ = INT64_MIN;
  int64_t rightMinWatermark_ = INT64_MIN;
  bool leftIdle_ = false;
  bool rightIdle_ = false;
  int64_t combinedWatermark_ = INT64_MIN;
  uint64_t leftLateRecordsDropped_ = 0;
  uint64_t rightLateRecordsDropped_ = 0;
  // Per-batch scratch buffers, reused across batches: the window-end
  // millis, the rows of the key groups in input order with their offsets
  // ('groupSizes_' holds each group's count, then its fill position), and
  // the non-NULL key rows of the two sides of the window being emitted.
  std::vector<int64_t> windowEnds_;
  std::vector<vector_size_t> groupRows_;
  std::vector<vector_size_t> groupSizes_;
  std::vector<vector_size_t> groupOffsets_;
  std::vector<vector_size_t> leftSel_;
  std::vector<vector_size_t> rightSel_;
  std::vector<RowVectorPtr> crossOutputs_;
  vector_size_t crossOutputRows_ = 0;
};

} // namespace facebook::velox::stateful
