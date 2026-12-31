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

#include "velox/experimental/stateful/WindowAggregator.h"

#include <algorithm>
#include <cmath>

#include "velox/exec/Aggregate.h"
#include "velox/exec/AggregationMasks.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/experimental/stateful/agg/AggregateInfos.h"
#include "velox/experimental/stateful/window/Window.h"
#include "velox/experimental/stateful/window/WindowTimezoneUtil.h"
#include "velox/type/Timestamp.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::stateful {

WindowAggregator::WindowAggregator(
    std::vector<StatefulOperatorPtr> targets,
    std::shared_ptr<const StreamWindowAggregationNode> node,
    exec::DriverCtx* driverCtx)
    : StatefulOperator(
          std::make_unique<WindowAggPlanOperator>(0, driverCtx, node),
          std::move(targets)),
      node_(std::move(node)) {
  planOperator_ = static_cast<WindowAggPlanOperator*>(op().get());
  planOperator_->setProgressAccessors(
      [this] {
        if (!node_->isEventTime()) {
          // Processing time is one clock for every subtask: a single range
          // standing for every key group, merged by the largest value.
          return std::vector<KeyGroupProgress>{
              {0, std::numeric_limits<uint32_t>::max(), procTimeProgress_}};
        }
        return keyGroupProgressRanges();
      },
      [this](std::vector<KeyGroupProgress> ranges) {
        if (!node_->isEventTime()) {
          for (const auto& range : ranges) {
            procTimeProgress_ = std::max(procTimeProgress_, range.progress);
          }
          return;
        }
        restoreKeyGroupProgress(std::move(ranges));
      });
}

WindowAggregator::~WindowAggregator() {
  try {
    close();
  } catch (const std::exception& e) {
    LOG(ERROR) << "Error while closing WindowAggregator on destruction: "
               << e.what();
  }
}

void WindowAggregator::initialize() {
  StatefulOperator::initialize();
  const auto windowType = static_cast<WindowType>(node_->windowType());
  VELOX_CHECK(
      windowType == WindowType::TUMBLE || windowType == WindowType::HOP,
      "WindowAggregator supports TUMBLE and HOP windows, got window type {}",
      node_->windowType());
  isHop_ = windowType == WindowType::HOP;
  sliceSize_ = isHop_ ? node_->step() : node_->size();
  if (isHop_) {
    VELOX_CHECK_GT(sliceSize_, 0, "HOP window slide must be positive");
    VELOX_CHECK_EQ(
        node_->size() % sliceSize_,
        0,
        "HOP window size must be a multiple of the slide (size={}, slide={})",
        node_->size(),
        sliceSize_);
  }
  const auto* aggNode = std::dynamic_pointer_cast<const core::AggregationNode>(
                            node_->aggregation())
                            .get();
  auto inputType = std::dynamic_pointer_cast<const RowType>(
      aggNode->sources()[0]->outputType());
  // The grouping key channels lead the output projection (none for a
  // keyless window - an empty grouping, whose state is global).
  outputKeyCount_ =
      static_cast<int32_t>(node_->keyedStateSpec()->keyChannels().size());
  // Window columns carry windowStartIndex/windowEndIndex; -1 falls back
  // to the positions right after the key columns.
  windowStartIdx_ = node_->windowStartIndex() >= 0 ? node_->windowStartIndex()
                                                   : outputKeyCount_;
  windowEndIdx_ = node_->windowEndIndex() >= 0 ? node_->windowEndIndex()
                                               : outputKeyCount_ + 1;
  // The aggregate output columns sit where the plan's projection puts
  // them: the first output column that is neither a key nor a window
  // column starts them.
  const auto& outputType = node_->outputType();
  std::vector<bool> taken(outputType->size(), false);
  for (int32_t k = 0; k < outputKeyCount_; ++k) {
    taken[k] = true;
  }
  taken[windowStartIdx_] = true;
  taken[windowEndIdx_] = true;
  const int32_t freeColumns =
      static_cast<int32_t>(outputType->size()) - outputKeyCount_ - 2;
  VELOX_CHECK_EQ(
      freeColumns,
      static_cast<int32_t>(aggNode->aggregates().size()),
      "Output schema must be keys + aggregates + window_start/end in some "
      "order, got {}",
      outputType->toString());
  numLeadingColumns_ = -1;
  for (int32_t c = 0; c < static_cast<int32_t>(outputType->size()); ++c) {
    if (!taken[c]) {
      numLeadingColumns_ = c;
      break;
    }
  }
  // A zero-aggregate window TVF (GROUP BY key, window_start, window_end
  // with no aggregate calls) has no such column; any other query needs
  // one.
  VELOX_CHECK(
      numLeadingColumns_ >= 0 || aggNode->aggregates().empty(),
      "No output column left for aggregates in {}",
      outputType->toString());
  // Count star detection (Flink indexOfCountStar). A HOP window needs
  // one: the empty check runs after the covered slices merged, and only
  // a count star tells an empty merge result.
  countStarIndex_ = findCountStarIndex(aggNode->aggregates(), isHop_);
  aggregates_ = makeAggregateInfos(
      aggNode->aggregates(),
      inputType,
      node_->outputType(),
      numLeadingColumns_,
      op()->operatorCtx()->driverCtx()->queryConfig(),
      memoryPool());
}

void WindowAggregator::completeRestore() {
  StatefulOperator::completeRestore();
  // The backend is running once the base call returns, so every restored
  // entry is in place and the window timers can be rebuilt from them.
  rebuildFireIndex();
}

void WindowAggregator::initializeStateBackend(StateBackend* stateBackend) {
  StatefulOperator::initializeStateBackend(stateBackend);
  tz_ = WindowTimezoneUtil::locateTimeZone(node_->shiftTimeZone());
  const auto& spec = *node_->keyedStateSpec();
  keyedBackend_ = stateBackend->createKeyedStateBackend(spec, memoryPool());
  // One entry per key group of this backend's range, at the initial
  // progress: nothing has fired yet.
  const auto initialProgress = std::numeric_limits<int64_t>::min();
  keyGroupProgress_.assign(keyedBackend_->numKeyGroups(), initialProgress);
  currentProgress_ = initialProgress;
  uniformProgress_ = true;
  keySelector_ = std::make_unique<KeySelector>(
      keyedBackend_->keySpace(), spec.keyChannels());
  keySerializer_ = keySelector_->keySerializer();

  sliceAssigner_ = std::make_unique<WindowSliceAssigner>(
      sliceSize_, node_->offset(), node_->rowtimeIndex(), tz_);

  // One accumulator per aggregate function in the state row. The state
  // wires each function to its accumulator column (allocator and row
  // offsets) when it is created.
  std::vector<exec::Accumulator> accumulators;
  accumulators.reserve(aggregates_.size());
  for (const auto& aggregate : aggregates_) {
    accumulators.emplace_back(
        aggregate.function.get(), aggregate.intermediateType);
  }
  std::vector<exec::Aggregate*> aggregateFunctions;
  aggregateFunctions.reserve(aggregates_.size());
  for (auto& aggregate : aggregates_) {
    aggregateFunctions.push_back(aggregate.function.get());
  }
  AggregatingStateDescriptor descriptor(
      "window-agg-accumulators",
      std::move(aggregateFunctions),
      std::move(accumulators),
      [this](char** rows, size_t numRows) { initializeRows(rows, numRows); },
      [this](char* row, const std::vector<VectorPtr>& columns) {
        mergeRow(row, columns);
      },
      memoryPool());
  stateHandle_ =
      keyedBackend_->getOrCreateAggregatingState<SliceEndNs>(descriptor);
  state_ = stateHandle_.get();
  VELOX_CHECK_NOT_NULL(state_, "the keyed state backend must produce a state");

  // The timer service keeps the pending window timers of both time
  // semantics: event-time timers in its event-time queue, processing-time
  // timers in its processing-time queue. Its processing-time scheduler is
  // the task-thread deferring one: the service calls back on the task
  // thread, never on a scheduler thread.
  wakeUpScheduler_ =
      new TaskThreadProcessingTimeScheduler([this](int64_t timestamp) {
        auto bridge = nativeCallbackBridge();
        if (bridge) {
          bridge->onProcessingTime(timestamp);
        }
      });
  timerService_ =
      std::make_unique<InternalTimerService<SerializedStateKey, SliceEndNs>>(
          static_cast<Triggerable<SerializedStateKey, SliceEndNs>*>(this),
          std::unique_ptr<ProcessingTimeScheduler>(wakeUpScheduler_));
}

void WindowAggregator::addInput(StreamElementPtr input) {
  auto record = std::static_pointer_cast<StreamRecord>(input);
  VELOX_CHECK(!input_, "Last input has not been processed");
  input_ = record->record();
}

void WindowAggregator::advance() {
  if (!input_) {
    if (keyedBackend_) {
      keyedBackend_->reclaim();
    }
    return;
  }

  const auto numRows = input_->size();
  if (numRows == 0) {
    input_.reset();
    keyedBackend_->reclaim();
    return;
  }

  // Group rows by sliceEnd using the batch-level SliceAssigner.
  auto sliceEndToData = sliceAssigner_->assignSliceEnd(input_);
  for (const auto& [sliceEnd, sliceData] : sliceEndToData) {
    // Every row of the slice accumulates into the slice's own accumulator
    // (a TUMBLE window is one slice).
    SliceEndNs ns(sliceEnd);

    // Late check (Flink isWindowFired, event time only): a row whose
    // every owning window already fired is dropped and counted. For TUMBLE
    // the slice is the window; for HOP a slice is owned by the windows
    // ending at the slice end and at each following multiple of the slide
    // up to the window size. A processing-time row is never late: it is
    // assigned to the slice of the moment it arrives in. The event-time
    // progress is the same for every key except between a restore from
    // subtasks at different watermarks and the watermark that passes all
    // of them: then each row is checked against the progress of its key's
    // group, after the keys are known.
    const bool lateCheckPerKey = node_->isEventTime() && !uniformProgress_;
    const auto fireWindowEnd = node_->isEventTime()
        ? (lateCheckPerKey ? std::optional<int64_t>(sliceEnd)
                           : firstUnfiredWindowEnd(sliceEnd))
        : std::optional<int64_t>(sliceEnd);
    if (!fireWindowEnd.has_value()) {
      lateDroppedRows_ += sliceData->size();
      continue;
    }

    // Probe keys for this slice's data.
    keySelector_->probe(sliceData);
    const auto distinctKeys = keySelector_->distinctKeys();
    const auto sliceNumDistinct =
        static_cast<vector_size_t>(distinctKeys.size());
    const auto sliceNumRows = sliceData->size();

    // The rows that pass the late check, and their distinct keys.
    SelectivityVector liveRows(sliceNumRows);
    folly::Range<const StateKeyHandle*> liveKeys = distinctKeys;
    if (lateCheckPerKey) {
      const auto perRowKeys = keySelector_->keys();
      const auto distinctOf = keySelector_->distinctOf();
      keyLive_.assign(sliceNumDistinct, 0);
      fireEndOfDistinct_.assign(sliceNumDistinct, -1);
      for (vector_size_t d = 0; d < sliceNumDistinct; ++d) {
        if (const auto windowEnd =
                firstUnfiredWindowEnd(sliceEnd, distinctKeys[d].keyGroup())) {
          fireEndOfDistinct_[d] = *windowEnd;
        }
      }
      for (vector_size_t row = 0; row < sliceNumRows; ++row) {
        const auto distinct = distinctOf[row];
        if (fireEndOfDistinct_[distinct] < 0) {
          liveRows.setValid(row, false);
          ++lateDroppedRows_;
        } else {
          keyLive_[distinct] = 1;
        }
      }
      liveRows.updateBounds();
      liveKeys_.clear();
      for (vector_size_t d = 0; d < sliceNumDistinct; ++d) {
        if (keyLive_[d]) {
          liveKeys_.push_back(distinctKeys[d]);
        }
      }
      if (liveKeys_.empty()) {
        continue;
      }
      liveKeys = folly::Range<const StateKeyHandle*>(
          liveKeys_.data(), liveKeys_.size());
    }

    // Batch state rows for the distinct keys under this namespace.
    stateRows_.resize(liveKeys.size());
    state_->rows(liveKeys, ns, stateRows_.data(), nullptr);

    // Accumulate raw input (same pattern as GroupAggregator::accumulateInput).
    std::vector<std::optional<column_index_t>> maskChannels;
    maskChannels.reserve(aggregates_.size());
    for (const auto& aggregate : aggregates_) {
      maskChannels.push_back(aggregate.mask);
    }
    exec::AggregationMasks masks(std::move(maskChannels));
    masks.addInput(sliceData, liveRows);

    // Map each row to its distinct key index, then to its state row. A
    // dropped row maps to any state row: it is never accumulated.
    rowToDistinct_.clear();
    for (vector_size_t d = 0; d < liveKeys.size(); ++d) {
      rowToDistinct_[liveKeys[d].handle()] = d;
    }
    rowGroups_.resize(sliceNumRows);
    const auto perRowKeys = keySelector_->keys();
    for (vector_size_t row = 0; row < sliceNumRows; ++row) {
      rowGroups_[row] = liveRows.isValid(row)
          ? stateRows_[rowToDistinct_[perRowKeys[row].handle()]]
          : stateRows_[0];
    }

    for (size_t i = 0; i < aggregates_.size(); ++i) {
      auto& aggregate = aggregates_[i];
      std::vector<VectorPtr> args;
      args.reserve(aggregate.inputs.size());
      for (size_t j = 0; j < aggregate.inputs.size(); ++j) {
        if (aggregate.constantInputs[j] != nullptr) {
          args.push_back(aggregate.constantInputs[j]);
        } else {
          args.push_back(sliceData->childAt(aggregate.inputs[j]));
        }
      }
      const auto* activeRows = masks.activeRows(i);
      aggregate.function->addRawInput(
          rowGroups_.data(),
          activeRows != nullptr ? *activeRows : liveRows,
          args,
          false /* mayPushdown */);
    }

    // Register the fire of the first window that still owes this slice a
    // result, for every key that received data. A HOP slice stays behind
    // for the later windows that cover it, so the fire path needs to know
    // it holds data.
    for (vector_size_t d = 0; d < liveKeys.size(); ++d) {
      if (isHop_) {
        slicesWithData_.insert(FireKey{
            SerializedStateKey(keySerializer_->serialize(liveKeys[d])),
            sliceEnd});
      }
      registerFire(
          liveKeys[d],
          lateCheckPerKey ? fireEndOfDistinct_[d] : *fireWindowEnd);
    }
  }

  input_.reset();
  keyedBackend_->reclaim();
  // Processing-time windows whose due time has already passed fire right
  // after the batch; the rest fire from the task-thread tick
  // (checkWatermarkStatus).
  if (!node_->isEventTime()) {
    runDueProcessingTimeTimers(WindowTimezoneUtil::getCurrentProcessingTime());
  }
}

void WindowAggregator::runDueProcessingTimeTimers(int64_t now) {
  procTimeProgress_ = now;
  inTimerDispatch_ = true;
  wakeUpScheduler_->runDue(now);
  inTimerDispatch_ = false;
  flushPendingTimers();
}

void WindowAggregator::processWatermark(int64_t timestamp) {
  // Event-time windows advance on watermarks only; a processing-time
  // window is never fired by a watermark. Only a watermark ahead of the
  // current progress advances (Flink ignores outdated watermarks).
  if (node_->isEventTime() && timestamp > currentProgress_) {
    advanceProgress(timestamp);
    // Dispatches every due event-time timer (fire first, Flink
    // WindowAggOperator.processWatermark order). The timers a restored
    // subtask behind the others left pending are due against its progress:
    // they fire with the first watermark beyond it.
    dispatchEventTimeTimers(timestamp);
  }
  // Propagate watermark downstream (after fire, matching Flink order). An
  // outdated watermark is forwarded as the last one seen: Flink's
  // WindowAggOperator.processWatermark forwards its current watermark when
  // the incoming one is not ahead of it.
  if (timestamp > lastWatermark_) {
    lastWatermark_ = timestamp;
  }
  StatefulOperator::processWatermark(lastWatermark_);
}

void WindowAggregator::dispatchEventTimeTimers(int64_t watermark) {
  // Dispatches every due event-time timer to onEventTime (fire first,
  // Flink WindowAggOperator.processWatermark order). The dispatch holds
  // the timer service's mutex until it returns, which is why the HOP
  // fire chain cannot register into the service while it runs.
  inTimerDispatch_ = true;
  timerService_->advanceWatermark(watermark);
  inTimerDispatch_ = false;
  flushPendingTimers();
}

bool WindowAggregator::isWindowFired(int64_t windowEnd, uint32_t keyGroup)
    const {
  const auto first = keyedBackend_->startKeyGroup();
  int64_t progress;
  if (!node_->isEventTime()) {
    progress = procTimeProgress_;
  } else if (uniformProgress_) {
    progress = currentProgress_;
  } else {
    // A key group outside this backend's range gets the lowest progress:
    // a row of it is never dropped as late here.
    progress = keyGroup >= first && keyGroup - first < keyGroupProgress_.size()
        ? keyGroupProgress_[keyGroup - first]
        : currentProgress_;
  }
  return WindowTimezoneUtil::isWindowFired(windowEnd, progress, tz_);
}

void WindowAggregator::restoreKeyGroupProgress(
    std::vector<KeyGroupProgress> ranges) {
  const auto first = keyedBackend_->startKeyGroup();
  const auto count = keyGroupProgress_.size();
  // Ranges may overlap (the records of a restore that hands this operator
  // the ranges of subtasks whose ranges it cannot tell apart): a key group
  // then takes the lowest progress that covers it, which keeps every
  // window that was still pending open, as Flink's lowest watermark does.
  std::vector<int64_t> covered(count, std::numeric_limits<int64_t>::max());
  for (const auto& range : ranges) {
    const auto start = std::max<uint64_t>(range.startKeyGroup, first);
    const auto end = std::min<uint64_t>(
        static_cast<uint64_t>(range.startKeyGroup) + range.numKeyGroups,
        static_cast<uint64_t>(first) + count);
    for (auto keyGroup = start; keyGroup < end; ++keyGroup) {
      auto& progress = covered[keyGroup - first];
      progress = std::min(progress, range.progress);
    }
  }
  const auto initialProgress = std::numeric_limits<int64_t>::min();
  for (size_t i = 0; i < count; ++i) {
    // A key group no record covered keeps the initial progress.
    keyGroupProgress_[i] = covered[i] == std::numeric_limits<int64_t>::max()
        ? initialProgress
        : covered[i];
  }
  advanceProgress(initialProgress);
}

void WindowAggregator::advanceProgress(int64_t watermark) {
  for (auto& progress : keyGroupProgress_) {
    progress = std::max(progress, watermark);
  }
  currentProgress_ = keyGroupProgress_.empty()
      ? std::numeric_limits<int64_t>::min()
      : *std::min_element(keyGroupProgress_.begin(), keyGroupProgress_.end());
  uniformProgress_ = std::all_of(
      keyGroupProgress_.begin(),
      keyGroupProgress_.end(),
      [this](int64_t progress) { return progress == currentProgress_; });
}

std::vector<KeyGroupProgress> WindowAggregator::keyGroupProgressRanges() const {
  std::vector<KeyGroupProgress> ranges;
  const auto first = keyedBackend_ ? keyedBackend_->startKeyGroup() : 0;
  for (size_t i = 0; i < keyGroupProgress_.size();) {
    size_t end = i + 1;
    while (end < keyGroupProgress_.size() &&
           keyGroupProgress_[end] == keyGroupProgress_[i]) {
      ++end;
    }
    ranges.push_back(KeyGroupProgress{
        static_cast<uint32_t>(first + i),
        static_cast<uint32_t>(end - i),
        keyGroupProgress_[i]});
    i = end;
  }
  return ranges;
}

void WindowAggregator::onEventTime(
    std::shared_ptr<TimerHeapInternalTimer<SerializedStateKey, SliceEndNs>>
        timer) {
  fireWindow(timer->key(), timer->ns().sliceEnd());
}

void WindowAggregator::onProcessingTime(
    std::shared_ptr<TimerHeapInternalTimer<SerializedStateKey, SliceEndNs>>
        timer) {
  fireWindow(timer->key(), timer->ns().sliceEnd());
}

void WindowAggregator::checkWatermarkStatus(int64_t now) {
  // Processing-time tick on the task thread: StatefulTask::next invokes
  // checkWatermarkStatus(now) on idle drains. This is where proc-time
  // windows actually fire: the wake-up only asked Java to drain the task,
  // and the timer service is pumped here, on the thread that owns the
  // operator state.
  if (!node_->isEventTime() && wakeUpScheduler_) {
    runDueProcessingTimeTimers(now);
  }
  StatefulOperator::checkWatermarkStatus(now);
}

void WindowAggregator::close() {
  if (closed_) {
    return;
  }
  closed_ = true;
  try {
    if (timerService_) {
      // A finished Flink source emits the MAX watermark, which fires the
      // trailing event-time windows of a bounded input. Processing-time
      // windows that have not reached their end are not flushed (Flink
      // WindowAggOperator.close() does not flush them either).
      dispatchEventTimeTimers(std::numeric_limits<int64_t>::max());
      timerService_->close(); // closes the deferring scheduler as well
      timerService_.reset();
      wakeUpScheduler_ = nullptr;
    }
  } catch (...) {
    releaseState();
    throw;
  }
  releaseState();
}

void WindowAggregator::releaseState() noexcept {
  // The state holds pointers into aggregates_, so it goes before any
  // member of this operator, and the backend is closed while they are
  // all still alive.
  try {
    state_ = nullptr;
    stateHandle_.reset();
    if (timerService_) {
      timerService_->close();
      timerService_.reset();
      wakeUpScheduler_ = nullptr;
    }
    StatefulOperator::close();
  } catch (const std::exception& e) {
    LOG(ERROR) << "Error while releasing the state of WindowAggregator: "
               << e.what();
  } catch (...) {
    LOG(ERROR) << "Unknown error while releasing the state of WindowAggregator";
  }
  input_.reset();
  keySelector_.reset();
  keySerializer_.reset();
  pendingFires_.clear();
  slicesWithData_.clear();
  deferredTimers_.clear();
  lateDroppedRows_ = 0;
}

void WindowAggregator::fireWindow(
    const SerializedStateKey& key,
    int64_t windowEnd) {
  // A window without a pending fire has no timer left to answer.
  if (pendingFires_.find(FireKey{key, windowEnd}) == pendingFires_.end()) {
    return;
  }
  pendingFires_.erase(FireKey{key, windowEnd});
  // The state key is constructed again from the timer key's bytes: it is
  // not kept across batches.
  const StateKeyHandle stateKey = keySerializer_->deserialize(key.bytes());
  if (isHop_) {
    fireHopWindow(stateKey, windowEnd);
    return;
  }
  // The accumulator row is looked up again as well.
  char* row = state_->row(stateKey, SliceEndNs(windowEnd));
  // Empty-window suppression (Flink WindowIsEmptySupplier): a window
  // whose count star reads 0 emits nothing. Cleanup still runs (Flink
  // clearWindow).
  if (countStarIndex_ < 0 ||
      !countStarIsZero(
          *aggregates_[countStarIndex_].function, row, memoryPool())) {
    emitWindowResult(stateKey, windowStart(windowEnd), windowEnd, row);
  }
  state_->remove(stateKey, SliceEndNs(windowEnd));
}

void WindowAggregator::fireHopWindow(
    const StateKeyHandle& key,
    int64_t windowEnd) {
  // A window without any slice is empty: Flink mergeSlices finds nothing
  // to merge, emits nothing and does not continue the chain.
  const SerializedStateKey serialized(keySerializer_->serialize(key));
  if (!hopWindowHasData(serialized, windowEnd)) {
    return;
  }

  // Flink merge(): a fresh accumulator takes the covered slices'
  // accumulators, latest slice first; the result lives outside the state.
  const int64_t firstSliceEnd = windowStart(windowEnd) + sliceSize_;
  char* merged = state_->row(key, SliceEndNs(kMergeScratchSliceEnd));
  hopMergeSourceRows_.clear();
  for (int64_t sliceEnd = windowEnd; sliceEnd >= firstSliceEnd;
       sliceEnd -= sliceSize_) {
    if (slicesWithData_.count(FireKey{serialized, sliceEnd}) > 0) {
      hopMergeSourceRows_.push_back(state_->row(key, SliceEndNs(sliceEnd)));
    }
  }
  mergeAccumulatorRowsBatch(
      merged,
      hopMergeSourceRows_.data(),
      hopMergeSourceRows_.size(),
      aggregates_,
      hopMergeScratchColumns_,
      memoryPool());
  // Empty-window suppression on the merged result (Flink checks the
  // empty supplier after the merge).
  const bool empty =
      countStarIndex_ >= 0 &&
      countStarIsZero(
          *aggregates_[countStarIndex_].function, merged, memoryPool());
  if (!empty) {
    emitWindowResult(key, windowStart(windowEnd), windowEnd, merged);
  }
  state_->remove(key, SliceEndNs(kMergeScratchSliceEnd));

  // Flink expiredSlices: only the first slice of the fired window is
  // dropped; the other slices are still covered by later windows.
  const FireKey firstSlice{serialized, firstSliceEnd};
  if (slicesWithData_.count(firstSlice) > 0) {
    state_->remove(key, SliceEndNs(firstSliceEnd));
    slicesWithData_.erase(firstSlice);
  }

  // Flink nextTriggerWindow: a window that emitted a result registers the
  // next window, whose slices may all be older ones that no row reached
  // again. A next window without any slice is empty and stops the chain.
  if (!empty && hopWindowHasData(serialized, windowEnd + sliceSize_)) {
    registerHopChainFire(key, serialized, windowEnd + sliceSize_);
  }
}

bool WindowAggregator::hopWindowHasData(
    const SerializedStateKey& key,
    int64_t windowEnd) const {
  for (int64_t sliceEnd = windowEnd - node_->size() + sliceSize_;
       sliceEnd <= windowEnd;
       sliceEnd += sliceSize_) {
    if (slicesWithData_.count(FireKey{key, sliceEnd}) > 0) {
      return true;
    }
  }
  return false;
}

std::optional<int64_t> WindowAggregator::firstUnfiredWindowEnd(
    int64_t sliceEnd,
    uint32_t keyGroup) const {
  return firstUnfiredWindowEndWith(
      sliceEnd, [this, keyGroup](int64_t windowEnd) {
        return isWindowFired(windowEnd, keyGroup);
      });
}

std::optional<int64_t> WindowAggregator::firstUnfiredWindowEnd(
    int64_t sliceEnd) const {
  return firstUnfiredWindowEndWith(
      sliceEnd, [this](int64_t windowEnd) { return isWindowFired(windowEnd); });
}

bool WindowAggregator::isWindowFired(int64_t windowEnd) const {
  const int64_t due =
      WindowTimezoneUtil::toEpochMillsForTimer(windowEnd - 1, tz_);
  return (node_->isEventTime() ? currentProgress_ : procTimeProgress_) >= due;
}

void WindowAggregator::registerHopChainFire(
    const StateKeyHandle& key,
    const SerializedStateKey& serialized,
    int64_t windowEnd) {
  // A pending timer fires in due order within the dispatch.
  if (pendingFires_.count(FireKey{serialized, windowEnd}) > 0) {
    return;
  }
  if (!inTimerDispatch_) {
    registerFireTimer(serialized, windowEnd);
    return;
  }
  if (isWindowFired(windowEnd, key.keyGroup())) {
    // Due already: fired here, before the dispatch goes on with the
    // timers queued behind it (Flink's dispatch loop picks a timer
    // registered during a callback up before those).
    fireHopWindow(key, windowEnd);
  } else {
    deferredTimers_.push_back(FireKey{serialized, windowEnd});
  }
}

void WindowAggregator::flushPendingTimers() {
  for (const auto& pending : deferredTimers_) {
    registerFireTimer(pending.key, pending.windowEnd);
  }
  deferredTimers_.clear();
}

namespace {

// Flink's AVG over an integer type keeps the integer type: the value is
// the integer quotient of sum and count (truncated toward zero). velox's
// avg yields DOUBLE, so the quotient is truncated into the declared column.
VectorPtr truncateToInteger(
    const VectorPtr& input,
    const TypePtr& type,
    memory::MemoryPool* pool) {
  const auto& values = *input->as<SimpleVector<double>>();
  auto result = BaseVector::create(type, 1, pool);
  result->setNull(0, values.isNullAt(0));
  if (!values.isNullAt(0)) {
    const double quotient = std::trunc(values.valueAt(0));
    switch (type->kind()) {
      case TypeKind::TINYINT:
        result->asFlatVector<int8_t>()->set(
            0, static_cast<int8_t>(std::clamp<double>(quotient, -128, 127)));
        break;
      case TypeKind::SMALLINT:
        result->asFlatVector<int16_t>()->set(
            0,
            static_cast<int16_t>(std::clamp<double>(quotient, -32768, 32767)));
        break;
      case TypeKind::INTEGER:
        result->asFlatVector<int32_t>()->set(
            0,
            static_cast<int32_t>(
                std::clamp<double>(quotient, -2147483648.0, 2147483647.0)));
        break;
      case TypeKind::BIGINT:
        result->asFlatVector<int64_t>()->set(
            0,
            static_cast<int64_t>(std::clamp<double>(
                quotient, -9223372036854775808.0, 9223372036854775807.0)));
        break;
      default:
        VELOX_FAIL("Not an integer AVG output type: {}", type->toString());
    }
  }
  return result;
}

} // namespace

void WindowAggregator::emitWindowResult(
    const StateKeyHandle& key,
    int64_t windowStartMs,
    int64_t windowEndMs,
    char* row) {
  const auto& outputType = node_->outputType();
  const auto numOutputCols = static_cast<int32_t>(outputType->size());
  std::vector<VectorPtr> children(numOutputCols);

  // Key columns extracted from the key row, one output column per
  // grouping key.
  const folly::Range<const vector_size_t*> oneRow(&kZeroIndex, 1);
  for (int32_t k = 0; k < outputKeyCount_; ++k) {
    children[k] = BaseVector::create(outputType->childAt(k), 1, memoryPool());
    keySelector_->extractKeyColumn(
        folly::Range<const StateKeyHandle*>(&key, 1),
        oneRow,
        static_cast<column_index_t>(k),
        0,
        children[k]);
  }

  // Window columns as TIMESTAMP, at the positions the projection gives
  // them.
  auto windowColumn = [&](int32_t index, int64_t millis) {
    auto vector =
        BaseVector::create(outputType->childAt(index), 1, memoryPool());
    auto* timestamps = vector->asFlatVector<Timestamp>();
    VELOX_CHECK(
        timestamps != nullptr,
        "Window columns must be TIMESTAMP, got {}",
        vector->type()->toString());
    timestamps->set(0, Timestamp::fromMillis(millis));
    return vector;
  };
  children[windowStartIdx_] = windowColumn(windowStartIdx_, windowStartMs);
  children[windowEndIdx_] = windowColumn(windowEndIdx_, windowEndMs);

  // Extract final aggregate values from the accumulator row. Values come
  // out at the function's result type; an integer AVG (the one case where
  // that differs from the declared column) is truncated into it.
  for (size_t i = 0; i < aggregates_.size(); ++i) {
    const auto& declared = outputType->childAt(numLeadingColumns_ + i);
    const auto& functionType = aggregates_[i].function->resultType();
    auto result = BaseVector::create(functionType, 1, memoryPool());
    aggregates_[i].function->extractValues(&row, 1, &result);
    if (functionType->kind() != declared->kind()) {
      result = truncateToInteger(result, declared, memoryPool());
    }
    children[numLeadingColumns_ + i] = result;
  }

  auto output = std::make_shared<RowVector>(
      memoryPool(), outputType, nullptr, 1, std::move(children));
  pushOutput(
      std::make_shared<StreamRecord>(getPlanNodeId(), std::move(output)));
}

int64_t WindowAggregator::windowStart(int64_t windowEnd) const {
  return windowEnd - node_->size();
}

void WindowAggregator::registerFire(
    const StateKeyHandle& key,
    int64_t windowEnd) {
  registerFireTimer(
      SerializedStateKey(keySerializer_->serialize(key)), windowEnd);
}

void WindowAggregator::registerFireTimer(
    const SerializedStateKey& key,
    int64_t windowEnd) {
  // Due timestamp = window_end - 1 (matching Flink's maxTimestamp).
  const int64_t dueTs =
      WindowTimezoneUtil::toEpochMillsForTimer(windowEnd - 1, tz_);
  pendingFires_.insert(FireKey{key, windowEnd});
  if (node_->isEventTime()) {
    timerService_->registerEventTimeTimer(key, SliceEndNs(windowEnd), dueTs);
  } else {
    timerService_->registerProcessingTimeTimer(
        key, SliceEndNs(windowEnd), dueTs);
  }
}

void WindowAggregator::initializeRows(char** rows, size_t numRows) {
  std::vector<vector_size_t> indices(numRows);
  for (size_t i = 0; i < numRows; ++i) {
    indices[i] = static_cast<vector_size_t>(i);
  }
  for (auto& aggregate : aggregates_) {
    aggregate.function->initializeNewGroups(
        rows,
        folly::Range<const vector_size_t*>(indices.data(), indices.size()));
  }
}

void WindowAggregator::mergeRow(
    char* row,
    const std::vector<VectorPtr>& columns) {
  for (size_t i = 0; i < aggregates_.size(); ++i) {
    // Reused single-argument vector: the merge consumes the input
    singleIntermediateArg_[0] = columns[i];
    aggregates_[i].function->addSingleGroupIntermediateResults(
        row, SelectivityVector(1), singleIntermediateArg_, false);
  }
}

void WindowAggregator::rebuildFireIndex() {
  // The timers are not persisted: one is registered for every live slice,
  // for the first window that still owes the slice a result. A HOP slice
  // whose earlier windows fired before the checkpoint keeps only those
  // windows' later owners, which the restored progress tells apart.
  state_->forEachEntry([this](const StateKeyHandle& key, const SliceEndNs& ns) {
    if (!isHop_) {
      registerFire(key, ns.sliceEnd());
      return;
    }
    const SerializedStateKey serialized(keySerializer_->serialize(key));
    slicesWithData_.insert(FireKey{serialized, ns.sliceEnd()});
    if (const auto windowEnd =
            firstUnfiredWindowEnd(ns.sliceEnd(), key.keyGroup())) {
      registerFireTimer(serialized, *windowEnd);
    }
  });
}

} // namespace facebook::velox::stateful
