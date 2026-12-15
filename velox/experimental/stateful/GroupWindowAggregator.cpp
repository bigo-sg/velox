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

#include "velox/experimental/stateful/GroupWindowAggregator.h"

#include <array>
#include <utility>

#include "velox/exec/Aggregate.h"
#include "velox/experimental/stateful/RowKind.h"
#include "velox/experimental/stateful/window/TimeWindowUtil.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/SelectivityVector.h"

namespace facebook::velox::stateful {

namespace {

// Fills one single-row window property column with raw epoch millis: the
// TIMESTAMP(3) form (the window boundary and time attribute columns) or
// the BIGINT form.
void fillWindowPropertyMillis(const VectorPtr& column, int64_t millis) {
  switch (column->type()->kind()) {
    case TypeKind::TIMESTAMP: {
      auto* flat = column->asFlatVector<Timestamp>();
      flat->set(0, Timestamp::fromMillis(millis));
      break;
    }
    case TypeKind::BIGINT: {
      auto* flat = column->asFlatVector<int64_t>();
      flat->set(0, millis);
      break;
    }
    default:
      VELOX_UNSUPPORTED(
          "group window aggregation cannot emit a window property column of type {}",
          column->type()->toString());
  }
}

} // namespace

GroupWindowAggregator::GroupWindowAggregator(
    std::unique_ptr<GroupWindowAggsHandler> windowAggsHandler,
    std::vector<StatefulOperatorPtr> targets,
    const std::shared_ptr<const GroupWindowAggregationNode>& node)
    : StatefulOperator(std::move(windowAggsHandler), std::move(targets)),
      node_(node) {
  windowAggsHandler_ = dynamic_cast<GroupWindowAggsHandler*>(op().get());
  VELOX_CHECK_NOT_NULL(
      windowAggsHandler_,
      "GroupWindowAggregator must wrap a GroupWindowAggsHandler");
}

void GroupWindowAggregator::initialize() {
  windowAggsHandler_->initializeWindowAggregates(
      node_->inputType(),
      static_cast<uint32_t>(node_->stateKeySpec()->keyChannels().size()),
      op()->operatorCtx()->driverCtx()->queryConfig());

  // Window facilities from the plan's window parameters: the SESSION
  // assigner (the only window kind of this PR batch; the plan node's
  // constructor fails loud on any other windowType), the AfterEndOfWindow
  // trigger, and the operator-owned event-time timer service (the old
  // stateHandler entry is NYI on the typed backends).
  windowAssigner_ = std::make_shared<SessionWindowAssigner>(
      node_->gap(), node_->isEventTime());
  trigger_ = std::make_shared<AfterEndOfWindow>();
  windowTimerService_ =
      std::make_shared<InternalTimerService<StateKeyHandle, TimeWindow>>(this);
  triggerContext_ = std::make_shared<WindowTriggerContext>(this);
  windowContext_ = std::make_shared<WindowContext>(this);
  triggerContext_->open();

  StatefulOperator::initialize();
}

void GroupWindowAggregator::initializeStateBackend(StateBackend* stateBackend) {
  const auto& spec = *node_->stateKeySpec();
  keyedBackend_ = stateBackend->createKeyedStateBackend(spec, memoryPool());
  keySelector_ = std::make_unique<KeySelector>(
      keyedBackend_->keySpace(), spec.keyChannels());

  std::vector<exec::Aggregate*> aggregates;
  std::vector<exec::Accumulator> accumulators;
  aggregates.reserve(windowAggsHandler_->aggregates().size());
  accumulators.reserve(aggregates.size());
  for (const auto& aggregate : windowAggsHandler_->aggregates()) {
    aggregates.push_back(aggregate.function.get());
    accumulators.emplace_back(
        aggregate.function.get(), aggregate.intermediateType);
  }
  AggregatingStateDescriptor descriptor(
      "window-aggs",
      std::move(aggregates),
      std::move(accumulators),
      [this](char** rows, size_t numRows) {
        windowAggsHandler_->initializeRows(rows, numRows);
      },
      [this](char* row, const std::vector<VectorPtr>& columns) {
        windowAggsHandler_->mergeRow(row, columns);
      },
      memoryPool());
  state_ = keyedBackend_->getOrCreateAggregatingState<TimeWindow>(descriptor);

  {
    // The session mapping lives under the fixed VoidNamespace: the map
    // itself is the per-key window table (actual window -> state window).
    MapStateDescriptor<TimeWindow, TimeWindow> mappingDescriptor(
        "session-window-mapping",
        std::make_shared<TimeWindowSerializer>(),
        std::make_shared<TimeWindowSerializer>(),
        memoryPool());
    mappingState_ =
        keyedBackend_
            ->getOrCreateMapState<VoidNamespace, TimeWindow, TimeWindow>(
                mappingDescriptor);
    windowFunction_ = std::make_unique<MergingWindowProcessFunction>(
        std::dynamic_pointer_cast<MergingWindowAssigner>(windowAssigner_),
        windowAggsHandler_,
        node_->allowedLateness(),
        mappingState_);
  }
  windowFunction_->open(windowContext_);

  StatefulOperator::initializeStateBackend(stateBackend);
}

void GroupWindowAggregator::checkInputRowKinds(
    const StreamRecord& record) const {
  const auto& kinds = record.rowKind();
  if (kinds == nullptr) {
    return; // appendOnly: all INSERT.
  }
  for (auto i = 0; i < kinds->size(); ++i) {
    if (kinds->valueAt(i) != static_cast<int8_t>(RowKind::INSERT)) {
      // Retract input (UPDATE_BEFORE / UPDATE_AFTER / DELETE) is not
      // supported yet; it arrives with the retract-to-window support.
      VELOX_UNSUPPORTED(
          "group window aggregation in insert-only mode received a non-INSERT row "
          "kind {} at row {}",
          static_cast<int32_t>(kinds->valueAt(i)),
          i);
    }
  }
}

void GroupWindowAggregator::addInput(StreamElementPtr input) {
  auto record = std::static_pointer_cast<StreamRecord>(input);
  checkInputRowKinds(*record);
  const auto& inputVector = record->record();
  const auto numRows = inputVector->size();
  if (numRows == 0) {
    return; // this operator's own empty-batch defense.
  }

  keySelector_->probe(inputVector);

  // A TIMESTAMP rowtime column carries the raw millis as-is (session zone
  // UTC, shift 0); a BIGINT rowtime column carries raw millis directly.
  auto rowtimeVector = inputVector->childAt(node_->rowtimeIndex());
  const auto& rowtimeColumn = *rowtimeVector;
  std::vector<int64_t> rowtimes;
  rowtimes.reserve(numRows);
  switch (rowtimeColumn.typeKind()) {
    case TypeKind::TIMESTAMP: {
      const auto* timestamps = rowtimeVector->as<SimpleVector<Timestamp>>();
      VELOX_CHECK_NOT_NULL(
          timestamps, "the rowtime TIMESTAMP vector is not a simple vector");
      for (vector_size_t row = 0; row < numRows; ++row) {
        VELOX_CHECK(
            !timestamps->isNullAt(row),
            "group window aggregation received a null rowtime at row {}",
            row);
        rowtimes.push_back(timestamps->valueAt(row).toMillis());
      }
      break;
    }
    case TypeKind::BIGINT: {
      const auto* millis = rowtimeVector->as<SimpleVector<int64_t>>();
      VELOX_CHECK_NOT_NULL(
          millis, "the rowtime BIGINT vector is not a simple vector");
      for (vector_size_t row = 0; row < numRows; ++row) {
        VELOX_CHECK(
            !millis->isNullAt(row),
            "group window aggregation received a null rowtime at row {}",
            row);
        rowtimes.push_back(millis->valueAt(row));
      }
      break;
    }
    default:
      VELOX_UNSUPPORTED(
          "group window aggregation requires a TIMESTAMP or BIGINT rowtime column, got {}",
          rowtimeColumn.type()->toString());
  }

  // Per-aggregate arguments, shared by every row of the batch.
  std::vector<std::vector<VectorPtr>> aggregateArgs;
  aggregateArgs.reserve(windowAggsHandler_->aggregates().size());
  for (const auto& aggregate : windowAggsHandler_->aggregates()) {
    aggregateArgs.push_back(
        windowAggsHandler_->aggregateArgs(aggregate, inputVector));
  }

  // Pass 1 (per row): window assignment, merging and the lateness filter.
  // Only the assignment is recorded here; accumulator rows are resolved
  // after the whole batch is assigned, because a later merge in the batch
  // retires the state window an earlier row was assigned to.
  std::vector<const StateKeyHandle*> rowKeys(numRows, nullptr);
  std::vector<TimeWindow> rowActualWindows(numRows);
  SelectivityVector assigned(numRows, false);
  for (vector_size_t row = 0; row < numRows; ++row) {
    const auto& key = keySelector_->keys()[row];
    currentKey_.emplace(key);
    const auto stateWindows =
        windowFunction_->assignStateNamespace(key, nullptr, rowtimes[row]);
    const auto actualWindows =
        windowFunction_->assignActualWindows(nullptr, rowtimes[row]);
    if (actualWindows.empty()) {
      ++numLateRecordsDropped_;
      continue;
    }
    VELOX_CHECK_EQ(
        stateWindows.size(),
        actualWindows.size(),
        "group window aggregation: the state windows and the actual windows of "
        "a row must have the same count");
    rowKeys[row] = &key;
    rowActualWindows[row] = actualWindows[0];
    assigned.setValid(row, true);
  }
  assigned.updateBounds();

  // Pass 2 (batch): every merge of the batch has landed. A merge can re-point
  // an earlier row's window to another state window, so the accumulator row
  // is resolved through the mapping by the row's actual window here, never
  // from a state window recorded in pass 1. The whole batch is then
  // accumulated with one multi-group call per aggregate.
  std::vector<TimeWindow> owningWindows(numRows);
  if (assigned.hasSelections()) {
    std::vector<char*> groups(numRows, nullptr);
    assigned.applyToSelected([&](vector_size_t row) {
      currentKey_.emplace(*rowKeys[row]);
      groups[row] = windowFunction_->getOrCreateAggregateAccumulator(
          *rowKeys[row], rowActualWindows[row], owningWindows[row]);
    });
    for (size_t a = 0; a < windowAggsHandler_->aggregates().size(); ++a) {
      windowAggsHandler_->aggregates()[a].function->addRawInput(
          groups.data(), assigned, aggregateArgs[a], false);
    }
  }

  // Pass 3 (per row): the trigger sees the window the row ended up in, as
  // in Flink. Several rows can share a window; registering its timers again
  // is a no-op in the timer service.
  assigned.applyToSelected([&](vector_size_t row) {
    const auto& key = *rowKeys[row];
    currentKey_.emplace(key);
    TimeWindow window = owningWindows[row];
    if (triggerContext_->onElement(
            key, nullptr, window.maxTimestamp(), window)) {
      emitWindowResult(key, window);
    }
    registerCleanupTimer(key, window);
  });

  // Batch boundary: reclaim key rows no state entry references; drop the
  // in-flight window cache (its keys are row views that must not outlive
  // the batch - the mapping state reloads on the next access).
  windowFunction_->clearCache();
  keyedBackend_->reclaim();
}

void GroupWindowAggregator::processWatermark(int64_t timestamp) {
  // isWindowLate and the trigger decisions read the operator-held
  // watermark; advance it before the timers pop.
  lastWatermark_ = timestamp;
  if (windowTimerService_) {
    windowTimerService_->advanceWatermark(timestamp);
  }
  StatefulOperator::processWatermark(timestamp);
}

void GroupWindowAggregator::onEventTime(
    std::shared_ptr<TimerHeapInternalTimer<StateKeyHandle, TimeWindow>> timer) {
  currentKey_.emplace(timer->key());
  const TimeWindow window = timer->ns();
  const int64_t time = timer->timestamp();
  // Runs under the timer service's queue lock: re-entering the queue for
  // any other registration would deadlock (see inTimerCallback_). The guard
  // clears both marks on scope exit, so an exception thrown by the emission
  // or the cleanup leaves the operator in the not-in-callback state.
  inTimerCallback_ = true;
  firedTimer_ = std::move(timer);
  struct CallbackScope {
    GroupWindowAggregator& owner;
    ~CallbackScope() {
      owner.firedTimer_ = nullptr;
      owner.inTimerCallback_ = false;
    }
  } callbackScope{*this};
  if (triggerContext_->onEventTime(window, time)) {
    emitWindowResult(firedTimer_->key(), window);
  }
  if (windowAssigner_->isEventTime()) {
    // At allowedLateness = 0 the fire and cleanup timers are the same
    // registration and dedup into this one pop.
    windowFunction_->cleanWindowIfNeeded(window, time);
  }
}

void GroupWindowAggregator::registerCleanupTimer(
    const StateKeyHandle& key,
    TimeWindow window) {
  int64_t cleanupTime = TimeWindowUtil::toEpochMillsForTimer(
      TimeWindowUtil::cleanupTime(
          window.maxTimestamp(),
          node_->allowedLateness(),
          node_->isEventTime()),
      0);
  if (cleanupTime == INT64_MAX) {
    // Do not set a GC timer for "end of time".
    return;
  }

  if (windowAssigner_->isEventTime()) {
    triggerContext_->registerEventTimeTimer(key, window, cleanupTime);
  } else {
    triggerContext_->registerProcessingTimeTimer(key, window, cleanupTime);
  }
}

void GroupWindowAggregator::emitWindowResult(
    const StateKeyHandle& key,
    TimeWindow window) {
  // The row assembly assumes the conventional output layout: keys, then
  // aggregates, then the window property columns at the tail. The planner
  // always produces it; a hand-built node with another order would emit
  // columns that disagree with the declared output type.
  const auto& outputType = node_->outputType();
  const int32_t numKeys =
      static_cast<int32_t>(node_->stateKeySpec()->keyChannels().size());
  const int32_t numAggs =
      static_cast<int32_t>(windowAggsHandler_->aggregates().size());
  const int32_t windowStartIndex = node_->windowStartIndex();
  const int32_t windowEndIndex = node_->windowEndIndex();
  VELOX_CHECK(
      (windowStartIndex == -1 || windowStartIndex == numKeys + numAggs) &&
          (windowEndIndex == -1 || windowEndIndex == numKeys + numAggs ||
           windowEndIndex == numKeys + numAggs + 1),
      "group window aggregation expects the window property columns at the "
      "output tail (keys, aggregates, then window start / end and the time "
      "attributes), got "
      "windowStartIndex={}, windowEndIndex={}, numKeys={}, numAggs={}",
      windowStartIndex,
      windowEndIndex,
      numKeys,
      numAggs);

  // An empty window (no state entry) emits nothing.
  char* stateRow =
      windowFunction_->prepareAggregateAccumulatorForEmit(key, window);
  if (stateRow == nullptr) {
    return;
  }

  std::vector<VectorPtr> children;
  children.reserve(outputType->size());

  if (numKeys > 0) {
    const std::array<StateKeyHandle, 1> keys{key};
    const std::array<vector_size_t, 1> rowNumbers{0};
    for (int32_t k = 0; k < numKeys; ++k) {
      VectorPtr keyColumn =
          BaseVector::create(outputType->childAt(k), 1, memoryPool());
      keySelector_->extractKeyColumn(keys, rowNumbers, k, 0, keyColumn);
      children.push_back(std::move(keyColumn));
    }
  }

  std::vector<char*> stateRows{stateRow};
  std::vector<VectorPtr> values;
  windowAggsHandler_->extractValues(stateRows, values);
  for (size_t a = 0; a < windowAggsHandler_->aggregates().size(); ++a) {
    children.push_back(std::move(values[a]));
  }

  // The planner orders the window property columns [start, end, rowtime,
  // proctime] (WindowPropertiesRule). Flink fills rowtime with the window's
  // maxTimestamp and leaves proctime null; the emission must cover every
  // declared column because the Java bridge slices rowType.size() children
  // off the emitted row.
  int32_t timeAttributeOrdinal = 0;
  for (int32_t c = numKeys + numAggs; c < outputType->size(); ++c) {
    VectorPtr column =
        BaseVector::create(outputType->childAt(c), 1, memoryPool());
    if (c == windowStartIndex || c == windowEndIndex) {
      fillWindowPropertyMillis(
          column, c == windowStartIndex ? window.start() : window.end());
    } else if (timeAttributeOrdinal == 0) {
      fillWindowPropertyMillis(column, window.maxTimestamp());
      ++timeAttributeOrdinal;
    } else if (timeAttributeOrdinal == 1) {
      column->setNull(0, true);
      ++timeAttributeOrdinal;
    } else {
      VELOX_UNSUPPORTED(
          "group window aggregation cannot emit more time attribute columns "
          "than [rowtime, proctime] at column {}",
          c);
    }
    children.push_back(std::move(column));
  }

  auto output = std::make_shared<RowVector>(
      memoryPool(), outputType, BufferPtr(nullptr), 1, std::move(children));
  // Default EMIT strategy: every emission is an INSERT.
  pushOutput(
      std::make_shared<StreamRecord>(getPlanNodeId(), std::move(output)));
}

void GroupWindowAggregator::close() {
  // Reverse construction order, with the backend still open: the state
  // handles reference rows of the backend's key space and capture this
  // operator and the handler through their descriptor closures, so they go
  // first.
  windowFunction_.reset();
  state_.reset();
  mappingState_.reset();
  if (windowTimerService_) {
    windowTimerService_->close();
    windowTimerService_.reset();
  }
  triggerContext_.reset();
  windowContext_.reset();
  trigger_.reset();
  windowAssigner_.reset();
  keySelector_.reset();
  // The backend is closed while the aggregate handler that its accumulators
  // call into is still alive. It lives in the StatefulOperator base slot,
  // and its close is idempotent, so the base close below only finds it
  // already closed.
  if (keyedBackend_) {
    keyedBackend_->close();
  }
  StatefulOperator::close();
}

GroupWindowAggregator::~GroupWindowAggregator() {
  close();
}

void GroupWindowAggregator::WindowTriggerContext::open() {
  owner_->trigger_->open(shared_from_this());
}

bool GroupWindowAggregator::WindowTriggerContext::onElement(
    const StateKeyHandle& key,
    RowVectorPtr row,
    int64_t timestamp,
    TimeWindow window) {
  return owner_->trigger_->onElement(key, std::move(row), timestamp, window);
}

bool GroupWindowAggregator::WindowTriggerContext::onProcessingTime(
    TimeWindow window,
    int64_t time) {
  return owner_->trigger_->onProcessingTime(window, time);
}

bool GroupWindowAggregator::WindowTriggerContext::onEventTime(
    TimeWindow window,
    int64_t time) {
  return owner_->trigger_->onEventTime(window, time);
}

void GroupWindowAggregator::WindowTriggerContext::onMerge(
    const StateKeyHandle& key,
    TimeWindow window) {
  owner_->trigger_->onMerge(key, window, nullptr);
}

int64_t
GroupWindowAggregator::WindowTriggerContext::getCurrentProcessingTime() {
  return TimeWindowUtil::getCurrentProcessingTime();
}

int64_t GroupWindowAggregator::WindowTriggerContext::getCurrentWatermark() {
  // The timer service's currentWatermark is the earliest pending timer,
  // not the watermark; the operator-held one is the real watermark.
  return owner_->lastWatermark_;
}

void GroupWindowAggregator::WindowTriggerContext::registerProcessingTimeTimer(
    const StateKeyHandle& key,
    TimeWindow window,
    int64_t time) {
  // Processing-time timers are not supported yet; they arrive with the
  // processing-time windows.
  VELOX_UNSUPPORTED(
      "group window aggregation does not support processing-time timers");
}

void GroupWindowAggregator::WindowTriggerContext::registerEventTimeTimer(
    const StateKeyHandle& key,
    TimeWindow window,
    int64_t time) {
  // Re-entrant registration during the onEventTime callback would deadlock
  // the queue lock (see inTimerCallback_).
  VELOX_CHECK(
      !owner_->inTimerCallback_,
      "registering a timer inside onEventTime would deadlock the timer queue");
  owner_->windowTimerService_->registerEventTimeTimer(
      StateKeyHandle(key), window, time);
}

void GroupWindowAggregator::WindowTriggerContext::deleteProcessingTimeTimer(
    const StateKeyHandle& key,
    TimeWindow window,
    int64_t time) {
  VELOX_UNSUPPORTED(
      "group window aggregation does not support processing-time timers");
}

void GroupWindowAggregator::WindowTriggerContext::deleteEventTimeTimer(
    const StateKeyHandle& key,
    TimeWindow window,
    int64_t time) {
  if (owner_->inTimerCallback_) {
    // Deleting the fired registration itself is the expected no-op from
    // the cleanup chain; any other re-entrant delete is a bug and fails
    // loud instead of silently dropping a live timer.
    VELOX_CHECK_NOT_NULL(
        owner_->firedTimer_,
        "the fired timer is not tracked inside onEventTime");
    const auto& fired = *owner_->firedTimer_;
    VELOX_CHECK(
        fired.key().equals(key) && fired.ns() == window &&
            fired.timestamp() == time,
        "deleting a timer other than the fired one inside onEventTime would "
        "deadlock the timer queue: ({}, {})",
        window.toString(),
        time);
    return;
  }
  owner_->windowTimerService_->deleteEventTimeTimer(
      StateKeyHandle(key), window, time);
}

int GroupWindowAggregator::WindowTriggerContext::getShiftTimeZone() {
  return 0; // The TIMESTAMP_LTZ zone shift is not supported yet.
}

void GroupWindowAggregator::WindowTriggerContext::clear(
    const StateKeyHandle& key,
    TimeWindow window) {
  owner_->trigger_->clear(key, window);
}

StatePtr GroupWindowAggregator::WindowTriggerContext::getPartitionedState(
    StateDescriptor& /*stateDescriptor*/) {
  // The pre-generic stateHandler plane is gone; trigger-side state arrives
  // with the EMIT strategies.
  VELOX_NYI("trigger partitioned state is not supported");
}

void GroupWindowAggregator::WindowTriggerContext::mergePartitionedState(
    StateDescriptor& /*stateDescriptor*/) {
  VELOX_NYI("trigger partitioned state is not supported");
}

const StateKeyHandle& GroupWindowAggregator::WindowContext::currentKey() {
  VELOX_CHECK(
      owner_->currentKey_.has_value(),
      "the window context is used before a key is set");
  return *owner_->currentKey_;
}

int64_t GroupWindowAggregator::WindowContext::currentProcessingTime() {
  return TimeWindowUtil::getCurrentProcessingTime();
}

int64_t GroupWindowAggregator::WindowContext::currentWatermark() {
  return owner_->lastWatermark_;
}

int GroupWindowAggregator::WindowContext::getShiftTimeZone() {
  return 0; // The TIMESTAMP_LTZ zone shift is not supported yet.
}

char* GroupWindowAggregator::WindowContext::getWindowAccumulators(
    TimeWindow window) {
  // The state exposes no read-only lookup; a miss materializes a row. Roll
  // that back so a window without an accumulator stays without one.
  const auto& key = currentKey();
  char* row = nullptr;
  bool created = false;
  owner_->state_->rows({&key, 1}, TimeWindow(window), &row, &created);
  if (created) {
    owner_->state_->remove(key, TimeWindow(window));
    return nullptr;
  }
  return row;
}

char* GroupWindowAggregator::WindowContext::getOrCreateWindowAccumulators(
    TimeWindow window) {
  return owner_->state_->row(currentKey(), TimeWindow(window));
}

void GroupWindowAggregator::WindowContext::clearWindowState(TimeWindow window) {
  owner_->state_->remove(currentKey(), TimeWindow(window));
}

void GroupWindowAggregator::WindowContext::clearPreviousState(
    TimeWindow /*window*/) {
  // Previous state is disabled in session windows.
}

void GroupWindowAggregator::WindowContext::clearTrigger(TimeWindow window) {
  owner_->triggerContext_->clear(currentKey(), window);
}

void GroupWindowAggregator::WindowContext::onMerge(
    TimeWindow newWindow,
    std::vector<TimeWindow>& /*mergedWindows*/) {
  owner_->triggerContext_->onMerge(currentKey(), newWindow);
}

void GroupWindowAggregator::WindowContext::deleteCleanupTimer(
    TimeWindow window) {
  int64_t cleanupTime = TimeWindowUtil::toEpochMillsForTimer(
      TimeWindowUtil::cleanupTime(
          window.maxTimestamp(),
          owner_->node_->allowedLateness(),
          owner_->windowAssigner_->isEventTime()),
      getShiftTimeZone());
  if (cleanupTime == INT64_MAX) {
    // no need to clean up because we didn't set one
    return;
  }
  if (owner_->windowAssigner_->isEventTime()) {
    owner_->triggerContext_->deleteEventTimeTimer(
        currentKey(), window, cleanupTime);
  } else {
    owner_->triggerContext_->deleteProcessingTimeTimer(
        currentKey(), window, cleanupTime);
  }
}

} // namespace facebook::velox::stateful
