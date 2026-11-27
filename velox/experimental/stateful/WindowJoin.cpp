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
#include <map>

#include "velox/experimental/stateful/WindowJoin.h"

#include "velox/common/base/BitUtil.h"
#include "velox/experimental/stateful/RowKind.h"
#include "velox/experimental/stateful/StateKeySpec.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/StateKeyHandle.h"

namespace facebook::velox::stateful {

namespace {

// One dictionary-wrapped view of the rows at 'rows' over 'input'.
RowVectorPtr dictionaryView(
    const RowVectorPtr& input,
    const std::vector<vector_size_t>& rows,
    memory::MemoryPool* pool) {
  const auto m = static_cast<vector_size_t>(rows.size());
  auto indices = allocateIndices(m, pool);
  std::copy(rows.begin(), rows.end(), indices->asMutable<vector_size_t>());
  auto view = std::make_shared<RowVector>(
      pool,
      input->type(),
      BufferPtr(nullptr),
      m,
      std::vector<VectorPtr>(input->childrenSize()));
  for (vector_size_t c = 0; c < input->childrenSize(); ++c) {
    view->childAt(c) =
        BaseVector::wrapInDictionary(nullptr, indices, m, input->childAt(c));
  }
  view->updateContainsLazyNotLoaded();
  return view;
}

RowVectorPtr mergeSide(
    const std::vector<RowVectorPtr>& rows,
    memory::MemoryPool* pool) {
  if (rows.empty()) {
    return nullptr;
  }
  if (rows.size() == 1) {
    return rows[0];
  }
  return TimeWindowUtil::mergeVectors(
      std::list<RowVectorPtr>(rows.begin(), rows.end()), pool);
}

} // namespace

WindowJoin::WindowJoin(
    std::unique_ptr<exec::Operator> leftInput,
    std::unique_ptr<exec::Operator> rightInput,
    std::unique_ptr<exec::Operator> probe,
    std::vector<std::unique_ptr<StatefulOperator>> targets,
    std::shared_ptr<const StreamWindowJoinNode> node)
    : StatefulOperator(std::move(probe), std::move(targets)),
      leftInput_(std::move(leftInput)),
      rightInput_(std::move(rightInput)),
      node_(std::move(node)),
      probe_(static_cast<exec::NestedLoopJoinProbe*>(op().get())) {}

void WindowJoin::initialize() {
  StatefulOperator::initialize();
  leftInput_->initialize();
  rightInput_->initialize();
}

bool WindowJoin::isFinished() {
  return leftInput_->isFinished() && rightInput_->isFinished();
}

void WindowJoin::initializeStateBackend(StateBackend* stateBackend) {
  const auto& leftChannels = node_->leftKeyChannels();
  const auto& rightChannels = node_->rightKeyChannels();
  const auto leftInputType = node_->sources()[0]->outputType();
  const auto rightInputType = node_->sources()[1]->outputType();

  std::vector<TypePtr> keyTypes;
  keyTypes.reserve(leftChannels.size());
  for (auto channel : leftChannels) {
    keyTypes.push_back(leftInputType->childAt(channel));
  }
  // The backend lives in the base class slot so the checkpoint walk
  // reaches it through ownedKeyedStateBackend(). Both key selectors bind
  // to its key index, and the two list states are registered here: this is
  // the checkpoint contract's registration point, one name is one state.
  keyedBackend_ = stateBackend->createKeyedStateBackend(
      StateKeySpec(leftChannels, std::move(keyTypes)), op()->pool());
  leftKeySelector_ =
      std::make_unique<KeySelector>(keyedBackend_->keySpace(), leftChannels);
  rightKeySelector_ =
      std::make_unique<KeySelector>(keyedBackend_->keySpace(), rightChannels);
  leftState_ = keyedBackend_->getOrCreateListState<VoidNamespace>(
      ListStateDescriptor<RowVectorPtr>(
          "left-records",
          std::make_shared<ComplexVectorSerializer<RowVectorPtr>>(
              leftInputType, op()->pool()),
          op()->pool()));
  rightState_ = keyedBackend_->getOrCreateListState<VoidNamespace>(
      ListStateDescriptor<RowVectorPtr>(
          "right-records",
          std::make_shared<ComplexVectorSerializer<RowVectorPtr>>(
              rightInputType, op()->pool()),
          op()->pool()));
  timerService_ =
      std::make_unique<InternalTimerService<StateKeyHandle, int64_t>>(this);
  // The planner only offloads joins without a residual join condition;
  // enforce it here rather than trusting the plan.
  if (node_->probe()->joinCondition() != nullptr) {
    VELOX_UNSUPPORTED("WindowJoin does not support a residual join condition");
  }
  fastPath_ = true;
  StatefulOperator::initializeStateBackend(stateBackend);
}

void WindowJoin::fillWindowEnds(const RowVectorPtr& rows, int windowEndIndex) {
  const auto* child = rows->childAt(windowEndIndex).get();
  const auto numRows = rows->size();
  windowEnds_.resize(numRows);
  if (const auto* bigint = child->asFlatVector<int64_t>()) {
    std::copy(
        bigint->rawValues(), bigint->rawValues() + numRows, windowEnds_.data());
  } else if (const auto* ts = child->asFlatVector<Timestamp>()) {
    for (vector_size_t i = 0; i < numRows; ++i) {
      windowEnds_[i] = ts->rawValues()[i].toMillis();
    }
  } else {
    VELOX_FAIL(
        "Window join needs a BIGINT or TIMESTAMP window-end column, got {}",
        child->type()->toString());
  }
}

void WindowJoin::advance() {
  // The input scans hand a blocking future out through isBlocked() and
  // assert if getOutput() is polled again before that. A side that came
  // back empty is parked on that future until it is ready; the task enters
  // advance() on every next(), and the glue calls next() again once more
  // input has arrived.
  if (!leftWait_.valid() || leftWait_.isReady()) {
    leftWait_ = ContinueFuture::makeEmpty();
    if (auto leftResult = leftInput_->getOutput()) {
      const auto record =
          StreamRecord::create(leftInput_->planNodeId(), std::move(leftResult));
      fileRecord(
          *record,
          leftKeySelector_.get(),
          node_->leftWindowEndIndex(),
          leftState_.get(),
          &leftLateRecordsDropped_);
    } else {
      leftInput_->isBlocked(&leftWait_);
    }
  }
  if (!rightWait_.valid() || rightWait_.isReady()) {
    rightWait_ = ContinueFuture::makeEmpty();
    if (auto rightResult = rightInput_->getOutput()) {
      const auto record = StreamRecord::create(
          rightInput_->planNodeId(), std::move(rightResult));
      fileRecord(
          *record,
          rightKeySelector_.get(),
          node_->rightWindowEndIndex(),
          rightState_.get(),
          &rightLateRecordsDropped_);
    } else {
      rightInput_->isBlocked(&rightWait_);
    }
  }
  if (keyedBackend_) {
    keyedBackend_->reclaim();
  }
}

void WindowJoin::fileRecord(
    const StreamRecord& record,
    KeySelector* keySelector,
    int windowEndIndex,
    JoinListState* state,
    uint64_t* lateRecordsDropped) {
  const auto& rows = record.record();
  for (const auto& child : rows->children()) {
    child->loadedVector();
  }
  keySelector->probe(rows);
  const auto distinctKeys = keySelector->distinctKeys();
  const auto repRows = keySelector->repRow();
  const auto& groups = keySelector->groupRows();
  fillWindowEnds(rows, windowEndIndex);

  // The composite key (join key..., window end) already carries the window,
  // so the rows of one distinct key form one state entry. groupRows()[d]
  // selects exactly the input rows of distinctKeys()[d], and repRows()[d]
  // is one of them: its window end is the group's.
  for (size_t d = 0; d < distinctKeys.size(); ++d) {
    const int64_t we = windowEnds_[repRows[d]];
    groupRows_.clear();
    for (vector_size_t i = 0; i < rows->size(); ++i) {
      if (groups[d].isValid(i)) {
        groupRows_.push_back(i);
      }
    }
    // The timer service's currentWatermark() is the earliest pending timer,
    // not the progressed watermark; the lateness criterion follows the
    // operator's combined watermark.
    if (TimeWindowUtil::isWindowFired(
            we, combinedWatermark_, node_->shiftTimeZone())) {
      *lateRecordsDropped += groupRows_.size();
      continue;
    }
    state->add(
        distinctKeys[d],
        VoidNamespace{},
        dictionaryView(rows, groupRows_, op()->pool()));
    timerService_->registerEventTimeTimer(
        distinctKeys[d],
        we,
        TimeWindowUtil::toEpochMillsForTimer(we - 1, node_->shiftTimeZone()));
  }
}

void WindowJoin::processWatermark(int64_t timestamp, int32_t index) {
  auto& side = index == 0 ? leftMinWatermark_ : rightMinWatermark_;
  side = std::max(side, timestamp);
  const int64_t combined = std::min(leftMinWatermark_, rightMinWatermark_);
  if (combined > combinedWatermark_) {
    combinedWatermark_ = combined;
    // Fires onEventTime synchronously: fired records are pushed before the
    // base propagates the watermark below.
    timerService_->advanceWatermark(combined);
    flushCrossOutputs();
  }
  StatefulOperator::processWatermark(timestamp, index);
}

void WindowJoin::onEventTime(
    std::shared_ptr<TimerHeapInternalTimer<StateKeyHandle, int64_t>> timer) {
  // The timer service dedupes (key, ns, timestamp) triples, so the first
  // fire removes the state; a duplicate timer finds empty state and is a
  // no-op (join checks emptiness).
  join(timer->key(), timer->ns());
}

void WindowJoin::join(const StateKeyHandle& key, int64_t window) {
  auto leftRows = leftState_->get(key, VoidNamespace{});
  auto rightRows = rightState_->get(key, VoidNamespace{});
  if (leftRows.empty() || rightRows.empty()) {
    // The window fired without a pair: its state still goes on both sides,
    // as Flink's WindowJoinOperator does.
    leftState_->remove(key, VoidNamespace{});
    rightState_->remove(key, VoidNamespace{});
    return;
  }

  if (fastPath_) {
    // The (key..., window end) buckets already enforce every key-equality
    // conjunct, so the cross product needs no condition evaluation;
    // null-key pairs are dropped inside emitCrossProduct.
    emitCrossProduct(leftRows, rightRows);
  } else {
    // General route: the velox NestedLoopJoinProbe evaluates the join
    // condition and assembles the output. The right rows become this
    // window's build side; the left rows are probed against it.
    // setBuildData replaces the previous window's build vectors, so the
    // probe is reusable across windows without resetting.
    probe_->setBuildData(rightRows);
    for (const auto& leftVec : leftRows) {
      if (!probe_->needsInput()) {
        while (auto output = probe_->getOutput()) {
          pushOutput(std::make_shared<StreamRecord>(
              getPlanNodeId(), std::move(output)));
        }
      }
      VELOX_CHECK(
          probe_->needsInput(), "NestedLoopJoinProbe is not ready for input");
      probe_->addInput(leftVec);
      while (auto output = probe_->getOutput()) {
        pushOutput(
            std::make_shared<StreamRecord>(getPlanNodeId(), std::move(output)));
      }
    }
  }

  leftState_->remove(key, VoidNamespace{});
  rightState_->remove(key, VoidNamespace{});
}

void WindowJoin::emitCrossProduct(
    const std::vector<RowVectorPtr>& leftRows,
    const std::vector<RowVectorPtr>& rightRows) {
  const auto L = mergeSide(leftRows, op()->pool());
  const auto R = mergeSide(rightRows, op()->pool());
  // INNER semantics: a NULL in any key column makes the equality
  // unsatisfiable; the fast path skips the probe condition, so drop
  // null-key rows here instead.
  bool leftNulls = false;
  for (auto channel : node_->leftKeyChannels()) {
    if (L->childAt(channel)->mayHaveNulls()) {
      leftNulls = true;
      break;
    }
  }
  bool rightNulls = false;
  if (!leftNulls) {
    for (auto channel : node_->rightKeyChannels()) {
      if (R->childAt(channel)->mayHaveNulls()) {
        rightNulls = true;
        break;
      }
    }
  }
  if (leftNulls || rightNulls) {
    return;
  }
  const auto nl = L->size();
  const auto nr = R->size();
  if (nl == 0 || nr == 0) {
    return;
  }
  const auto total = nl * nr;
  const auto lw = node_->probe()->sources()[0]->outputType()->size();
  const auto rw = node_->probe()->sources()[1]->outputType()->size();
  auto leftIdx = allocateIndices(total, op()->pool());
  auto rightIdx = allocateIndices(total, op()->pool());
  auto* li = leftIdx->asMutable<vector_size_t>();
  auto* ri = rightIdx->asMutable<vector_size_t>();
  for (vector_size_t i = 0, k = 0; i < nl; ++i) {
    for (vector_size_t j = 0; j < nr; ++j, ++k) {
      li[k] = i;
      ri[k] = j;
    }
  }
  std::vector<VectorPtr> children(lw + rw);
  for (vector_size_t c = 0; c < lw; ++c) {
    children[c] =
        BaseVector::wrapInDictionary(nullptr, leftIdx, total, L->childAt(c));
  }
  for (vector_size_t c = 0; c < rw; ++c) {
    children[lw + c] =
        BaseVector::wrapInDictionary(nullptr, rightIdx, total, R->childAt(c));
  }
  auto out = std::make_shared<RowVector>(
      op()->pool(),
      node_->outputType(),
      BufferPtr(nullptr),
      total,
      std::move(children));
  out->updateContainsLazyNotLoaded();
  crossOutputs_.push_back(std::move(out));
  crossOutputRows_ += total;
  if (crossOutputs_.size() >= 256 || crossOutputRows_ >= 16384) {
    flushCrossOutputs();
  }
}

void WindowJoin::flushCrossOutputs() {
  for (auto& output : crossOutputs_) {
    pushOutput(
        std::make_shared<StreamRecord>(getPlanNodeId(), std::move(output)));
  }
  crossOutputs_.clear();
  crossOutputRows_ = 0;
}

void WindowJoin::finish() {
  // End of input: fire every window still pending under the last advanced
  // watermark. A bounded source can end before the watermark reaches the
  // last windows' ends; without this flush those rows would be lost.
  if (timerService_ != nullptr) {
    timerService_->advanceWatermark(INT64_MAX);
  }
  flushCrossOutputs();
  StatefulOperator::finish();
}

WindowJoin::~WindowJoin() {
  // close() is not guaranteed to run before destruction (a failed task is
  // destroyed without it), and the backend must not outlive the members
  // the state reaches into.
  close();
}

void WindowJoin::close() {
  // The timer service holds keys of the owned backend: it goes before the
  // base closes the backend. Idempotent, since close() may run twice.
  if (timerService_) {
    timerService_->close();
    timerService_.reset();
  }
  StatefulOperator::close();
  if (leftInput_) {
    leftInput_->close();
  }
  if (rightInput_) {
    rightInput_->close();
  }
}

} // namespace facebook::velox::stateful
