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
#include <list>
#include <numeric>
#include <optional>
#include <string_view>

#include "velox/experimental/stateful/WindowJoin.h"

#include "velox/common/base/BitUtil.h"
#include "velox/experimental/stateful/RowKind.h"
#include "velox/experimental/stateful/StateKeySpec.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/StateKeyHandle.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::stateful {

namespace {

// The operator WindowJoin wraps. The join evaluates nothing through a velox
// operator (the cross product emits directly), but the checkpoint walk
// collects the wrapped operator's records and hands every record back to
// its restoreState: the pending timers travel there, through the callbacks
// the join installs.
class WindowJoinCheckpoint : public exec::Operator {
 public:
  WindowJoinCheckpoint(
      exec::DriverCtx* driverCtx,
      std::string planNodeId,
      const RowTypePtr& outputType)
      : Operator(driverCtx, outputType, 0, std::move(planNodeId), "Window") {}

  bool needsInput() const override {
    return true;
  }

  void addInput(RowVectorPtr) override {}

  RowVectorPtr getOutput() override {
    return nullptr;
  }

  exec::BlockingReason isBlocked(ContinueFuture*) override {
    return exec::BlockingReason::kNotBlocked;
  }

  bool isFinished() override {
    return false;
  }

  std::vector<std::string> snapshotState(int64_t checkpointId) override {
    return snapshot_(checkpointId);
  }

  void restoreState(
      const std::vector<std::string>& checkpointRecords) override {
    restore_(checkpointRecords);
  }

  void setCallbacks(
      std::function<std::vector<std::string>(int64_t)> snapshot,
      std::function<void(const std::vector<std::string>&)> restore) {
    snapshot_ = std::move(snapshot);
    restore_ = std::move(restore);
  }

 private:
  std::function<std::vector<std::string>(int64_t)> snapshot_ = [](int64_t) {
    return std::vector<std::string>{};
  };
  std::function<void(const std::vector<std::string>&)> restore_ =
      [](const std::vector<std::string>&) {};
};

// The operator WindowJoin wraps, under the plan node id of the operator the
// plan carries: the id the walk frames the backend's record by.
std::unique_ptr<exec::Operator> wrapJoin(
    const exec::Operator& probe,
    const RowTypePtr& outputType) {
  return std::make_unique<WindowJoinCheckpoint>(
      probe.operatorCtx()->driverCtx(), probe.planNodeId(), outputType);
}

// The checkpoint-record envelope of the operator walk, laid out the way
// StatefulOperator frames a keyed backend's stream with (the layout is
// pinned by StatefulOperatorCheckpointTest): the length-prefixed magic, the
// one-byte version, the length-prefixed record id and the length-prefixed
// payload. The timer record is framed the same way, under the timer id.
constexpr std::string_view kRecordMagic = "VSKR";
constexpr uint8_t kRecordVersion = 1;

std::string frameTimerRecord(const std::string& id, std::string_view payload) {
  std::string record;
  CheckpointWriter writer(record);
  writer.writeBytes(kRecordMagic);
  writer.writeUInt8(kRecordVersion);
  writer.writeBytes(id);
  writer.writeBytes(payload);
  return record;
}

// The payload of 'record' when it is this operator's timer record, nullopt
// for every other record of the walk: another leg's (no magic) or another
// record of this operator (another id, the backend's stream). A record that
// carries the magic is this walk's from there on: an unsupported version or
// a truncated record is corrupt, not foreign.
std::optional<std::string> timerRecordPayload(
    const std::string& record,
    const std::string& id) {
  // The magic is length-prefixed like every string: read it without the
  // throwing reader, so a foreign record stays a skip.
  if (record.size() < sizeof(uint32_t)) {
    return std::nullopt;
  }
  const auto magicLen = littleEndianValue<uint32_t>(
      std::string_view(record.data(), sizeof(uint32_t)));
  if (magicLen != kRecordMagic.size() ||
      record.size() < sizeof(uint32_t) + magicLen ||
      std::string_view(record.data() + sizeof(uint32_t), magicLen) !=
          kRecordMagic) {
    return std::nullopt;
  }
  CheckpointReader reader(record.data(), record.size());
  reader.readBytes(); // the magic
  const auto version = reader.readUInt8();
  VELOX_CHECK_EQ(
      version,
      kRecordVersion,
      "Checkpoint record envelope version {} is not supported by this build (expected {})",
      static_cast<int>(version),
      static_cast<int>(kRecordVersion));
  const auto recordId = reader.readBytes();
  if (recordId != id) {
    return std::nullopt;
  }
  auto payload = reader.readBytes();
  VELOX_CHECK(
      reader.atEnd(),
      "Corrupt checkpoint record: trailing bytes after the payload");
  return std::string(payload);
}

// One dictionary-wrapped view of the rows at 'rows' over 'input'.
RowVectorPtr dictionaryView(
    const RowVectorPtr& input,
    folly::Range<const vector_size_t*> rows,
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

std::string joinChannels(const std::vector<column_index_t>& channels) {
  std::string out;
  for (auto channel : channels) {
    if (!out.empty()) {
      out += ',';
    }
    out += std::to_string(channel);
  }
  return out;
}

// The rows of 'side' whose key columns are all non-NULL, in row order: an
// INNER equality on a NULL key is unsatisfiable. mayHaveNulls() on a
// dictionary view reflects the whole base vector, so the check is per row.
void selectNonNullKeyRows(
    const RowVectorPtr& side,
    const std::vector<column_index_t>& keyChannels,
    std::vector<vector_size_t>& selected) {
  const auto numRows = side->size();
  selected.clear();
  bool mayHaveNulls = false;
  for (auto channel : keyChannels) {
    if (side->childAt(channel)->mayHaveNulls()) {
      mayHaveNulls = true;
      break;
    }
  }
  if (!mayHaveNulls) {
    selected.resize(numRows);
    std::iota(selected.begin(), selected.end(), 0);
    return;
  }
  // The key columns are dictionary views: decode them to see each selected
  // row's own nullness, not the base vector's.
  std::vector<DecodedVector> decoded(keyChannels.size());
  for (size_t c = 0; c < keyChannels.size(); ++c) {
    decoded[c].decode(*side->childAt(keyChannels[c]));
  }
  selected.reserve(numRows);
  for (vector_size_t i = 0; i < numRows; ++i) {
    bool nullKey = false;
    for (const auto& column : decoded) {
      if (column.isNullAt(i)) {
        nullKey = true;
        break;
      }
    }
    if (!nullKey) {
      selected.push_back(i);
    }
  }
}

// One side of a window as one vector: a single stored batch as it is,
// several merged. The merge is linear in the window's own rows, and it is
// what lets the product go out in full batches: an output batch is one
// dictionary view over one vector of each side, so without the merge a
// window that arrived in many small batches would go out as one tiny
// record per pair of stored batches.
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

// The product of a window goes out in batches of at most this many rows,
// the size of a velox output batch.
constexpr vector_size_t kMaxCrossRows = 2048;

} // namespace

WindowJoin::WindowJoin(
    std::unique_ptr<exec::Operator> leftInput,
    std::unique_ptr<exec::Operator> rightInput,
    std::unique_ptr<exec::Operator> probe,
    std::vector<std::unique_ptr<StatefulOperator>> targets,
    std::shared_ptr<const StreamWindowJoinNode> node)
    : StatefulOperator(
          wrapJoin(*probe, node->outputType()),
          std::move(targets)),
      leftInput_(std::move(leftInput)),
      rightInput_(std::move(rightInput)),
      node_(std::move(node)) {
  static_cast<WindowJoinCheckpoint*>(op().get())
      ->setCallbacks(
          [this](int64_t checkpointId) { return snapshotTimers(checkpointId); },
          [this](const std::vector<std::string>& checkpointRecords) {
            stashTimerRecords(checkpointRecords);
          });
}

void WindowJoin::initialize() {
  StatefulOperator::initialize();
  leftInput_->initialize();
  rightInput_->initialize();
}

bool WindowJoin::isFinished() {
  return leftInput_->isFinished() && rightInput_->isFinished();
}

void WindowJoin::initializeStateBackend(StateBackend* stateBackend) {
  // The planner only offloads TUMBLE window joins of this shape; enforce it
  // here rather than trusting the plan: the emit path is the window's cross
  // product, so another join type or a residual condition would otherwise
  // run as an unconditional INNER join, and the key has to name the window
  // for the state to hold one window per entry.
  if (node_->joinType() != core::JoinType::kInner) {
    VELOX_UNSUPPORTED(
        "WindowJoin supports INNER window joins only, got join type {}",
        static_cast<int>(node_->joinType()));
  }
  if (node_->probe()->joinCondition() != nullptr) {
    VELOX_UNSUPPORTED("WindowJoin does not support a residual join condition");
  }

  const auto& leftChannels = node_->leftKeyChannels();
  const auto& rightChannels = node_->rightKeyChannels();
  const auto leftInputType = node_->sources()[0]->outputType();
  const auto rightInputType = node_->sources()[1]->outputType();
  // Both state lists are looked up by the composite key alone, and a timer
  // carries its window end only as the namespace: the key itself has to
  // name the window the same way on both sides, or rows of different
  // windows that share a business key land in one entry and pair. So the
  // window-end column of each side is one of that side's key channels, at
  // the same position, and the key columns pair up in type. A join keyed
  // by the window end alone is such a pair too.
  const auto leftEnd = std::find(
      leftChannels.begin(),
      leftChannels.end(),
      static_cast<column_index_t>(node_->leftWindowEndIndex()));
  const auto rightEnd = std::find(
      rightChannels.begin(),
      rightChannels.end(),
      static_cast<column_index_t>(node_->rightWindowEndIndex()));
  const bool paired = leftChannels.size() == rightChannels.size() &&
      leftEnd != leftChannels.end() && rightEnd != rightChannels.end() &&
      leftEnd - leftChannels.begin() == rightEnd - rightChannels.begin() &&
      leftInputType->childAt(node_->leftWindowEndIndex())
          ->equivalent(*rightInputType->childAt(node_->rightWindowEndIndex()));
  if (!paired) {
    VELOX_UNSUPPORTED(
        "WindowJoin needs the window-end column of each side among that side's key channels, at the same position and of the same type: left key channels {} with the window end at column {}, right key channels {} with the window end at column {}",
        joinChannels(leftChannels),
        node_->leftWindowEndIndex(),
        joinChannels(rightChannels),
        node_->rightWindowEndIndex());
  }
  for (size_t c = 0; c < leftChannels.size(); ++c) {
    if (!leftInputType->childAt(leftChannels[c])
             ->equivalent(*rightInputType->childAt(rightChannels[c]))) {
      VELOX_UNSUPPORTED(
          "WindowJoin key column {} is {} on the left and {} on the right",
          c,
          leftInputType->childAt(leftChannels[c])->toString(),
          rightInputType->childAt(rightChannels[c])->toString());
    }
  }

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
  StatefulOperator::initializeStateBackend(stateBackend);
}

void WindowJoin::fillWindowEnds(const RowVectorPtr& rows, int windowEndIndex) {
  const auto* child = rows->childAt(windowEndIndex).get();
  const auto numRows = rows->size();
  windowEnds_.resize(numRows);
  // The column arrives in whatever encoding the upstream chose (flat,
  // constant, dictionary): decode it and read the values row by row.
  DecodedVector decoded;
  decoded.decode(*child);
  if (child->typeKind() == TypeKind::BIGINT) {
    for (vector_size_t i = 0; i < numRows; ++i) {
      windowEnds_[i] = decoded.valueAt<int64_t>(i);
    }
  } else if (child->typeKind() == TypeKind::TIMESTAMP) {
    for (vector_size_t i = 0; i < numRows; ++i) {
      windowEnds_[i] = decoded.valueAt<Timestamp>(i).toMillis();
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
  const auto distinctOf = keySelector->distinctOf();
  const auto repRows = keySelector->repRow();
  fillWindowEnds(rows, windowEndIndex);

  // The composite key (join key..., window end) already carries the
  // window, so the rows of one distinct key form one state entry.
  // gatherGroups() lists those rows in input order; repRows[d] is one of
  // them, and its window end is the group's.
  gatherGroups(rows->size(), distinctKeys.size(), distinctOf);
  for (size_t d = 0; d < distinctKeys.size(); ++d) {
    const int64_t we = windowEnds_[repRows[d]];
    const auto* group = groupRows_.data() + groupOffsets_[d];
    const auto size = groupOffsets_[d + 1] - groupOffsets_[d];
    // The timer service's currentWatermark() is the earliest pending timer,
    // not the progressed watermark; the lateness criterion follows the
    // operator's combined watermark.
    // Lateness comes first, as in Flink's WindowJoinOperator: a row of an
    // already-fired window is dropped and counted whatever its row kind.
    if (TimeWindowUtil::isWindowFired(
            we, combinedWatermark_, node_->shiftTimeZone())) {
      *lateRecordsDropped += size;
      continue;
    }
    // The window join is append-only, as Flink's WindowJoinOperator: a
    // retract row (UPDATE_BEFORE, DELETE) is refused before any state
    // write; an UPDATE_AFTER counts as an insert.
    if (const auto& rowKind = record.rowKind()) {
      for (vector_size_t g = 0; g < size; ++g) {
        const auto i = group[g];
        const auto kind = static_cast<RowKind>(rowKind->valueAt(i));
        if (kind != RowKind::INSERT && kind != RowKind::UPDATE_AFTER) {
          VELOX_UNSUPPORTED(
              "WindowJoin requires append-only input, got retract row kind {} at row {}",
              static_cast<int>(kind),
              i);
        }
      }
    }
    state->add(
        distinctKeys[d],
        VoidNamespace{},
        dictionaryView(
            rows,
            folly::Range<const vector_size_t*>(group, size),
            op()->pool()));
    const JoinTimer timer(
        TimeWindowUtil::toEpochMillsForTimer(we - 1, node_->shiftTimeZone()),
        distinctKeys[d],
        we);
    timerService_->registerEventTimeTimer(
        timer.key(), timer.ns(), timer.timestamp());
    pendingTimers_.insert(timer);
  }
}

void WindowJoin::advanceCombinedWatermark() {
  // The combined watermark is the smallest one over the active inputs, as
  // in Flink's CombinedWatermarkStatus: an idle input stops holding it
  // back. With no active input nothing can advance.
  int64_t combined;
  if (leftIdle_ && rightIdle_) {
    return;
  } else if (leftIdle_) {
    combined = rightMinWatermark_;
  } else if (rightIdle_) {
    combined = leftMinWatermark_;
  } else {
    combined = std::min(leftMinWatermark_, rightMinWatermark_);
  }
  if (combined > combinedWatermark_) {
    combinedWatermark_ = combined;
    // Fires onEventTime synchronously: fired records are pushed before the
    // base propagates the watermark.
    timerService_->advanceWatermark(combined);
    flushCrossOutputs();
  }
}

void WindowJoin::processWatermark(int64_t timestamp, int32_t index) {
  auto& side = index == 0 ? leftMinWatermark_ : rightMinWatermark_;
  side = std::max(side, timestamp);
  // A watermark marks its input active again, as the base's status does.
  (index == 0 ? leftIdle_ : rightIdle_) = false;
  advanceCombinedWatermark();
  StatefulOperator::processWatermark(timestamp, index);
}

void WindowJoin::processWatermarkStatus(bool idle, int32_t index) {
  (index == 0 ? leftIdle_ : rightIdle_) = idle;
  advanceCombinedWatermark();
  StatefulOperator::processWatermarkStatus(idle, index);
}

void WindowJoin::onEventTime(
    std::shared_ptr<TimerHeapInternalTimer<StateKeyHandle, int64_t>> timer) {
  // The timer service dedupes (key, ns, timestamp) triples, so the first
  // fire removes the state; a duplicate timer finds empty state and is a
  // no-op (join checks emptiness).
  pendingTimers_.erase(*timer);
  join(timer->key(), timer->ns());
}

void WindowJoin::join(const StateKeyHandle& key, int64_t window) {
  auto leftRows = leftState_->get(key, VoidNamespace{});
  auto rightRows = rightState_->get(key, VoidNamespace{});
  if (!leftRows.empty() && !rightRows.empty()) {
    // The (key..., window end) buckets already enforce every key-equality
    // conjunct, and the operator is INNER without a residual condition:
    // the window's output is its cross product.
    emitCrossProduct(leftRows, rightRows);
  }
  // The window fired: its state goes on both sides, paired or not, as
  // Flink's WindowJoinOperator does.
  leftState_->remove(key, VoidNamespace{});
  rightState_->remove(key, VoidNamespace{});
}

void WindowJoin::gatherGroups(
    vector_size_t numRows,
    size_t numGroups,
    folly::Range<const vector_size_t*> distinctOf) {
  groupOffsets_.resize(numGroups + 1);
  if (numGroups == 1) {
    // One key: the batch is the group, in input order already.
    groupRows_.resize(numRows);
    std::iota(groupRows_.begin(), groupRows_.end(), 0);
    groupOffsets_[0] = 0;
    groupOffsets_[1] = numRows;
    return;
  }
  // One pass to count the rows of each group, then one to place them.
  groupSizes_.assign(numGroups, 0);
  for (vector_size_t i = 0; i < numRows; ++i) {
    ++groupSizes_[distinctOf[i]];
  }
  groupOffsets_[0] = 0;
  for (size_t d = 0; d < numGroups; ++d) {
    groupOffsets_[d + 1] = groupOffsets_[d] + groupSizes_[d];
  }
  for (size_t d = 0; d < numGroups; ++d) {
    groupSizes_[d] = groupOffsets_[d];
  }
  groupRows_.resize(numRows);
  for (vector_size_t i = 0; i < numRows; ++i) {
    groupRows_[groupSizes_[distinctOf[i]]++] = i;
  }
}

void WindowJoin::emitCrossProduct(
    const std::vector<RowVectorPtr>& leftRows,
    const std::vector<RowVectorPtr>& rightRows) {
  const auto left = mergeSide(leftRows, op()->pool());
  const auto right = mergeSide(rightRows, op()->pool());
  // INNER equality: a NULL in any key column makes the comparison
  // unsatisfiable, so the NULL-key rows of either side stay out.
  selectNonNullKeyRows(left, node_->leftKeyChannels(), leftSel_);
  selectNonNullKeyRows(right, node_->rightKeyChannels(), rightSel_);
  const auto nl = leftSel_.size();
  const auto nr = rightSel_.size();
  if (nl == 0 || nr == 0) {
    return;
  }
  // The product goes out in row-major order, the left row changing slowest,
  // in batches of at most kMaxCrossRows rows, each a dictionary view over
  // the two sides: the index buffers stay small whatever the window holds,
  // and the size of the product is never taken as a 32-bit count.
  BufferPtr leftIdx, rightIdx;
  vector_size_t n = 0;
  for (size_t i = 0; i < nl; ++i) {
    for (size_t j = 0; j < nr; ++j) {
      if (n == 0) {
        leftIdx = allocateIndices(kMaxCrossRows, op()->pool());
        rightIdx = allocateIndices(kMaxCrossRows, op()->pool());
      }
      leftIdx->asMutable<vector_size_t>()[n] = leftSel_[i];
      rightIdx->asMutable<vector_size_t>()[n] = rightSel_[j];
      ++n;
      if (n == kMaxCrossRows) {
        emitCrossBatch(left, right, leftIdx, rightIdx, n);
        n = 0;
      }
    }
  }
  if (n > 0) {
    emitCrossBatch(left, right, leftIdx, rightIdx, n);
  }
}

void WindowJoin::emitCrossBatch(
    const RowVectorPtr& left,
    const RowVectorPtr& right,
    const BufferPtr& leftIdx,
    const BufferPtr& rightIdx,
    vector_size_t numRows) {
  const auto lw = left->childrenSize();
  const auto rw = right->childrenSize();
  std::vector<VectorPtr> children(lw + rw);
  for (vector_size_t c = 0; c < lw; ++c) {
    children[c] = BaseVector::wrapInDictionary(
        nullptr, leftIdx, numRows, left->childAt(c));
  }
  for (vector_size_t c = 0; c < rw; ++c) {
    children[lw + c] = BaseVector::wrapInDictionary(
        nullptr, rightIdx, numRows, right->childAt(c));
  }
  auto out = std::make_shared<RowVector>(
      op()->pool(),
      node_->outputType(),
      BufferPtr(nullptr),
      numRows,
      std::move(children));
  out->updateContainsLazyNotLoaded();
  crossOutputs_.push_back(std::move(out));
  crossOutputRows_ += numRows;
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

std::string WindowJoin::timerRecordId() const {
  return getPlanNodeId() + "#timers";
}

std::vector<std::string> WindowJoin::snapshotTimers(int64_t /*checkpointId*/) {
  // The timer heap is in-memory only: its pending timers ride the walk as
  // the wrapped operator's record, framed under the timer id so the walk
  // keeps routing the backend's record by the node id.
  return {frameTimerRecord(timerRecordId(), serializeTimers())};
}

void WindowJoin::stashTimerRecords(
    const std::vector<std::string>& checkpointRecords) {
  // The walk hands every record of the task to the wrapped operator, this
  // one's timer record and the backend's among them. The backend restores
  // after this call; the timers wait for it in completeRestore().
  for (const auto& record : checkpointRecords) {
    if (auto payload = timerRecordPayload(record, timerRecordId())) {
      stashedTimerPayloads_.push_back(std::move(*payload));
    }
  }
}

std::string WindowJoin::serializeTimers() const {
  std::string payload;
  CheckpointWriter writer(payload);
  // Each timer is its key's serialized bytes and its window end, the latter
  // as two 32-bit halves: the envelope carries 32-bit fields only.
  for (const auto& timer : pendingTimers_) {
    const StateKeyHandle& key = timer.key();
    writer.writeBytes(key.ops()->serialize(key.handle()));
    const auto windowEnd = static_cast<uint64_t>(timer.ns());
    writer.writeUInt32(static_cast<uint32_t>(windowEnd & 0xffffffffU));
    writer.writeUInt32(static_cast<uint32_t>(windowEnd >> 32));
  }
  return payload;
}

void WindowJoin::restoreTimers(std::string_view payload) {
  CheckpointReader reader(payload.data(), payload.size());
  const auto keySerializer = keyedBackend_->keySpace().keySerializer();
  const auto startKeyGroup = keyedBackend_->startKeyGroup();
  const auto numKeyGroups = keyedBackend_->numKeyGroups();
  while (!reader.atEnd()) {
    const auto keyBytes = reader.readBytes();
    const auto lo = reader.readUInt32();
    const auto hi = reader.readUInt32();
    const auto windowEnd =
        static_cast<int64_t>((static_cast<uint64_t>(hi) << 32) | lo);
    const auto key = keySerializer->deserialize(keyBytes);
    // A rescale hands this operator its predecessor's timers; keep those of
    // this operator's key groups, as the backend keeps their state.
    const auto keyGroup = key.keyGroup();
    if (keyGroup < startKeyGroup || keyGroup >= startKeyGroup + numKeyGroups) {
      continue;
    }
    // The restored state is the record of what is open: a timer without
    // rows has nothing to fire, and its key row is not pinned.
    if (leftState_->get(key, VoidNamespace{}).empty() &&
        rightState_->get(key, VoidNamespace{}).empty()) {
      continue;
    }
    const JoinTimer timer(
        TimeWindowUtil::toEpochMillsForTimer(
            windowEnd - 1, node_->shiftTimeZone()),
        key,
        windowEnd);
    timerService_->registerEventTimeTimer(
        timer.key(), timer.ns(), timer.timestamp());
    pendingTimers_.insert(timer);
  }
}

void WindowJoin::completeRestore() {
  StatefulOperator::completeRestore();
  // The backend restored every stream and runs again: its entries pin
  // their keys, so a timer lands on the key row its state lives under.
  for (const auto& payload : stashedTimerPayloads_) {
    restoreTimers(payload);
  }
  stashedTimerPayloads_.clear();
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
  // The pending index holds the same keys.
  pendingTimers_.clear();
  stashedTimerPayloads_.clear();
  StatefulOperator::close();
  if (leftInput_) {
    leftInput_->close();
  }
  if (rightInput_) {
    rightInput_->close();
  }
}

} // namespace facebook::velox::stateful
