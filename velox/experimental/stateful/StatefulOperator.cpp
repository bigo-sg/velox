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
#include "velox/experimental/stateful/StatefulOperator.h"
#include <cstdint>
#include <optional>
#include "velox/exec/TableScan.h"
#include "velox/experimental/stateful/StatefulTask.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/experimental/stateful/state/CheckpointOptions.h"
#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/KeyedStateBackend.h"
#include "velox/experimental/stateful/state/Snapshotable.h"
#include "velox/functions/flinksql/RecordClock.h"

namespace facebook::velox::stateful {

namespace {

// The checkpoint-record envelope of the stateful-operator walk: the
// walk's own magic and version, the owning operator's plan node id and the
// backend's checkpoint stream, the strings length-prefixed as
// CheckpointWriter writes them. The magic tells a record of this walk
// apart from the arbitrary strings other legs hand around (records from
// another leg are skipped, not rejected); the version is this envelope's
// own - bumped when its layout changes - and is independent of the keyed
// state stream's format version inside the payload. A record that carries
// the magic but not a supported version, or that is truncated, fails loud:
// it is ours and corrupt. No key-group range rides the envelope: the
// backend skips non-overlapping streams itself.
constexpr std::string_view kCheckpointRecordMagic = "VSKR";
constexpr uint8_t kCheckpointRecordVersion = 1;

std::string frameCheckpointRecord(
    const std::string& planNodeId,
    const std::string& payload) {
  std::string record;
  CheckpointWriter writer(record);
  writer.writeBytes(kCheckpointRecordMagic);
  writer.writeUInt8(kCheckpointRecordVersion);
  writer.writeBytes(planNodeId);
  writer.writeBytes(payload);
  return record;
}

// Returns the payload of 'record' when it carries the envelope above for
// 'planNodeId', nullopt when the record is another leg's (no magic) or
// another operator's (another id). Total for foreign records: nothing
// here throws for them. Ours from the magic on: the reader refuses a
// truncated field, and an unknown version is refused explicitly.
std::optional<std::string> checkpointRecordPayload(
    const std::string& record,
    const std::string& planNodeId) {
  // The magic is length-prefixed like every string; read it without the
  // throwing reader so a foreign record stays a skip.
  if (record.size() < sizeof(uint32_t)) {
    return std::nullopt;
  }
  const auto magicLen = littleEndianValue<uint32_t>(
      std::string_view(record.data(), sizeof(uint32_t)));
  if (magicLen != kCheckpointRecordMagic.size() ||
      record.size() < sizeof(uint32_t) + magicLen ||
      std::string_view(record.data() + sizeof(uint32_t), magicLen) !=
          kCheckpointRecordMagic) {
    return std::nullopt;
  }
  // Ours: the reader's bounds checks apply from here on.
  CheckpointReader reader(record.data(), record.size());
  reader.readBytes(); // the magic
  const auto version = reader.readUInt8();
  VELOX_CHECK_EQ(
      version,
      kCheckpointRecordVersion,
      "Checkpoint record envelope version {} is not supported by this build (expected {})",
      static_cast<int>(version),
      static_cast<int>(kCheckpointRecordVersion));
  const auto id = reader.readBytes();
  if (id != planNodeId) {
    // Another operator's record of this walk: well-formed, not ours.
    return std::nullopt;
  }
  auto payload = reader.readBytes();
  VELOX_CHECK(
      reader.atEnd(),
      "Corrupt checkpoint record: trailing bytes after the payload");
  return std::string(payload);
}

} // namespace

std::shared_ptr<JniCaller> StatefulOperator::jniCaller_;

std::shared_ptr<NativeCallbackBridge> StatefulOperator::nativeCallbackBridge()
    const {
  auto task =
      std::dynamic_pointer_cast<StatefulTask>(operator_->operatorCtx()->task());
  if (!task) {
    return nullptr;
  }
  return task->nativeCallbackBridge();
}

void StatefulOperator::initialize() {
  operator_->initialize();
  for (auto& target : targets_) {
    target->initialize();
  }
  combinedWatermarkStatus_ =
      std::make_unique<CombinedWatermarkStatus>(numInputs());
}

void StatefulOperator::initializeState() {
  for (auto& target : targets_) {
    target->initializeState();
  }
}

bool StatefulOperator::isFinished() {
  return operator_->isFinished();
}

void StatefulOperator::addInput(StreamElementPtr input) {
  auto record = std::static_pointer_cast<StreamRecord>(input);
  // Base implementation drops rowKind: it feeds only the record value to the
  // underlying velox operator, which is correct for stateless passthrough. The
  // sink path (StatefulSinkOperator) and retract-aware operators override this
  // to thread rowKind through.
  RowVectorPtr rowVector = record->record();
  operator_->traceInput(rowVector);
  operator_->addInput(rowVector);
}

bool StatefulOperator::sourceEmpty() {
  return sourceEmpty_;
}

void StatefulOperator::close() {
  // The owned backend goes first, while every member of this operator and
  // its subclass that the state reaches into is still alive; close() on
  // the backend is idempotent, so an operator that already closed it (or
  // will, from its own close) does no harm.
  if (keyedBackend_) {
    keyedBackend_->close();
  }
  for (auto& target : targets_) {
    target->close();
  }
  targets_.clear();

  if (operator_) {
    operator_->close();
    operator_.reset();
  }

  // Release state-owned references even if close failed.
  stateHandler_.reset();
  combinedWatermarkStatus_.reset();
}

void StatefulOperator::finish() {
  if (needsFinishDrain()) {
    operator_->noMoreInput();
    do {
      sourceEmpty_ = true;
      auto intermediateResult = operator_->getOutput();
      if (!intermediateResult) {
        break;
      }
      if (!isSink()) {
        sourceEmpty_ = false;
        pushOutput(std::make_shared<StreamRecord>(
            getPlanNodeId(), std::move(intermediateResult)));
      }
    } while (!operator_->isFinished());
  }
  for (auto& target : targets_) {
    target->finish();
  }
}

void StatefulOperator::advanceWithFuture(ContinueFuture* future) {
  if (numInputs() > 1) {
    advance();
    return;
  }

  ContinueFuture localFuture = ContinueFuture::makeEmpty();
  auto* blockingFuture = future == nullptr ? &localFuture : future;
  const auto blockingReason = operator_->isBlocked(blockingFuture);
  if (blockingReason != exec::BlockingReason::kNotBlocked) {
    sourceEmpty_ = true;
    return;
  }
  advance();
}

void StatefulOperator::advance() {
  sourceEmpty_ = true;
  auto intermediateResult = operator_->getOutput();
  if (!intermediateResult) {
    return;
  }
  sourceEmpty_ = false;
  pushOutput(std::make_shared<StreamRecord>(
      getPlanNodeId(), std::move(intermediateResult)));
}

void StatefulOperator::pushOutput(StreamElementPtr output) {
  // Record-emission boundary and the single funnel for it: every record
  // leaving an operator (source, window, timer and finish drains alike)
  // passes here before the downstream evaluation is driven synchronously on
  // the emitting thread. Flink evaluates the temporal functions
  // (CURRENT_TIMESTAMP et al.) once per record as it reaches the operator;
  // refreshing the per-thread record clock here makes every temporal
  // occurrence evaluated for this record observe the same instant.
  functions::flinksql::RecordClock::refresh();
  if (targets_.empty()) {
    auto task = std::static_pointer_cast<StatefulTask>(
        operator_->operatorCtx()->driverCtx()->task);
    task->addOutput(std::move(output));
    return;
  }

  for (size_t i = 0; i < targets_.size() - 1; i++) {
    targets_[i]->addInput(output);
    targets_[i]->advance();
  }
  targets_[targets_.size() - 1]->addInput(output);
  targets_[targets_.size() - 1]->advance();
}

void StatefulOperator::emitWatermark(int64_t timestamp) {
  // If the current task has only one operator, forward the watermark directly
  // to Flink. Otherwise, forward the watermark to downstream operators.
  if (isSink()) {
    return;
  }

  if (targets_.empty()) {
    auto task = std::static_pointer_cast<StatefulTask>(
        operator_->operatorCtx()->driverCtx()->task);
    task->addOutput(std::make_shared<Watermark>(getPlanNodeId(), timestamp));
    return;
  }
  for (auto& target : targets_) {
    target->processWatermark(timestamp);
  }
}

void StatefulOperator::emitWatermarkStatus(bool idle) {
  if (isSink()) {
    return;
  }

  if (targets_.empty()) {
    auto task = std::static_pointer_cast<StatefulTask>(
        operator_->operatorCtx()->driverCtx()->task);
    task->addOutput(std::make_shared<WatermarkStatus>(getPlanNodeId(), idle));
    return;
  }
  for (auto& target : targets_) {
    target->processWatermarkStatus(idle);
  }
}

void StatefulOperator::processWatermark(int64_t timestamp, int32_t index) {
  const bool wasIdle = combinedWatermarkStatus_->isIdle();
  const bool watermarkUpdated =
      combinedWatermarkStatus_->updateWatermark(index, timestamp);
  const bool isIdle = combinedWatermarkStatus_->isIdle();
  if (wasIdle != isIdle) {
    emitWatermarkStatus(isIdle);
  }
  if (watermarkUpdated) {
    // If the watermark is updated, we need to advance the timer service.
    int64_t combinedWatermark =
        combinedWatermarkStatus_->getCombinedWatermark();
    emitWatermark(combinedWatermark);
  }
}

void StatefulOperator::processWatermark(int64_t timestamp) {
  operator_->setWatermark(timestamp);
  emitWatermark(timestamp);
}

void StatefulOperator::processWatermarkStatus(bool idle, int32_t index) {
  const bool wasIdle = combinedWatermarkStatus_->isIdle();
  if (combinedWatermarkStatus_->updateStatus(index, idle)) {
    emitWatermark(combinedWatermarkStatus_->getCombinedWatermark());
  }
  const bool isIdle = combinedWatermarkStatus_->isIdle();
  if (wasIdle != isIdle) {
    emitWatermarkStatus(isIdle);
  }
}

void StatefulOperator::processWatermarkStatus(bool idle) {
  processWatermarkStatus(idle, 0);
}

void StatefulOperator::checkWatermarkStatus(int64_t now) {
  for (auto& target : targets_) {
    target->checkWatermarkStatus(now);
  }
}

void StatefulOperator::beginRestore() {
  if (auto* keyedBackend = ownedKeyedStateBackend()) {
    keyedBackend->beginRestore();
  }
  for (auto& target : targets_) {
    target->beginRestore();
  }
}

void StatefulOperator::completeRestore() {
  if (auto* keyedBackend = ownedKeyedStateBackend()) {
    keyedBackend->completeRestore();
  }
  for (auto& target : targets_) {
    target->completeRestore();
  }
}

void StatefulOperator::initializeStateBackend(StateBackend* stateBackend) {
  auto snapshotable = dynamic_cast<Snapshotable*>(op().get());
  if (snapshotable) {
    // TODO: Flink restore is a separated logic.
    // snapshotable->initializeState();
  }
  // TODO: Flink restore is a separated logic.
  // stateHandler_->initializeState();
  for (auto& target : targets_) {
    target->initializeStateBackend(stateBackend);
  }
}

std::vector<std::string> StatefulOperator::snapshotState(int64_t checkpointId) {
  std::vector<std::string> snapshots = operator_->snapshotState(checkpointId);
  // The legacy handler's leg runs only when the handler exists (it is not
  // constructed since the operators own their typed backends); the walk
  // itself - the wrapped operator's records above, the owned backend's
  // below, the targets' - must not depend on it.
  if (stateHandler_) {
    stateHandler_->snapshotState(checkpointId);
    auto snapshotable = dynamic_cast<Snapshotable*>(op().get());
    if (snapshotable) {
      // If the operator is checkpointable, we need to snapshot it.
      snapshotable->snapshot(
          checkpointId, 0, CheckpointOptions::defaultOptions());
    }
  }
  if (auto* keyedBackend = ownedKeyedStateBackend()) {
    // The operator-owned keyed backend contributes its checkpoint bytes,
    // framed with this node's id so the restore walk can route the record
    // back to its owner (a scale-down restore feeds one covering stream
    // per backend, in sequence).
    snapshots.push_back(
        frameCheckpointRecord(getPlanNodeId(), keyedBackend->snapshotBytes()));
  }
  for (auto& target : targets_) {
    auto targetSnapshots = target->snapshotState(checkpointId);
    snapshots.insert(
        snapshots.end(), targetSnapshots.begin(), targetSnapshots.end());
  }
  return snapshots;
}

void StatefulOperator::restoreState(
    const std::vector<std::string>& checkpointRecords) {
  operator_->restoreState(checkpointRecords);
  if (auto* keyedBackend = ownedKeyedStateBackend()) {
    // Route this operator's framed backend record(s) out of the broadcast:
    // foreign records (other operators', other legs') carry other ids and
    // are skipped; matching records restore in order, one covering stream
    // per record, directly through restore(CheckpointSource&) - the walk
    // pairs the whole set with beginRestore() / completeRestore(), so the
    // per-stream convenience (restoreBytes, which pairs itself) must not
    // be used here. The records are opaque to the embedding layer, so on
    // rescale this operator may receive records covering none of its key
    // groups; the backend skips those itself.
    for (const auto& record : checkpointRecords) {
      if (auto payload = checkpointRecordPayload(record, getPlanNodeId())) {
        BufferCheckpointSource source(*payload);
        keyedBackend->restore(source);
      }
    }
  }
  for (auto& target : targets_) {
    target->restoreState(checkpointRecords);
  }
}

std::vector<std::string> StatefulOperator::notifyCheckpointComplete(
    int64_t checkpointId) {
  std::vector<std::string> committed;
  // Same narrowing as snapshotState: the handler's leg is conditional,
  // the commit and the targets' notifications below are not.
  if (stateHandler_) {
    stateHandler_->notifyCheckpointComplete(checkpointId);
    auto checkpointListener = dynamic_cast<CheckpointListener*>(op().get());
    if (checkpointListener) {
      // If the operator is checkpointable, we need to snapshot it.
      checkpointListener->notifyCheckpointComplete(checkpointId);
    }
  }
  committed = operator_->commit(checkpointId);
  for (auto& target : targets_) {
    std::vector<std::string> otherCommitted =
        target->notifyCheckpointComplete(checkpointId);
    committed.insert(
        committed.end(), otherCommitted.begin(), otherCommitted.end());
  }
  return committed;
}

void StatefulOperator::notifyCheckpointAborted(int64_t checkpointId) {
  // Same narrowing as snapshotState: the handler's leg is conditional,
  // the wrapped operator's abort and the targets' below are not.
  if (stateHandler_) {
    stateHandler_->notifyCheckpointAborted(checkpointId);
    auto checkpointListener = dynamic_cast<CheckpointListener*>(op().get());
    if (checkpointListener) {
      // If the operator is checkpointable, we need to snapshot it.
      checkpointListener->notifyCheckpointAborted(checkpointId);
    }
  }
  operator_->abortCheckpoint(checkpointId);
  for (auto& target : targets_) {
    target->notifyCheckpointAborted(checkpointId);
  }
}

} // namespace facebook::velox::stateful
