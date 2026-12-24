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
#include <memory>
#include <string>
#include <vector>

#include "velox/common/memory/MemoryPool.h"
#include "velox/exec/Operator.h"
#include "velox/experimental/stateful/CombinedWatermarkStatus.h"
#include "velox/experimental/stateful/NativeCallbackBridge.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/experimental/stateful/state/StateBackend.h"

namespace facebook::velox::stateful {

class JniCaller {
 public:
  virtual void call(
      const std::string& clazzName,
      const std::string& methodName,
      const std::string& arg) = 0;
};

class StatefulOperator {
 public:
  StatefulOperator(
      std::unique_ptr<exec::Operator> op,
      std::vector<std::unique_ptr<StatefulOperator>> targets)
      : operator_(std::move(op)), targets_(std::move(targets)) {
    sink_ = operator_->operatorType() == "TableWrite";
  }

  virtual ~StatefulOperator() = default;

  virtual void initialize();

  virtual bool isFinished();

  // Receives a StreamRecord and feeds record() to the underlying velox
  // operator. The base implementation drops rowKind, which is correct for
  // stateless passthrough. Operators with retract semantics (group aggregation,
  // stream join, etc.) must override this and advance() to act on rowKind.
  virtual void addInput(StreamElementPtr input);

  // Pulls the next output batch from the underlying velox operator and wraps it
  // as a StreamRecord. The base implementation assumes appendOnly output (no
  // $row_kind column), which matches stateless passthrough. Operators with
  // retract semantics must override this together with addInput() to emit
  // rowKind according to their changelog semantics.
  virtual void advance();

  void advanceWithFuture(ContinueFuture* future);

  bool sourceEmpty();

  virtual void close();

  virtual void finish();

  virtual void processWatermark(int64_t timestamp, int32_t index);

  virtual void processWatermark(int64_t timestamp);

  virtual void processWatermarkStatus(bool idle, int32_t index);

  virtual void processWatermarkStatus(bool idle);

  /// Called periodically by the driver thread (via StatefulTask::next) after
  /// each drain attempt. Operators with idle-timeout detection (e.g.
  /// WatermarkAssigner) override this to check for input idleness and emit
  /// WatermarkStatus events into the task output. The default implementation
  /// recursively forwards the call to downstream targets.
  virtual void checkWatermarkStatus(int64_t now);

  virtual void initializeState();

  /// Hands the task-level StateBackend to the operator tree. The default
  /// implementation recursively forwards the call to downstream targets;
  /// operators with keyed state override this to create their own keyed
  /// state backend through StateBackend::createKeyedStateBackend and store
  /// it in keyedBackend_.
  ///
  /// Migration checklist for an operator that owns keyed state:
  /// 1. Create the operator-owned keyed backend here, from the StateBackend
  ///    the task hands in.
  /// 2. Register every state that goes into a checkpoint here as well. The
  ///    task runs the checkpoint walk's restoreState() right after this
  ///    call and before initializeState(), and restore needs the
  ///    checkpointed states to exist: one name is one state, and a stream
  ///    carrying an unregistered state fails before any entry is written.
  ///    This is the reverse of Flink's order (restore before state creation
  ///    there) and is what lets each state handle own its table.
  /// 3. The order a keyed operator goes through is
  ///    initializeStateBackend -> beginRestore -> restoreState ->
  ///    completeRestore -> initializeState.
  /// 4. Never register a checkpointed state from initializeState() or
  ///    open(): a state first asked for there starts empty, and runtime
  ///    lazy registration is not part of the checkpoint contract.
  /// 5. The reference is KeyedSpyOperator in
  ///    StatefulOperatorCheckpointTest.cpp; StateBackendTest.
  ///    restoreRejectsUnknownState shows a stream naming an unregistered
  ///    state fail before any entry is written.
  virtual void initializeStateBackend(StateBackend* stateBackend);

  /// Enters the restoring phase on the owned keyed backend, after
  /// initializeStateBackend() and before restoreState(); the task calls it
  /// for every operator whether or not a checkpoint follows, so no backend
  /// is left unsealed. Recursive over the targets like the walk.
  virtual void beginRestore();

  /// Leaves the restoring phase once the walk restored every stream the
  /// records held; the backend is running afterwards. Recursive over the
  /// targets like the walk.
  virtual void completeRestore();

  /// The keyed state backend this operator owns, type-erased for the
  /// checkpoint walk: snapshotState collects its bytes into the task's
  /// checkpoint records and restoreState routes them back. Operators with
  /// keyed state create their backend in initializeStateBackend() and
  /// store it here. Null for operators without keyed state.
  KeyedStateBackend* ownedKeyedStateBackend() const {
    return keyedBackend_.get();
  }

  std::vector<std::string> snapshotState(int64_t checkpointId);

  void restoreState(const std::vector<std::string>& checkpointRecords);

  std::vector<std::string> notifyCheckpointComplete(int64_t checkpointId);

  void notifyCheckpointAborted(int64_t checkpointId);

  memory::MemoryPool* memoryPool() {
    return operator_->pool();
  }

  const std::string detail() const {
    std::stringstream stream;
    stream << "StatefulOperator: " << name() << "\n";
    for (size_t i = 0; i < targets_.size(); ++i) {
      stream << "\tTarget " << i << ": " << targets_[i]->detail() << "\n";
    }
    return stream.str();
  }

  virtual std::string name() const {
    return operator_->operatorType();
  }

  std::string getPlanNodeId() const {
    return operator_->planNodeId();
  }

  std::unique_ptr<exec::Operator>& op() {
    return operator_;
  }

  std::vector<std::unique_ptr<StatefulOperator>>& targets() {
    return targets_;
  }

  static std::shared_ptr<JniCaller>& jniCaller() {
    return jniCaller_;
  }

  /// Optional JNI / Java callback hook (e.g. Gluten); set from the embedding
  /// layer.
  static void setJniCaller(const std::shared_ptr<JniCaller> caller) {
    jniCaller_ = caller;
  }

 protected:
  std::shared_ptr<NativeCallbackBridge> nativeCallbackBridge() const;

  void pushOutput(StreamElementPtr output);
  void emitWatermark(int64_t timestamp);
  void emitWatermarkStatus(bool idle);
  void setSourceEmpty(bool sourceEmpty) {
    sourceEmpty_ = sourceEmpty;
  }

  virtual bool needsFinishDrain() const {
    return !isSource();
  }

  void drainForFinish();
  void finishTargets();

  virtual int numInputs() const {
    return 1;
  }

  /// The keyed state backend owned by this operator, assigned by
  /// subclasses with keyed state inside initializeStateBackend(); null for
  /// operators without keyed state. See ownedKeyedStateBackend().
  ///
  /// Destruction order: this base member dies after the subclass's own
  /// members. An operator whose state reaches into its members (aggregate
  /// functions the accumulators call, callbacks) must close the backend
  /// before its members go - close() does, and an operator's destructor
  /// must call close() too, since close() is not guaranteed to run
  /// before destruction (a failed task is destroyed without it).
  std::unique_ptr<KeyedStateBackend> keyedBackend_;

 private:
  bool isSink() {
    return sink_;
  }

  bool isSource() const {
    return !operator_->needsInput();
  }

  std::unique_ptr<exec::Operator> operator_;
  std::vector<std::unique_ptr<StatefulOperator>> targets_;
  bool sink_;
  bool sourceEmpty_ = true;
  std::unique_ptr<CombinedWatermarkStatus> combinedWatermarkStatus_;
  static std::shared_ptr<JniCaller> jniCaller_;
};

using StatefulOperatorPtr = std::unique_ptr<StatefulOperator>;

} // namespace facebook::velox::stateful
