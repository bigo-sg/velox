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
#include "velox/experimental/stateful/StatefulTask.h"
#include <experimental/stateful/state/StateBackend.h>
#include <glog/logging.h>
#include <cstdint>
#include "velox/exec/OperatorStats.h"
#include "velox/exec/OperatorUtils.h"
#include "velox/experimental/stateful/StatefulPlanner.h"
#include "velox/experimental/stateful/state/heap/HashMapStateBackend.h"
#include "velox/experimental/stateful/state/rocksdb/RocksDBStateBackend.h"
#include "velox/experimental/stateful/window/TimeWindowUtil.h"

namespace facebook::velox::stateful {

// static
std::shared_ptr<StatefulTask> StatefulTask::create(
    const std::string& taskId,
    core::PlanFragment planFragment,
    std::shared_ptr<core::QueryCtx> queryCtx) {
  VELOX_CHECK_NOT_NULL(planFragment.planNode);
  auto task = std::shared_ptr<StatefulTask>(
      new StatefulTask(taskId, std::move(planFragment), std::move(queryCtx)));
  task->initTaskPool();
  task->addToTaskList();
  return task;
}

StatefulTask::StatefulTask(
    const std::string& taskId,
    core::PlanFragment planFragment,
    std::shared_ptr<core::QueryCtx> queryCtx)
    : exec::Task(
          taskId,
          std::move(planFragment),
          0,
          std::move(queryCtx),
          exec::Task::ExecutionMode::kSerial,
          nullptr,
          0,
          nullptr),
      yieldAfterSourceBatch_(this->queryCtx()->queryConfig().get<bool>(
          kYieldAfterSourceBatch,
          false)),
      retainAfterEndOfInput_(this->queryCtx()->queryConfig().get<bool>(
          kRetainAfterEndOfInput,
          false)) {}

StatefulTask::~StatefulTask() {
  // Release any remaining operator chain while the keyed backend and driver
  // are still alive. A successfully closed chain is already reset.
  try {
    if (operatorChain_) {
      operatorChain_->close();
    }
  } catch (const std::exception& e) {
    LOG(ERROR) << "Error while closing the operator chain in ~StatefulTask: "
               << e.what();
  } catch (...) {
    LOG(ERROR)
        << "Unknown error while closing the operator chain in ~StatefulTask";
  }
}

void StatefulTask::init() {
  initOperators();
  operatorChain_->initialize();
}

void StatefulTask::initStateBackend(
    const std::shared_ptr<const KeyedStateBackendParameters> parameters) {
  if (parameters && parameters->getBackendType() == StateBackendType::ROCKSDB) {
    const std::shared_ptr<const RocksDBKeyedStateBackendParameters>
        rocksdbStateParameters =
            std::dynamic_pointer_cast<const RocksDBKeyedStateBackendParameters>(
                parameters);
    statebackend_ =
        std::make_unique<RocksDBStateBackend>(rocksdbStateParameters);
  } else {
    if (!parameters) {
      statebackend_ = std::make_unique<HashMapStateBackend>(
          std::make_shared<const KeyedStateBackendParameters>(
              StateBackendType::HEAP,
              operatorChain_->op()->operatorCtx()->driverCtx()->task->taskId(),
              std::to_string(operatorChain_->op()->operatorId())));
    } else {
      statebackend_ = std::make_unique<HashMapStateBackend>(parameters);
    }
  }
  operatorChain_->initializeStateBackend(statebackend_.get());
}

void StatefulTask::initOperators() {
  auto self = shared_from_this();
  // Create the operators.
  VELOX_CHECK_NULL(operatorChain_);
  auto driverCtx = std::make_unique<exec::DriverCtx>(self, 0, 0, -1, 0);
  driver = exec::Driver::testingCreate(std::move(driverCtx));
  operatorChain_ = std::move(StatefulPlanner::plan(
      planFragment(), driver->driverCtx(), statebackend_.get()));
}

void statefulTaskStatus(
    exec::TaskStats& taskStats,
    const std::unique_ptr<StatefulOperator>& statefulOp) {
  auto statsCopy = statefulOp->op()->stats(false);
  exec::aggregateOperatorRuntimeStats(statsCopy.runtimeStats);
  exec::PipelineStats pipelineStats(false, false);
  pipelineStats.operatorStats.emplace_back(statsCopy);
  taskStats.pipelineStats.emplace_back(pipelineStats);
  std::vector<std::unique_ptr<StatefulOperator>>& targets =
      statefulOp->targets();
  for (const auto& target : targets) {
    statefulTaskStatus(taskStats, target);
  }
}

exec::TaskStats StatefulTask::statefulTaskStats() {
  exec::TaskStats taskStats;
  statefulTaskStatus(taskStats, operatorChain_);
  return taskStats;
}

StreamElementPtr StatefulTask::next(int32_t& retCode) {
  ContinueFuture future = ContinueFuture::makeEmpty();
  return next(&future, retCode);
}

StreamElementPtr StatefulTask::next(ContinueFuture* future, int32_t& retCode) {
  retCode = 0;
  if (!pendings_.empty()) {
    return popOutput();
  }
  if (state() == exec::TaskState::kFinished) {
    retCode = 1;
    return nullptr;
  }
  if (!inputFinished_) {
    VELOX_CHECK_EQ(
        state(),
        exec::TaskState::kRunning,
        "Task has already finished processing.");
    if (sourceBatchPendingYield_) {
      sourceBatchPendingYield_ = false;
      return nullptr;
    }

    operatorChain_->advanceWithFuture(future);
    // Apply timer callbacks on the driver thread even when input keeps
    // producing output. Any new watermark follows the output already queued.
    checkWatermarkStatus(TimeWindowUtil::getCurrentProcessingTime());
    if (!pendings_.empty()) {
      sourceBatchPendingYield_ = yieldAfterSourceBatch_;
      return popOutput();
    }
    if ((future != nullptr && future->valid()) ||
        !operatorChain_->isFinished()) {
      return nullptr;
    }
    operatorChain_->finish();
    inputFinished_ = true;
    if (!pendings_.empty()) {
      return popOutput();
    }
  }
  if (!retainAfterEndOfInput_) {
    finish();
  }
  retCode = 1;
  return nullptr;
}

void StatefulTask::addOutput(StreamElementPtr output) {
  pendings_.push_back(std::move(output));
}

void StatefulTask::setNativeCallbackBridge(
    std::shared_ptr<NativeCallbackBridge> callbackBridge) {
  const bool bound = callbackBridge != nullptr;
  {
    // Protects nativeCallbackBridge_ from concurrent bind/unbind and timer
    // callbacks. The getter copies the shared_ptr under the same lock so the
    // bridge stays alive while the callback is being invoked.
    std::lock_guard<std::mutex> lock(nativeCallbackBridgeMutex_);
    nativeCallbackBridge_ = std::move(callbackBridge);
  }
  LOG(INFO) << (bound ? "Bound" : "Unbound")
            << " native callback bridge for stateful task: " << taskId();
}

std::shared_ptr<NativeCallbackBridge> StatefulTask::nativeCallbackBridge()
    const {
  std::lock_guard<std::mutex> lock(nativeCallbackBridgeMutex_);
  return nativeCallbackBridge_;
}

void StatefulTask::notifyWatermark(int64_t watermark, int32_t index) {
  if (operatorChain_ && !inputFinished_) {
    operatorChain_->processWatermark(watermark, index);
  }
}

void StatefulTask::notifyWatermark(int64_t watermark) {
  notifyWatermark(watermark, 0);
}

void StatefulTask::notifyWatermarkStatus(bool idle, int32_t index) {
  if (operatorChain_ && !inputFinished_) {
    operatorChain_->processWatermarkStatus(idle, index);
  }
}

void StatefulTask::notifyWatermarkStatus(bool idle) {
  if (operatorChain_ && !inputFinished_) {
    operatorChain_->processWatermarkStatus(idle);
  }
}

void StatefulTask::checkWatermarkStatus(int64_t now) {
  if (operatorChain_ && !inputFinished_) {
    operatorChain_->checkWatermarkStatus(now);
  }
}

void StatefulTask::initializeState(
    const std::shared_ptr<const KeyedStateBackendParameters> parameters,
    const std::vector<std::string>& checkpointRecords) {
  // The lifecycle the backends check: operators create their keyed
  // backends and register their states, every backend enters the
  // restoring phase, the walk restores the framed streams (when the job
  // has a checkpoint), every backend leaves the restoring phase, and only
  // then do the operators initialize. A job without a checkpoint runs the
  // same sequence, so no backend is left unsealed. Production restore is
  // this initialization step only, as in Flink; nothing restores a
  // backend that has processed input.
  initStateBackend(parameters);
  operatorChain_->beginRestore();
  if (!checkpointRecords.empty()) {
    operatorChain_->restoreState(checkpointRecords);
  }
  operatorChain_->completeRestore();
  operatorChain_->initializeState();
}

std::vector<std::string> StatefulTask::snapshotState(int64_t checkpointId) {
  // TODO: this is a synchronous call now, maybe need to use async.
  return checkpointOperators().snapshotState(checkpointId);
}

std::vector<std::string> StatefulTask::notifyCheckpointComplete(
    int64_t checkpointId) {
  return checkpointOperators().notifyCheckpointComplete(checkpointId);
}

void StatefulTask::notifyCheckpointAborted(int64_t checkpointId) {
  checkpointOperators().notifyCheckpointAborted(checkpointId);
}

StatefulOperator& StatefulTask::checkpointOperators() const {
  VELOX_USER_CHECK_NOT_NULL(
      operatorChain_,
      "The stateful task has no active operator chain. Set '{}' to retain "
      "operators for checkpoint callbacks after end of input.",
      kRetainAfterEndOfInput);
  return *operatorChain_;
}

StreamElementPtr StatefulTask::popOutput() {
  auto out = std::move(pendings_.front());
  pendings_.pop_front();
  return out;
}

void StatefulTask::finish() {
  if (!pendings_.empty()) {
    const auto unread = pendings_.size();
    // Legacy JNI callers also use finish() during teardown. Release the
    // driver on this error path so its references cannot keep the task alive.
    cancel();
    VELOX_FAIL("Cannot finish a task with {} unread outputs", unread);
  }
  closeOperators();
}

void StatefulTask::cancel() {
  pendings_.clear();
  closeOperators();
}

void StatefulTask::closeOperators() {
  if (operatorChain_) {
    operatorChain_->close();
    // TODO: update operator stats
    // remove operators to release memory.
    operatorChain_.reset();
  }
  driver.reset();
  testingFinish();
}

} // namespace facebook::velox::stateful
