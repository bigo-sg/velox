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
#include <experimental/stateful/InternalTimerService.h>
#include <list>
#include <memory>
#include <mutex>
#include "velox/experimental/stateful/TimerHeapInternalTimer.h"
#include "velox/experimental/stateful/window/TimeWindowUtil.h"
#include "velox/type/Type.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::stateful {

WindowAggregator::WindowAggregator(
    std::unique_ptr<exec::Operator> localAggregator,
    std::unique_ptr<exec::Operator> globalAggregator,
    std::vector<std::unique_ptr<StatefulOperator>> targets,
    std::unique_ptr<KeySelector> keySelector,
    std::unique_ptr<SliceAssigner> sliceAssigner,
    const long windowInterval,
    const bool useDayLightSaving,
    const bool isEventTime,
    const int windowStartIndex,
    const int windowEndIndex)
    : StatefulOperator(std::move(globalAggregator), std::move(targets)),
      Triggerable<int64_t, long>(),
      localAggregator_(std::move(localAggregator)),
      keySelector_(std::move(keySelector)),
      sliceAssigner_(std::move(sliceAssigner)),
      windowInterval_(windowInterval),
      useDayLightSaving_(useDayLightSaving),
      isEventTime_(isEventTime),
      windowStartIndex_(windowStartIndex),
      windowEndIndex_(windowEndIndex) {
  windowBuffer_ = std::make_shared<RecordsWindowBuffer>();
}

void WindowAggregator::initialize() {
  StatefulOperator::initialize();
  if (localAggregator_) {
    localAggregator_->initialize();
  }
}

void WindowAggregator::initializeState() {
  // TODO: migrate this operator to operator-owned keyed state, following
  // StatefulOperator::initializeStateBackend and the keyed example
  // KeyedSpyOperator in StatefulOperatorCheckpointTest.cpp, and remove this
  // guard. No production keyed operator is migrated yet: the NYI below is
  // the intended transition boundary.
  VELOX_NYI(
      "WindowAggregator is not yet migrated to operator-owned keyed state; "
      "there is no state handler to initialize");
  StateDescriptor stateDesc("window-aggs", "", memoryPool());
  windowState_ = ownedKeyedStateBackend()->getOrCreateValueState(stateDesc);
  windowTimerService_ = ownedKeyedStateBackend()->createTimerService(this);
}

void WindowAggregator::addInput(StreamElementPtr input) {
  VELOX_CHECK(!input_, "Last input has not been processed");
  auto record = std::static_pointer_cast<StreamRecord>(input);
  // TODO: preserve rowKind across this operator.
  input_ = record->record();
}

void WindowAggregator::advance() {
  if (!input_) {
    return;
  }

  std::map<int64_t, RowVectorPtr> keyToData = keySelector_->partition(input_);
  for (const auto& [key, data] : keyToData) {
    std::map<int64_t, RowVectorPtr> sliceEndToData =
        sliceAssigner_->assignSliceEnd(data);
    for (const auto& [sliceEnd, data] : sliceEndToData) {
      auto windowData = data;
      if (!isEventTime_) {
        windowTimerService_->registerProcessingTimeTimer(
            key, sliceEnd, sliceEnd);
      }
      if (isEventTime_ &&
          TimeWindowUtil::isWindowFired(
              sliceEnd, currentProgress_, shiftTimeZone_)) {
        // the assigned slice has been triggered, which means current element is
        // late, but maybe not need to drop
        int64_t lastWindowEnd = sliceAssigner_->getLastWindowEnd(sliceEnd);
        if (TimeWindowUtil::isWindowFired(
                lastWindowEnd, currentProgress_, shiftTimeZone_)) {
          // the last window has been triggered, so the element can be dropped
          // now
          // TODO: record dropped counter.
          continue;
        } else {
          // TODO: addElement may have data output.
          windowBuffer_->addElement(
              key, sliceStateMergeTarget(sliceEnd), windowData);
          int64_t unfiredFirstWindow = sliceEnd;
          while (TimeWindowUtil::isWindowFired(
              unfiredFirstWindow, currentProgress_, shiftTimeZone_)) {
            unfiredFirstWindow += windowInterval_;
          }
          windowTimerService_->registerEventTimeTimer(
              key, unfiredFirstWindow, unfiredFirstWindow - 1);
        }
      } else {
        // the assigned slice hasn't been triggered, accumulate into the
        // assigned slice
        std::lock_guard<std::mutex> lock(*mtx_);
        windowBuffer_->addElement(key, sliceEnd, windowData);
      }
    }
  }
  input_.reset();
}

void WindowAggregator::processWatermarkInternal(int64_t timestamp) {
  if (isEventTime_ && timestamp > currentProgress_) {
    currentProgress_ = timestamp;
    if (currentProgress_ >= nextTriggerWatermark_) {
      // we only need to call advanceProgress() when current watermark may
      // trigger window
      auto windowKeyToData = windowBuffer_->advanceProgress(currentProgress_);
      for (const auto& [windowKey, datas] : windowKeyToData) {
        if (datas.empty()) {
          continue;
        }
        // TODO: agg should output no matter how many rows in data.
        VELOX_CHECK(localAggregator_, "Local aggregator not set");
        localAggregator_->addInput(
            TimeWindowUtil::mergeVectors(datas, op()->pool()));
        RowVectorPtr localAcc = localAggregator_->getOutput();
        auto stateAcc =
            windowState_->value(windowKey.key(), windowKey.window());
        std::list<RowVectorPtr> allDatas;
        if (!localAcc && !stateAcc) {
          continue;
        } else {
          if (localAcc) {
            allDatas.push_back(localAcc);
          }
          if (stateAcc) {
            allDatas.push_back(stateAcc);
          }
          op()->addInput(TimeWindowUtil::mergeVectors(allDatas, op()->pool()));
          auto newAcc = op()->getOutput();
          if (newAcc) {
            windowState_->update(windowKey.key(), windowKey.window(), newAcc);
          }
        }
      }
      windowTimerService_->advanceWatermark(currentProgress_);
      nextTriggerWatermark_ = TimeWindowUtil::getNextTriggerWatermark(
          currentProgress_,
          windowInterval_,
          shiftTimeZone_,
          useDayLightSaving_);
    }
  }
}

void WindowAggregator::onEventTime(
    std::shared_ptr<TimerHeapInternalTimer<int64_t, int64_t>> timer) {
  onTimer(timer);
}

int64_t WindowAggregator::sliceStateMergeTarget(int64_t sliceToMerge) {
  // TODO: implement it
  return sliceToMerge;
}

/// Add window_start / window_end timestamp to output
RowVectorPtr addWindowTimestampToOutput(
    const RowVectorPtr& output,
    const std::string& fieldName,
    const int64_t fieldValue,
    const int32_t fieldIndex) {
  auto createTimestampVector =
      [&](const Timestamp& val,
          const size_t size,
          velox::memory::MemoryPool* pool) -> VectorPtr {
    const TypePtr windowStartType = std::make_shared<const TimestampType>();
    VectorPtr windowStartVec =
        BaseVector::create(windowStartType, output->size(), output->pool());
    FlatVector<Timestamp>* timestampVector =
        windowStartVec->asFlatVector<Timestamp>();
    for (size_t i = 0; i < size; ++i) {
      timestampVector->set(i, val);
    }
    return windowStartVec;
  };
  const TypePtr& outputType = output->type();
  const RowTypePtr& outputRowType =
      std::dynamic_pointer_cast<const RowType>(outputType);
  const std::vector<std::string>& outputFieldNames = outputRowType->names();
  const std::vector<TypePtr>& outputFieldTypes = outputRowType->children();
  const std::vector<VectorPtr>& outputFields = output->children();
  std::vector<std::string> newOutputFieldNames;
  std::vector<TypePtr> newOutputFieldTypes;
  std::vector<VectorPtr> newOutputFields;
  VectorPtr windowStartVec = createTimestampVector(
      Timestamp::fromMillis(fieldValue), output->size(), output->pool());
  for (int i = 0; i < fieldIndex; ++i) {
    newOutputFieldTypes.emplace_back(outputFieldTypes[i]);
    newOutputFieldNames.emplace_back(outputFieldNames[i]);
    newOutputFields.emplace_back(outputFields[i]);
  }
  newOutputFieldTypes.emplace_back(std::make_shared<const TimestampType>());
  newOutputFieldNames.emplace_back(fieldName);
  newOutputFields.emplace_back(windowStartVec);
  for (int i = fieldIndex + 1; i < output->childrenSize() + 1; ++i) {
    newOutputFieldTypes.emplace_back(outputFieldTypes[i - 1]);
    newOutputFieldNames.emplace_back(outputFieldNames[i - 1]);
    newOutputFields.emplace_back(outputFields[i - 1]);
  }
  auto newOutputRowType = std::make_shared<const RowType>(
      std::move(newOutputFieldNames), std::move(newOutputFieldTypes));
  return std::make_shared<RowVector>(
      output->pool(),
      newOutputRowType,
      output->nulls(),
      output->size(),
      newOutputFields,
      output->getNullCount());
}

void WindowAggregator::onTimer(
    std::shared_ptr<TimerHeapInternalTimer<int64_t, int64_t>> timer) {
  fireWindow(timer->key(), timer->timestamp(), timer->ns());
  clearWindow(timer->key(), timer->timestamp(), timer->ns());
}

template <typename K>
void WindowAggregator::fireWindow(
    const K& key,
    int64_t timerTimestamp,
    int64_t windowEnd) {
  RowVectorPtr output = windowState_->value(key, windowEnd);
  if (!output) {
    LOG(INFO) << "No output found for key: " << key
              << ", window end: " << windowEnd;
    return;
  } else {
    if (windowStartIndex_ >= 0) {
      output = addWindowTimestampToOutput(
          output,
          "window_start",
          windowEnd - windowInterval_,
          windowStartIndex_);
    }
    if (windowEndIndex_ >= 0) {
      output = addWindowTimestampToOutput(
          output, "window_end", windowEnd, windowEndIndex_);
    }
  }
  if (output) {
    pushOutput(
        std::make_shared<StreamRecord>(getPlanNodeId(), std::move(output)));
  }
}

template <typename K>
void WindowAggregator::clearWindow(
    const K& key,
    int64_t timerTimestamp,
    int64_t windowEnd) {
  windowState_->remove(key, windowEnd);
}

void WindowAggregator::onProcessingTime(
    std::shared_ptr<TimerHeapInternalTimer<int64_t, int64_t>> timer) {
  if (timer->timestamp() > lastTriggeredProcessingTime_) {
    lastTriggeredProcessingTime_ = timer->timestamp();
    auto windowKeyToData = windowBuffer_->advanceProgress(timer->timestamp());
    for (auto& [windowKey, datas] : windowKeyToData) {
      if (datas.empty()) {
        continue;
      }
      auto stateAcc = windowState_->value(windowKey.key(), windowKey.window());
      if (stateAcc) {
        datas.push_back(stateAcc);
      }
      RowVectorPtr opInput = TimeWindowUtil::mergeVectors(datas, op()->pool());
      op()->addInput(opInput);
      auto newAcc = op()->getOutput();
      if (newAcc) {
        windowState_->update(windowKey.key(), windowKey.window(), newAcc);
      }
    }
    if (!windowKeyToData.empty()) {
      windowBuffer_->clear();
    }
  }
  onTimer(timer);
}

void WindowAggregator::onProcessingTime(int64_t timestamp) {
  auto callbackBridge = nativeCallbackBridge();
  VELOX_CHECK_NOT_NULL(
      callbackBridge,
      "Native callback bridge is not bound for processing-time callback");
  callbackBridge->onProcessingTime(timestamp);
}

void WindowAggregator::close() {
  // processWatermarkInternal(std::numeric_limits<int64_t>::max());
  StatefulOperator::close();
  if (localAggregator_) {
    localAggregator_->close();
  }
  input_.reset();
  // State members are created in initializeState(), which fails fast when the
  // operator has no state handler; they can be null at close time.
  if (windowTimerService_) {
    windowTimerService_->close();
  }
  windowBuffer_->clear();
  if (windowState_) {
    windowState_->clear();
  }
  currentProgress_ = 0;
  nextTriggerWatermark_ = 0;
}

} // namespace facebook::velox::stateful
