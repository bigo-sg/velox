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

#include "velox/experimental/stateful/WatermarkOperator.h"

#include "velox/experimental/stateful/WatermarkGenerator.h"
#include "velox/experimental/stateful/window/TimeWindowUtil.h"

namespace facebook::velox::stateful {

WatermarkOperator::WatermarkOperator(
    std::unique_ptr<exec::Operator> op,
    std::vector<StatefulOperatorPtr> targets,
    int64_t watermarkInterval,
    bool emitWhileIdle)
    : StatefulOperator(std::move(op), std::move(targets)),
      watermarkInterval_(watermarkInterval),
      emitWhileIdle_(emitWhileIdle) {}

WatermarkOperator::~WatermarkOperator() {
  stopTimers();
}

void WatermarkOperator::wakeDriver(int64_t timestamp) {
  if (auto bridge = nativeCallbackBridge()) {
    bridge->onProcessingTime(timestamp);
  }
}

void WatermarkOperator::startPeriodicTimer(int64_t now) {
  if (!maxWatermarkEmitted_ && watermarkInterval_ > 0 &&
      nativeCallbackBridge()) {
    periodicTimer_.schedule(now, watermarkInterval_, [this](int64_t timestamp) {
      periodicAdvancePending_ = true;
      wakeDriver(timestamp);
    });
  }
}

void WatermarkOperator::notifyProcessingTime(int64_t now) {
  periodicAdvancePending_ = true;
  checkWatermarkStatus(now);
}

void WatermarkOperator::checkWatermarkStatus(int64_t now) {
  if (!maxWatermarkEmitted_) {
    auto& tracker = idleTracker();
    if (periodicAdvancePending_.exchange(false) &&
        (emitWhileIdle_ || !tracker.isIdle())) {
      advancePendingWatermark();
    }
    if (!maxWatermarkEmitted_) {
      if (tracker.checkIdle(now)) {
        emitWatermarkStatus(true);
      }
      if (tracker.isEnabled() && !tracker.isIdle() && nativeCallbackBridge()) {
        idleTimer_.schedule(
            now,
            true,
            false,
            tracker.idleDeadline(),
            [this](int64_t timestamp) { wakeDriver(timestamp); });
      }
      // Re-arm on the driver, after it has handled the pending advance.
      startPeriodicTimer(now);
    }
  }
  StatefulOperator::checkWatermarkStatus(now);
}

void WatermarkOperator::markInputActive() {
  auto& tracker = idleTracker();
  if (tracker.isEnabled() &&
      tracker.onRecord(TimeWindowUtil::getCurrentProcessingTime())) {
    emitWatermarkStatus(false);
  }
}

void WatermarkOperator::emitDownstreamWatermark(int64_t timestamp) {
  if (maxWatermarkEmitted_) {
    return;
  }
  if (timestamp == watermark::kMaxWatermark) {
    auto& tracker = idleTracker();
    if (tracker.isEnabled() && tracker.isIdle()) {
      tracker.setIdle(false);
      emitWatermarkStatus(false);
    }
    maxWatermarkEmitted_ = true;
    stopTimers();
  }
  emitWatermark(timestamp);
}

void WatermarkOperator::stopTimers() {
  periodicTimer_.shutdown();
  idleTimer_.shutdown();
  timerScheduler_.close();
}

void WatermarkOperator::finish() {
  stopTimers();
  drainForFinish();
  emitDownstreamWatermark(watermark::kMaxWatermark);
  finishTargets();
}

void WatermarkOperator::close() {
  stopTimers();
  StatefulOperator::close();
}

} // namespace facebook::velox::stateful
