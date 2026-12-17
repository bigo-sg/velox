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
#include "velox/experimental/stateful/WatermarkSource.h"

#include "velox/experimental/stateful/window/TimeWindowUtil.h"

namespace facebook::velox::stateful {

WatermarkSource::WatermarkSource(
    std::unique_ptr<exec::Operator> op,
    std::vector<StatefulOperatorPtr> targets,
    std::unique_ptr<WatermarkGenerator> watermarkGenerator)
    : StatefulOperator(std::move(op), std::move(targets)),
      watermarkGenerator_(std::move(watermarkGenerator)) {
  VELOX_CHECK_NOT_NULL(watermarkGenerator_);
}

WatermarkSource::~WatermarkSource() {
  shutdownScheduler();
}

void WatermarkSource::initialize() {
  StatefulOperator::initialize();
  watermarkGenerator_->initialize();
  ensurePeriodicTimerStarted();
}

void WatermarkSource::advance() {
  setSourceEmpty(true);
  auto intermediateResult = op()->getOutput();
  if (!intermediateResult) {
    return;
  }

  setSourceEmpty(false);
  if (intermediateResult->size() == 0) {
    pushOutput(StreamRecord::create(getPlanNodeId(), intermediateResult));
    return;
  }

  ensurePeriodicTimerStarted();
  vector_size_t nextRow = 0;
  const auto batchSize = intermediateResult->size();
  const auto outputRows = [&](vector_size_t end) {
    auto rows = nextRow == 0 && end == batchSize
        ? intermediateResult
        : std::static_pointer_cast<RowVector>(
              intermediateResult->slice(nextRow, end - nextRow));
    pushOutput(StreamRecord::create(getPlanNodeId(), std::move(rows)));
    if (nextRow == 0 && watermarkGenerator_->isIdlenessEnabled() &&
        watermarkGenerator_->onRecord(
            TimeWindowUtil::getCurrentProcessingTime())) {
      emitWatermarkStatus(false);
    }
    nextRow = end;
  };

  watermarkGenerator_->generate(
      intermediateResult, [&](int64_t watermark, vector_size_t index) {
        outputRows(index + 1);
        emitDownstreamWatermark(watermark);
      });
  if (nextRow < batchSize) {
    outputRows(batchSize);
  }
}

void WatermarkSource::ensurePeriodicTimerStarted() {
  if (periodicTimerStarted_ || watermarkGenerator_->watermarkInterval() <= 0) {
    return;
  }
  // Embedding layer (e.g. GlutenSourceFunction) must bind NativeCallbackBridge
  // on the StatefulTask so timers can wake Java to drain
  // checkWatermarkStatus().
  if (!nativeCallbackBridge()) {
    return;
  }
  periodicTimerStarted_ = true;
  schedulePeriodicWatermarkTimer(TimeWindowUtil::getCurrentProcessingTime());
}

void WatermarkSource::schedulePeriodicWatermarkTimer(int64_t now) {
  periodicTimer_.schedule(
      now, watermarkGenerator_->watermarkInterval(), [this](int64_t timestamp) {
        periodicAdvancePending_ = true;
        auto bridge = nativeCallbackBridge();
        if (bridge) {
          bridge->onProcessingTime(timestamp);
        }
        schedulePeriodicWatermarkTimer(
            TimeWindowUtil::getCurrentProcessingTime());
      });
}

void WatermarkSource::notifyProcessingTime(int64_t now) {
  periodicAdvancePending_ = true;
  checkWatermarkStatus(now);
}

void WatermarkSource::checkWatermarkStatus(int64_t now) {
  ensurePeriodicTimerStarted();

  // A Flink source context reactivates on watermark emission. Leave pending
  // progress in the generator until data arrives or the source finishes.
  if (periodicAdvancePending_.exchange(false) &&
      !watermarkGenerator_->isIdle()) {
    auto watermark = watermarkGenerator_->advancePending();
    if (watermark.has_value()) {
      emitDownstreamWatermark(watermark.value());
    }
  }

  if (!watermarkGenerator_->isIdlenessEnabled()) {
    StatefulOperator::checkWatermarkStatus(now);
    return;
  }

  if (watermarkGenerator_->checkIdle(now)) {
    emitWatermarkStatus(true);
  }

  scheduleIdleTimer(now);

  StatefulOperator::checkWatermarkStatus(now);
}

void WatermarkSource::scheduleIdleTimer(int64_t now) {
  idleTimerManager_.schedule(
      now,
      watermarkGenerator_->isIdlenessEnabled(),
      watermarkGenerator_->isIdle(),
      watermarkGenerator_->idleDeadline(),
      [this](int64_t timestamp) {
        auto bridge = nativeCallbackBridge();
        if (bridge) {
          bridge->onProcessingTime(timestamp);
        }
      });
}

void WatermarkSource::shutdownScheduler() {
  periodicTimer_.shutdown();
  idleTimerManager_.shutdown();
}

void WatermarkSource::emitDownstreamWatermark(int64_t watermark) {
  if (watermark == watermark::kMaxWatermark) {
    emitMaxWatermarkIfNeeded();
    return;
  }
  emitWatermark(watermark);
}

void WatermarkSource::emitMaxWatermarkIfNeeded() {
  if (maxWatermarkEmitted_) {
    return;
  }
  if (watermarkGenerator_->isIdlenessEnabled() &&
      watermarkGenerator_->isIdle()) {
    watermarkGenerator_->setIdle(false);
    emitWatermarkStatus(false);
  }
  maxWatermarkEmitted_ = true;
  emitWatermark(watermark::kMaxWatermark);
}

void WatermarkSource::finish() {
  shutdownScheduler();
  emitMaxWatermarkIfNeeded();
  StatefulOperator::finish();
}

void WatermarkSource::close() {
  shutdownScheduler();
  watermarkGenerator_->close();
  StatefulOperator::close();
}

} // namespace facebook::velox::stateful
