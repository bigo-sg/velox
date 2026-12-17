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
#include "velox/experimental/stateful/WatermarkAssigner.h"

#include "velox/experimental/stateful/WatermarkGenerator.h"
#include "velox/experimental/stateful/window/TimeWindowUtil.h"

namespace facebook::velox::stateful {

WatermarkAssigner::WatermarkAssigner(
    std::unique_ptr<exec::Operator> op,
    std::vector<std::unique_ptr<StatefulOperator>> targets,
    const int64_t idleTimeout,
    const int rowtimeFieldIndex,
    const int64_t watermarkInterval)
    : StatefulOperator(std::move(op), std::move(targets)),
      rowtimeFieldIndex_(rowtimeFieldIndex),
      watermarkInterval_(watermarkInterval),
      idleTracker_(idleTimeout) {}

WatermarkAssigner::~WatermarkAssigner() {
  shutdownScheduler();
}

void WatermarkAssigner::addInput(StreamElementPtr input) {
  auto record = std::static_pointer_cast<StreamRecord>(input);
  // TODO: preserve rowKind across this operator.
  input_ = record->record();
  op()->addInput(input_);

  ensurePeriodicTimerStarted();

  if (idleTracker_.isEnabled()) {
    int64_t now = TimeWindowUtil::getCurrentProcessingTime();
    if (idleTracker_.onRecord(now)) {
      // Was idle; emit WatermarkStatus.ACTIVE downstream.
      emitWatermarkStatus(false);
    }
  }
}

void WatermarkAssigner::advance() {
  if (!input_) {
    return;
  }
  watermark::validateRowtimeNoNulls(input_, rowtimeFieldIndex_);
  RowVectorPtr timestampVector =
      watermark::getTimestampVector(op().get(), input_);
  const auto projection =
      watermark::decodeBigintWatermarkProjection(timestampVector);
  const vector_size_t timestampSize = projection.size();
  vector_size_t lastIndex = 0;

  currentWatermark = watermark::extractWatermark(
      projection,
      currentWatermark,
      lastWatermark,
      watermarkInterval_,
      [&](int64_t watermark, vector_size_t i) {
        auto output = std::dynamic_pointer_cast<RowVector>(
            input_->slice(lastIndex, i - lastIndex + 1));
        lastIndex = i + 1;
        pushOutput(
            std::make_shared<StreamRecord>(getPlanNodeId(), std::move(output)));
        lastWatermark = watermark;
        emitDownstreamWatermark(watermark);
      });

  if (lastIndex == 0) {
    pushOutput(
        std::make_shared<StreamRecord>(getPlanNodeId(), std::move(input_)));
  } else if (lastIndex < timestampSize) {
    auto output = std::dynamic_pointer_cast<RowVector>(
        input_->slice(lastIndex, timestampSize - lastIndex));
    pushOutput(
        std::make_shared<StreamRecord>(getPlanNodeId(), std::move(output)));
  }
  input_.reset();
}

void WatermarkAssigner::advancePendingWatermark() {
  // Flink onProcessingTime / advanceWatermark: emit whenever current > last.
  if (currentWatermark > lastWatermark) {
    lastWatermark = currentWatermark;
    emitDownstreamWatermark(currentWatermark);
  }
}

void WatermarkAssigner::emitDownstreamWatermark(int64_t watermark) {
  if (watermark == watermark::kMaxWatermark) {
    emitMaxWatermarkIfNeeded();
    return;
  }
  emitWatermark(watermark);
}

void WatermarkAssigner::emitMaxWatermarkIfNeeded() {
  if (maxWatermarkEmitted_) {
    return;
  }
  processWatermarkStatus(false);
  maxWatermarkEmitted_ = true;
  currentWatermark = watermark::kMaxWatermark;
  lastWatermark = watermark::kMaxWatermark;
  emitWatermark(watermark::kMaxWatermark);
}

void WatermarkAssigner::processWatermark(int64_t timestamp) {
  // Match Flink WatermarkAssignerOperator: ignore upstream watermarks except
  // Long.MAX_VALUE, which signals end of event time.
  if (timestamp == watermark::kMaxWatermark) {
    emitMaxWatermarkIfNeeded();
  }
}

void WatermarkAssigner::processWatermark(int64_t timestamp, int32_t index) {
  VELOX_CHECK_EQ(index, 0, "WatermarkAssigner has one input");
  processWatermark(timestamp);
}

void WatermarkAssigner::processWatermarkStatus(bool idle) {
  if (idleTracker_.isIdle() == idle) {
    return;
  }
  if (!idle && idleTracker_.isEnabled()) {
    // Start a fresh idle timeout when the upstream input becomes active.
    idleTracker_.onRecord(TimeWindowUtil::getCurrentProcessingTime());
  } else {
    idleTracker_.setIdle(idle);
  }
  emitWatermarkStatus(idle);
}

void WatermarkAssigner::processWatermarkStatus(bool idle, int32_t index) {
  VELOX_CHECK_EQ(index, 0, "WatermarkAssigner has one input");
  processWatermarkStatus(idle);
}

void WatermarkAssigner::ensurePeriodicTimerStarted() {
  if (periodicTimerStarted_ || watermarkInterval_ <= 0) {
    return;
  }
  // Only arm the wall-clock timer when a callback bridge can wake the driver
  // thread. Advancing watermarks must not happen on the timer thread.
  if (!nativeCallbackBridge()) {
    return;
  }
  periodicTimerStarted_ = true;
  schedulePeriodicWatermarkTimer(TimeWindowUtil::getCurrentProcessingTime());
}

void WatermarkAssigner::schedulePeriodicWatermarkTimer(int64_t now) {
  periodicTimer_.schedule(now, watermarkInterval_, [this](int64_t timestamp) {
    periodicAdvancePending_ = true;
    auto bridge = nativeCallbackBridge();
    if (bridge) {
      // Wake the Java mailbox; drain calls checkWatermarkStatus on the
      // driver thread which performs the pending advance.
      bridge->onProcessingTime(timestamp);
    }
    // Re-arm like Flink's onProcessingTime timer registration.
    schedulePeriodicWatermarkTimer(TimeWindowUtil::getCurrentProcessingTime());
  });
}

void WatermarkAssigner::notifyProcessingTime(int64_t now) {
  periodicAdvancePending_ = true;
  checkWatermarkStatus(now);
}

void WatermarkAssigner::checkWatermarkStatus(int64_t now) {
  ensurePeriodicTimerStarted();

  if (periodicAdvancePending_.exchange(false)) {
    advancePendingWatermark();
  }

  if (idleTracker_.isEnabled()) {
    if (idleTracker_.checkIdle(now)) {
      emitWatermarkStatus(true);
    }
    scheduleIdleTimer(now);
  }

  // Forward to downstream targets.
  StatefulOperator::checkWatermarkStatus(now);
}

void WatermarkAssigner::scheduleIdleTimer(int64_t now) {
  idleTimerManager_.schedule(
      now,
      idleTracker_.isEnabled(),
      idleTracker_.isIdle(),
      idleTracker_.idleDeadline(),
      [this](int64_t timestamp) {
        auto bridge = nativeCallbackBridge();
        if (bridge) {
          bridge->onProcessingTime(timestamp);
        }
      });
}

void WatermarkAssigner::shutdownScheduler() {
  periodicTimer_.shutdown();
  idleTimerManager_.shutdown();
}

void WatermarkAssigner::finish() {
  advance();
  shutdownScheduler();
  processWatermark(watermark::kMaxWatermark);
  StatefulOperator::finish();
}

void WatermarkAssigner::close() {
  shutdownScheduler();
  StatefulOperator::close();
  input_.reset();
}

} // namespace facebook::velox::stateful
