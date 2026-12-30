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
    : WatermarkOperator(
          std::move(op),
          std::move(targets),
          watermarkGenerator ? watermarkGenerator->watermarkInterval() : 0,
          /*emitWhileIdle=*/false),
      watermarkGenerator_(std::move(watermarkGenerator)) {
  VELOX_CHECK_NOT_NULL(watermarkGenerator_);
}

void WatermarkSource::initialize() {
  StatefulOperator::initialize();
  watermarkGenerator_->initialize();
  startPeriodicTimer(TimeWindowUtil::getCurrentProcessingTime());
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

  startPeriodicTimer(TimeWindowUtil::getCurrentProcessingTime());
  const bool emitEager = watermarkGenerator_->watermarkInterval() <= 0;
  if (emitEager) {
    vector_size_t nextRow = 0;
    const auto batchSize = intermediateResult->size();
    const auto outputRows = [&](vector_size_t end) {
      auto rows = nextRow == 0 && end == batchSize
          ? intermediateResult
          : std::static_pointer_cast<RowVector>(
                intermediateResult->slice(nextRow, end - nextRow));
      pushOutput(StreamRecord::create(getPlanNodeId(), std::move(rows)));
      if (nextRow == 0) {
        markInputActive();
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
    return;
  }

  watermarkGenerator_->generate(
      intermediateResult, [](int64_t, vector_size_t) {}, false);
  // Flink's ON_PERIODIC source generator emits all records from a source
  // batch before the watermark produced by the next processing-time tick.
  pushOutput(StreamRecord::create(getPlanNodeId(), intermediateResult));
  markInputActive();
}

void WatermarkSource::advancePendingWatermark() {
  // A Flink source context reactivates when it emits a watermark, so
  // WatermarkOperator defers this advance while a source is idle.
  if (auto watermark = watermarkGenerator_->advancePending()) {
    emitDownstreamWatermark(*watermark);
  }
}

void WatermarkSource::close() {
  WatermarkOperator::close();
  watermarkGenerator_->close();
}

} // namespace facebook::velox::stateful
