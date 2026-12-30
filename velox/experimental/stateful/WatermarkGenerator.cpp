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
#include "velox/experimental/stateful/WatermarkGenerator.h"

namespace facebook::velox::stateful {

namespace watermark {

RowVectorPtr getTimestampVector(exec::Operator* op, const RowVectorPtr& input) {
  RowVectorPtr timestampVector = op->getOutput();
  VELOX_USER_CHECK_NOT_NULL(
      timestampVector,
      "Watermark projection produced no output for batch of size {}",
      input->size());
  VELOX_CHECK(
      timestampVector->size() == input->size(),
      "Timestamps are not equal to input.");
  return timestampVector;
}

DecodedVector decodeWatermarkProjection(const RowVectorPtr& timestampVector) {
  VELOX_CHECK_NOT_NULL(timestampVector);
  VELOX_CHECK_GT(
      timestampVector->childrenSize(),
      0,
      "Watermark projection returned no columns");
  const auto& timestampColumn = timestampVector->childAt(0);
  VELOX_CHECK_NOT_NULL(timestampColumn, "Watermark timestamp column is null");
  const auto type = timestampColumn->typeKind();
  VELOX_CHECK(
      type == TypeKind::BIGINT || type == TypeKind::TIMESTAMP,
      "Watermark projection must produce BIGINT (epoch millis) or TIMESTAMP, got {}",
      timestampColumn->type()->toString());
  return DecodedVector(*timestampColumn);
}

void validateRowtimeNoNulls(const RowVectorPtr& input, int rowtimeFieldIndex) {
  if (rowtimeFieldIndex < 0) {
    return;
  }
  VELOX_CHECK(
      rowtimeFieldIndex < input->childrenSize(),
      "Rowtime field index out of bounds");
  const DecodedVector rowtime(*input->childAt(rowtimeFieldIndex));
  if (rowtime.mayHaveNulls()) {
    for (vector_size_t i = 0; i < rowtime.size(); ++i) {
      VELOX_USER_CHECK(
          !rowtime.isNullAt(i),
          "RowTime field should not be null,"
          " please convert it to a non-null long value.");
    }
  }
}

int64_t extractWatermark(
    const DecodedVector& timestamps,
    int64_t currentWatermark,
    int64_t lastWatermark,
    int64_t watermarkInterval,
    const std::function<void(int64_t watermark, vector_size_t index)>& emitFn) {
  // Match Flink: emit eagerly when current - last > interval.
  int64_t lastEmitted = lastWatermark;
  if (timestamps.size() == 0) {
    return currentWatermark;
  }
  const bool legacyTimestamp =
      timestamps.base()->typeKind() == TypeKind::TIMESTAMP;

  for (vector_size_t i = 0; i < timestamps.size(); ++i) {
    // Flink WatermarkGenerator.currentWatermark(row) returned null -> skip.
    if (timestamps.isNullAt(i)) {
      continue;
    }
    const auto timestamp = legacyTimestamp
        ? timestamps.valueAt<Timestamp>(i).toMillis()
        : timestamps.valueAt<int64_t>(i);
    if (timestamp > currentWatermark) {
      currentWatermark = timestamp;
      if (static_cast<__int128_t>(currentWatermark) - lastEmitted >
          watermarkInterval) {
        emitFn(currentWatermark, i);
        lastEmitted = currentWatermark;
      }
    }
  }

  return currentWatermark;
}

} // namespace watermark

WatermarkGenerator::WatermarkGenerator(
    std::unique_ptr<exec::Operator> op,
    const int64_t idleTimeout,
    const int64_t watermarkInterval)
    : op_(std::move(op)),
      idleTimeout_(idleTimeout),
      watermarkInterval_(watermarkInterval),
      idleTracker_(idleTimeout) {}

std::optional<int64_t> WatermarkGenerator::generate(const RowVectorPtr& input) {
  std::optional<int64_t> emittedWatermark;
  generate(input, [&](int64_t watermark, vector_size_t) {
    emittedWatermark = watermark;
  });
  return emittedWatermark;
}

void WatermarkGenerator::generate(
    const RowVectorPtr& input,
    const EmitCallback& emit,
    bool emitEager) {
  op_->addInput(input);
  RowVectorPtr timestampVector =
      watermark::getTimestampVector(op_.get(), input);
  const auto projection = watermark::decodeWatermarkProjection(timestampVector);
  // Preserve the initial eager interval relative to epoch zero. Pending
  // progress starts at Long.MIN_VALUE, so the periodic tick can also emit
  // the first zero or negative watermark.
  const auto eagerBaseline =
      lastWatermark_ == watermark::kInitialSourceWatermark &&
          watermarkInterval_ > 0
      ? 0
      : lastWatermark_;
  currentWatermark_ = watermark::extractWatermark(
      projection,
      currentWatermark_,
      eagerBaseline,
      watermarkInterval_,
      [&](int64_t watermark, vector_size_t index) {
        if (emitEager) {
          lastWatermark_ = watermark;
          emit(watermark, index);
        }
      });
}

std::optional<int64_t> WatermarkGenerator::advancePending() {
  if (currentWatermark_ > lastWatermark_) {
    lastWatermark_ = currentWatermark_;
    return lastWatermark_;
  }
  return std::nullopt;
}

void WatermarkGenerator::close() {
  if (!op_) {
    return;
  }
  op_->close();
  op_.reset();
}

} // namespace facebook::velox::stateful
