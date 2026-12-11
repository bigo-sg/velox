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

#include "velox/common/base/Nulls.h"

namespace facebook::velox::stateful {

namespace watermark {

RowVectorPtr getTimestampVector(exec::Operator* op, const RowVectorPtr& input) {
  RowVectorPtr timestampVector = op->getOutput();
  VELOX_CHECK(
      timestampVector->size() == input->size(),
      "Timestamps are not equal to input.");
  return timestampVector;
}

void validateRowtimeNoNulls(const RowVectorPtr& input, int rowtimeFieldIndex) {
  if (rowtimeFieldIndex < 0) {
    return;
  }
  VELOX_CHECK(
      rowtimeFieldIndex < input->childrenSize(),
      "Rowtime field index out of bounds");
  auto* rowtimeVector = input->childAt(rowtimeFieldIndex).get();
  const uint64_t* rawNulls = rowtimeVector->rawNulls();
  if (rawNulls != nullptr) {
    const vector_size_t size = rowtimeVector->size();
    const uint64_t nullCount = bits::countNulls(rawNulls, 0, size);
    if (nullCount > 0) {
      VELOX_FAIL(
          "RowTime field should not have nulls, but found {} nulls", nullCount);
    }
  }
}

const uint64_t* rowtimeNullsOrNull(
    const RowVectorPtr& input,
    int rowtimeFieldIndex) {
  if (rowtimeFieldIndex < 0) {
    return nullptr;
  }
  VELOX_CHECK(
      rowtimeFieldIndex < input->childrenSize(),
      "Rowtime field index out of bounds");
  return input->childAt(rowtimeFieldIndex)->rawNulls();
}

template <bool HasEmitFn>
int64_t extractWatermarkImpl(
    const int64_t* timestamps,
    vector_size_t timestampSize,
    int64_t currentWatermark,
    int64_t lastWatermark,
    int64_t watermarkInterval,
    const uint64_t* timestampNulls,
    const uint64_t* rowtimeNulls,
    const std::function<void(int64_t watermark, vector_size_t index)>& emitFn) {
  // Match Flink: emit eagerly when current - last > interval.
  int64_t lastEmitted = lastWatermark;
  uint64_t nullRowtimeSkipped = 0;

  for (vector_size_t i = 0; i < timestampSize; ++i) {
    // Flink: null rowtime -> warn and skip watermark update for that row.
    if (rowtimeNulls != nullptr && bits::isBitNull(rowtimeNulls, i)) {
      ++nullRowtimeSkipped;
      continue;
    }
    // Flink: watermark expression returning null -> skip update.
    if (timestampNulls != nullptr && bits::isBitNull(timestampNulls, i)) {
      continue;
    }
    if (timestamps[i] > currentWatermark) {
      currentWatermark = timestamps[i];
      if (currentWatermark - lastEmitted > watermarkInterval) {
        if constexpr (HasEmitFn) {
          emitFn(currentWatermark, i);
        }
        lastEmitted = currentWatermark;
      }
    }
  }

  if (nullRowtimeSkipped > 0) {
    LOG(WARNING)
        << "RowTime field should not be null, please convert it to a "
           "non-null long value. Skipped "
        << nullRowtimeSkipped
        << " null row(s) for watermark update in this batch.";
  }
  return currentWatermark;
}

int64_t extractWatermark(
    const int64_t* timestamps,
    vector_size_t timestampSize,
    int64_t currentWatermark,
    int64_t lastWatermark,
    int64_t watermarkInterval,
    const uint64_t* timestampNulls,
    const uint64_t* rowtimeNulls,
    const std::function<void(int64_t watermark, vector_size_t index)>& emitFn) {
  if (emitFn) {
    return extractWatermarkImpl<true>(
        timestamps,
        timestampSize,
        currentWatermark,
        lastWatermark,
        watermarkInterval,
        timestampNulls,
        rowtimeNulls,
        emitFn);
  } else {
    return extractWatermarkImpl<false>(
        timestamps,
        timestampSize,
        currentWatermark,
        lastWatermark,
        watermarkInterval,
        timestampNulls,
        rowtimeNulls,
        emitFn);
  }
}

} // namespace watermark

WatermarkGenerator::WatermarkGenerator(
    std::unique_ptr<exec::Operator> op,
    const int64_t idleTimeout,
    const int rowtimeFieldIndex,
    const int64_t watermarkInterval)
    : op_(std::move(op)),
      idleTimeout_(idleTimeout),
      rowtimeFieldIndex_(rowtimeFieldIndex),
      watermarkInterval_(watermarkInterval),
      idleTracker_(idleTimeout) {}

std::optional<int64_t> WatermarkGenerator::generate(const RowVectorPtr& input) {
  op_->addInput(input);
  RowVectorPtr timestampVector =
      watermark::getTimestampVector(op_.get(), input);
  VELOX_CHECK_GT(
      timestampVector->childrenSize(),
      0,
      "Watermark projection returned no columns");
  const auto& timestampColumn = timestampVector->childAt(0);
  VELOX_CHECK_NOT_NULL(timestampColumn, "Watermark timestamp column is null");
  const vector_size_t timestampSize = timestampVector->size();

  // Contract: planner must project BIGINT epoch millis (wrap TIMESTAMP with
  // unix_millis). Dual-type handling here would hide plan bugs.
  VELOX_CHECK_EQ(
      timestampColumn->typeKind(),
      TypeKind::BIGINT,
      "Watermark timestamp column must be BIGINT (epoch millis), got {}",
      timestampColumn->type()->toString());
  auto* flatTimestamps = timestampColumn->asFlatVector<int64_t>();
  VELOX_CHECK_NOT_NULL(flatTimestamps, "Watermark BIGINT column must be flat");
  const int64_t* timestamps = flatTimestamps->rawValues();
  const uint64_t* timestampNulls = flatTimestamps->rawNulls();
  const uint64_t* rowtimeNulls =
      watermark::rowtimeNullsOrNull(input, rowtimeFieldIndex_);
  std::optional<int64_t> emittedWatermark;

  currentWatermark_ = watermark::extractWatermark(
      timestamps,
      timestampSize,
      currentWatermark_,
      lastWatermark_,
      watermarkInterval_,
      timestampNulls,
      rowtimeNulls,
      [&](int64_t watermark, vector_size_t) {
        lastWatermark_ = watermark;
        emittedWatermark = watermark;
      });
  return emittedWatermark;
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
