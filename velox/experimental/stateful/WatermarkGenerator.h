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
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <string>

#include "velox/exec/Operator.h"
#include "velox/experimental/stateful/WatermarkIdleTracker.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::stateful {

/// Shared helpers for watermark extraction (used by WatermarkGenerator and
/// WatermarkAssigner).
namespace watermark {

/// Flink Watermark.MAX_WATERMARK / Long.MAX_VALUE — end-of-event-time signal.
constexpr int64_t kMaxWatermark = std::numeric_limits<int64_t>::max();
constexpr int64_t kInitialSourceWatermark = std::numeric_limits<int64_t>::min();

RowVectorPtr getTimestampVector(exec::Operator* op, const RowVectorPtr& input);

/// New plans project BIGINT epoch milliseconds. Older plans may project
/// TIMESTAMP, which extractWatermark converts to milliseconds.
DecodedVector decodeWatermarkProjection(const RowVectorPtr& timestampVector);

/// Fail-fast when the rowtime column contains NULL, matching Flink
/// WatermarkAssignerOperator.processElement.
void validateRowtimeNoNulls(const RowVectorPtr& input, int rowtimeFieldIndex);

/// Eager data-path watermark update, matching Flink's processElement after the
/// rowtime null check: current = max(current, ts); emit when
/// current - last > watermarkInterval. Rows with null projected watermark
/// (generator returned null) skip watermark update only. emitFn is invoked with
/// (watermark, index) so the caller can slice/output and advance lastWatermark.
/// Returns the updated currentWatermark.
int64_t extractWatermark(
    const DecodedVector& timestamps,
    int64_t currentWatermark,
    int64_t lastWatermark,
    int64_t watermarkInterval,
    const std::function<void(int64_t watermark, vector_size_t index)>& emitFn);

} // namespace watermark

class WatermarkGenerator {
 public:
  using EmitCallback = std::function<void(int64_t, vector_size_t)>;

  WatermarkGenerator(
      std::unique_ptr<exec::Operator> op,
      const int64_t idleTimeout,
      const int64_t watermarkInterval);

  /// Feeds one batch through the wrapped operator and updates watermark state.
  /// Do not call addInput on the same operator before this; generate() does it.
  /// Returns a watermark only when the eager interval threshold is crossed.
  std::optional<int64_t> generate(const RowVectorPtr& input);

  /// Reports each eager watermark with its row index. A null projection emits
  /// no watermark for that row. When emitEager is false, this only updates the
  /// maximum timestamp so the caller can emit it from a periodic callback.
  void generate(
      const RowVectorPtr& input,
      const EmitCallback& emit,
      bool emitEager = true);

  /// Periodic path (Flink onProcessingTime): emit current if it advanced past
  /// lastWatermark, even when the interval threshold was not crossed on the
  /// data path.
  std::optional<int64_t> advancePending();

  std::string name() const {
    return "WatermarkGenerator";
  }

  void close();

  int64_t currentWatermark() const {
    return currentWatermark_;
  }

  int64_t lastWatermark() const {
    return lastWatermark_;
  }

  int64_t watermarkInterval() const {
    return watermarkInterval_;
  }

  WatermarkIdleTracker& idleTracker() {
    return idleTracker_;
  }

  /// Notifies the tracker that input data has arrived. Returns true if the
  /// tracker was previously idle (caller should emit WatermarkStatus.ACTIVE).
  bool onRecord(int64_t now) {
    return idleTracker_.onRecord(now);
  }

  /// Checks whether the input has been idle long enough to transition to IDLE.
  /// Returns true if the tracker just became idle (caller should emit
  /// WatermarkStatus.IDLE).
  bool checkIdle(int64_t now) {
    return idleTracker_.checkIdle(now);
  }

  bool isIdle() const {
    return idleTracker_.isIdle();
  }

  void setIdle(bool idle) {
    idleTracker_.setIdle(idle);
  }

  int64_t idleDeadline() const {
    return idleTracker_.idleDeadline();
  }

  bool isIdlenessEnabled() const {
    return idleTracker_.isEnabled();
  }

  int64_t idleTimeout() const {
    return idleTimeout_;
  }

  void initialize() {
    op_->initialize();
  }

 private:
  std::unique_ptr<exec::Operator> op_;
  const int64_t idleTimeout_;
  const int64_t watermarkInterval_;
  int64_t currentWatermark_ = watermark::kInitialSourceWatermark;
  int64_t lastWatermark_ = watermark::kInitialSourceWatermark;
  WatermarkIdleTracker idleTracker_;
};
} // namespace facebook::velox::stateful
