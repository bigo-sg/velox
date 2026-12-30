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
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>

#include "velox/experimental/stateful/ProcessingTimeScheduler.h"

namespace facebook::velox::stateful {

// Periodic processing-time timer used to emit pending watermark progress,
// mirroring Flink WatermarkAssignerOperator's auto-watermark-interval timer.
// Always arms when intervalMs > 0 (independent of idle detection).
//
// Single-flight: at most one timer is registered with the scheduler at a time.
// A timer can be re-armed once its registration is cleared at the start of
// the callback. The callback or the driver can re-arm it. A call that finds
// a pending timer returns false and leaves that registration in place.
class WatermarkPeriodicTimer {
 public:
  using TimerCallback = std::function<void(int64_t)>;

  explicit WatermarkPeriodicTimer(
      std::unique_ptr<ProcessingTimeScheduler> scheduler = nullptr)
      : ownedScheduler_(std::move(scheduler)),
        scheduler_(ownedScheduler_.get()) {}

  /// The caller owns the scheduler and must close it before destroying this
  /// timer so any in-flight callback can exit.
  explicit WatermarkPeriodicTimer(ProcessingTimeScheduler& scheduler)
      : scheduler_(&scheduler) {}

  ~WatermarkPeriodicTimer() {
    shutdown();
  }

  /// Arms one timer for (now + intervalMs). Returns true when registered.
  bool schedule(int64_t now, int64_t intervalMs, TimerCallback callback);

  /// Arm a one-shot timer at a wall-clock deadline, including overdue timers.
  bool scheduleAt(int64_t fireAt, TimerCallback callback);

  /// Cancel the pending timer and prevent new registrations. If this timer
  /// owns the scheduler, also wait for the scheduler to stop.
  void shutdown();

 private:
  std::mutex mutex_;
  std::unique_ptr<ProcessingTimeScheduler> ownedScheduler_;
  ProcessingTimeScheduler* scheduler_;
  std::optional<std::string> pendingTaskId_;
  bool stopped_{false};
};

} // namespace facebook::velox::stateful
