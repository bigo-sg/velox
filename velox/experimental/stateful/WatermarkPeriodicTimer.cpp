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

#include "velox/experimental/stateful/WatermarkPeriodicTimer.h"

#include <limits>

namespace facebook::velox::stateful {

bool WatermarkPeriodicTimer::schedule(
    int64_t now,
    int64_t intervalMs,
    TimerCallback callback) {
  if (intervalMs <= 0) {
    return false;
  }
  constexpr auto kMaxTime = std::numeric_limits<int64_t>::max();
  return scheduleAt(
      now > kMaxTime - intervalMs ? kMaxTime : now + intervalMs,
      std::move(callback));
}

bool WatermarkPeriodicTimer::scheduleAt(
    int64_t fireAt,
    TimerCallback callback) {
  std::lock_guard<std::mutex> lock(mutex_);
  if (stopped_ || pendingTaskId_) {
    return false;
  }
  if (!scheduler_) {
    ownedScheduler_ = std::make_unique<SystemProcessingTimeScheduler>();
    scheduler_ = ownedScheduler_.get();
  }
  auto task = ProcessingTimerTask(
      fireAt, [this, callback = std::move(callback)](int64_t timestamp) {
        {
          std::lock_guard<std::mutex> lock(mutex_);
          if (stopped_) {
            return;
          }
          scheduler_->cancel(*pendingTaskId_);
          scheduler_->unregister(*pendingTaskId_);
          pendingTaskId_.reset();
        }
        callback(timestamp);
      });
  pendingTaskId_ = scheduler_->registerTimerAsync(fireAt, std::move(task));
  return pendingTaskId_.has_value();
}

void WatermarkPeriodicTimer::shutdown() {
  std::unique_ptr<ProcessingTimeScheduler> ownedScheduler;
  ProcessingTimeScheduler* scheduler;
  std::optional<std::string> pendingTaskId;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    stopped_ = true;
    ownedScheduler = std::move(ownedScheduler_);
    scheduler = std::exchange(scheduler_, nullptr);
    pendingTaskId.swap(pendingTaskId_);
  }
  if (pendingTaskId) {
    scheduler->cancel(*pendingTaskId);
    scheduler->unregister(*pendingTaskId);
  }
  if (ownedScheduler) {
    // Joining under mutex_ would deadlock a callback trying to re-arm.
    ownedScheduler->close();
  }
}

} // namespace facebook::velox::stateful
