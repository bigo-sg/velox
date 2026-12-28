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

#include "velox/experimental/stateful/IdleTimerManager.h"

#include <algorithm>

namespace facebook::velox::stateful {

IdleTimerManager::IdleTimerManager(
    std::unique_ptr<ProcessingTimeScheduler> scheduler)
    : timer_(std::move(scheduler)) {}

IdleTimerManager::IdleTimerManager(ProcessingTimeScheduler& scheduler)
    : timer_(scheduler) {}

void IdleTimerManager::schedule(
    int64_t now,
    bool enabled,
    bool idle,
    int64_t idleDeadline,
    TimerCallback callback) {
  if (enabled && !idle) {
    timer_.scheduleAt(std::max(now, idleDeadline), std::move(callback));
  }
}

void IdleTimerManager::shutdown() {
  timer_.shutdown();
}

} // namespace facebook::velox::stateful
