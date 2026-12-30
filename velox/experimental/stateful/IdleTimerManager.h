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

#include "velox/experimental/stateful/WatermarkPeriodicTimer.h"

namespace facebook::velox::stateful {

// Shared one-shot idle timer helper for watermark-generating operators. It
// prevents duplicate timer registrations, skips scheduling after the owner is
// already idle, and clamps past idle deadlines to the current time.
class IdleTimerManager {
 public:
  using TimerCallback = std::function<void(int64_t)>;

  explicit IdleTimerManager(
      std::unique_ptr<ProcessingTimeScheduler> scheduler = nullptr);
  explicit IdleTimerManager(ProcessingTimeScheduler& scheduler);

  void schedule(
      int64_t now,
      bool enabled,
      bool idle,
      int64_t idleDeadline,
      TimerCallback callback);

  void shutdown();

 private:
  WatermarkPeriodicTimer timer_;
};

} // namespace facebook::velox::stateful
