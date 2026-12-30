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

#include <atomic>

#include "velox/experimental/stateful/IdleTimerManager.h"
#include "velox/experimental/stateful/StatefulOperator.h"
#include "velox/experimental/stateful/WatermarkIdleTracker.h"
#include "velox/experimental/stateful/WatermarkPeriodicTimer.h"

namespace facebook::velox::stateful {

class WatermarkOperator : public StatefulOperator {
 public:
  ~WatermarkOperator() override;

  void checkWatermarkStatus(int64_t now) override;
  void notifyProcessingTime(int64_t now);
  void finish() override;
  void close() override;

 protected:
  WatermarkOperator(
      std::unique_ptr<exec::Operator> op,
      std::vector<StatefulOperatorPtr> targets,
      int64_t watermarkInterval,
      bool emitWhileIdle);

  void startPeriodicTimer(int64_t now);
  void markInputActive();
  void emitDownstreamWatermark(int64_t timestamp);

  virtual WatermarkIdleTracker& idleTracker() = 0;
  virtual void advancePendingWatermark() = 0;

  const int64_t watermarkInterval_;

 private:
  void stopTimers();
  void wakeDriver(int64_t timestamp);

  const bool emitWhileIdle_;
  SystemProcessingTimeScheduler timerScheduler_;
  IdleTimerManager idleTimer_{timerScheduler_};
  WatermarkPeriodicTimer periodicTimer_{timerScheduler_};
  std::atomic<bool> periodicAdvancePending_{false};
  bool maxWatermarkEmitted_{false};
};

} // namespace facebook::velox::stateful
