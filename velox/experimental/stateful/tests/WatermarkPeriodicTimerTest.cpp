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

#include <gtest/gtest.h>
#include <future>
#include <set>
#include <thread>

namespace facebook::velox::stateful::test {
namespace {

class FakeProcessingTimeScheduler : public ProcessingTimeScheduler {
 public:
  std::optional<std::string> registerTimer(
      int64_t timestamp,
      ProcessingTimerTask task) override {
    return registerTimerAsync(timestamp, std::move(task));
  }

  std::optional<std::string> registerTimerAsync(
      int64_t timestamp,
      ProcessingTimerTask task) override {
    timestamps_.push_back(timestamp);
    const auto id = std::to_string(tasks_.size());
    tasks_.push_back(std::move(task));
    activeTaskIds_.insert(id);
    return id;
  }

  void cancel(const std::string& task) override {
    activeTaskIds_.erase(task);
    cancelledTaskIds_.insert(task);
  }

  void fireLast() {
    tasks_.back()();
  }

  const std::vector<int64_t>& timestamps() const {
    return timestamps_;
  }

  size_t activeTaskCount() const {
    return activeTaskIds_.size();
  }

  size_t cancelledTaskCount() const {
    return cancelledTaskIds_.size();
  }

 private:
  std::vector<int64_t> timestamps_;
  std::vector<ProcessingTimerTask> tasks_;
  std::set<std::string> activeTaskIds_;
  std::set<std::string> cancelledTaskIds_;
};

TEST(WatermarkPeriodicTimerTest, schedulesAtNowPlusInterval) {
  auto scheduler = std::make_unique<FakeProcessingTimeScheduler>();
  auto* schedulerPtr = scheduler.get();
  WatermarkPeriodicTimer timer(std::move(scheduler));

  std::vector<int64_t> fired;
  EXPECT_TRUE(timer.schedule(
      1'000, 200, [&](int64_t timestamp) { fired.push_back(timestamp); }));

  EXPECT_EQ((std::vector<int64_t>{1'200}), schedulerPtr->timestamps());
  EXPECT_EQ(1, schedulerPtr->activeTaskCount());
  schedulerPtr->fireLast();
  EXPECT_EQ((std::vector<int64_t>{1'200}), fired);
  EXPECT_EQ(0, schedulerPtr->activeTaskCount());
  EXPECT_EQ(1, schedulerPtr->cancelledTaskCount());
}

TEST(WatermarkPeriodicTimerTest, zeroIntervalDoesNotArm) {
  auto scheduler = std::make_unique<FakeProcessingTimeScheduler>();
  auto* schedulerPtr = scheduler.get();
  WatermarkPeriodicTimer timer(std::move(scheduler));

  EXPECT_FALSE(timer.schedule(1'000, 0, [](int64_t) {}));
  EXPECT_TRUE(schedulerPtr->timestamps().empty());
}

TEST(WatermarkPeriodicTimerTest, ignoresDuplicateArmUntilFire) {
  auto scheduler = std::make_unique<FakeProcessingTimeScheduler>();
  auto* schedulerPtr = scheduler.get();
  WatermarkPeriodicTimer timer(std::move(scheduler));

  EXPECT_TRUE(timer.schedule(1'000, 200, [](int64_t) {}));
  EXPECT_FALSE(timer.schedule(1'500, 200, [](int64_t) {}));
  EXPECT_EQ(1, schedulerPtr->timestamps().size());
}

TEST(WatermarkPeriodicTimerTest, canRearmAfterFire) {
  auto scheduler = std::make_unique<FakeProcessingTimeScheduler>();
  auto* schedulerPtr = scheduler.get();
  WatermarkPeriodicTimer timer(std::move(scheduler));

  EXPECT_TRUE(timer.schedule(1'000, 200, [](int64_t) {}));
  schedulerPtr->fireLast();
  EXPECT_EQ(1, schedulerPtr->cancelledTaskCount());
  EXPECT_EQ(0, schedulerPtr->activeTaskCount());
  EXPECT_TRUE(timer.schedule(1'200, 200, [](int64_t) {}));

  EXPECT_EQ((std::vector<int64_t>{1'200, 1'400}), schedulerPtr->timestamps());
  EXPECT_EQ(1, schedulerPtr->activeTaskCount());
}

TEST(WatermarkPeriodicTimerTest, sharedSchedulerKeepsRegistrationsIndependent) {
  FakeProcessingTimeScheduler scheduler;
  WatermarkPeriodicTimer idle(scheduler);
  WatermarkPeriodicTimer periodic(scheduler);
  std::vector<int64_t> fired;

  ASSERT_TRUE(idle.scheduleAt(1'500, [](int64_t) { ADD_FAILURE(); }));
  ASSERT_TRUE(periodic.scheduleAt(
      1'200, [&](int64_t timestamp) { fired.push_back(timestamp); }));
  EXPECT_EQ(2, scheduler.activeTaskCount());

  idle.shutdown();
  EXPECT_EQ(1, scheduler.activeTaskCount());
  scheduler.fireLast();
  EXPECT_EQ((std::vector<int64_t>{1'200}), fired);
  EXPECT_EQ(0, scheduler.activeTaskCount());
  EXPECT_FALSE(idle.scheduleAt(1'600, [](int64_t) {}));
  EXPECT_TRUE(periodic.scheduleAt(1'400, [](int64_t) {}));
  periodic.shutdown();
  EXPECT_EQ(0, scheduler.activeTaskCount());
}

TEST(WatermarkPeriodicTimerTest, overdueTimerCanRearmOnSchedulerThread) {
  auto scheduler = std::make_unique<SystemProcessingTimeScheduler>();
  const auto now = scheduler->getCurrentProcessingTime();
  const auto driverThread = std::this_thread::get_id();
  std::promise<std::thread::id> fired;
  auto result = fired.get_future();
  WatermarkPeriodicTimer timer(std::move(scheduler));

  ASSERT_TRUE(timer.scheduleAt(now, [&](int64_t timestamp) {
    EXPECT_EQ(now, timestamp);
    EXPECT_TRUE(timer.scheduleAt(now, [&](int64_t secondTimestamp) {
      EXPECT_EQ(now, secondTimestamp);
      fired.set_value(std::this_thread::get_id());
    }));
  }));
  ASSERT_EQ(
      std::future_status::ready, result.wait_for(std::chrono::seconds(5)));
  EXPECT_NE(driverThread, result.get());
  timer.shutdown();
  EXPECT_FALSE(timer.scheduleAt(now, [](int64_t) {}));
}

TEST(ProcessingTimeSchedulerTest, cancelAndCloseWhileCallbackCanRearm) {
  std::promise<void> callbackStarted;
  auto started = callbackStarted.get_future();
  std::promise<void> resumeCallback;
  auto resume = resumeCallback.get_future();
  std::promise<std::optional<std::string>> rearmed;
  auto nextTimer = rearmed.get_future();
  SystemProcessingTimeScheduler scheduler;
  const auto now = scheduler.getCurrentProcessingTime();
  constexpr int64_t kFutureDelayMs = 60'000;

  auto pending = scheduler.registerTimerAsync(
      now + kFutureDelayMs,
      ProcessingTimerTask(
          now + kFutureDelayMs, [](int64_t) { ADD_FAILURE(); }));
  ASSERT_TRUE(pending);
  ASSERT_TRUE(scheduler.registerTimerAsync(
      now, ProcessingTimerTask(now, [&](int64_t) {
        callbackStarted.set_value();
        resume.wait();
        const auto deadline =
            scheduler.getCurrentProcessingTime() + kFutureDelayMs;
        rearmed.set_value(scheduler.registerTimerAsync(
            deadline,
            ProcessingTimerTask(deadline, [](int64_t) { ADD_FAILURE(); })));
      })));

  const auto status = started.wait_for(std::chrono::seconds(5));
  std::thread cancellation([&] { scheduler.cancel(*pending); });
  std::thread shutdown([&] { scheduler.close(); });
  resumeCallback.set_value();
  cancellation.join();
  shutdown.join();
  ASSERT_EQ(std::future_status::ready, status);
  ASSERT_EQ(
      std::future_status::ready, nextTimer.wait_for(std::chrono::seconds(1)));
  EXPECT_FALSE(scheduler.registerTimerAsync(
      now, ProcessingTimerTask(now, [](int64_t) { ADD_FAILURE(); })));
}

} // namespace
} // namespace facebook::velox::stateful::test

int main(int argc, char* argv[]) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
