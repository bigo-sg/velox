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

#include <boost/uuid/uuid.hpp>
#include <boost/uuid/uuid_generators.hpp>
#include <boost/uuid/uuid_io.hpp>
#include <folly/executors/FunctionScheduler.h>
#include <chrono>
#include <functional>
#include <mutex>
#include <optional>
#include <set>
#include <string>

namespace facebook::velox::stateful {

using ProcessingTimeCallback = std::function<void(int64_t)>;

// A task scheduled to run at a specific wall-clock timestamp.
class ProcessingTimerTask {
 public:
  ProcessingTimerTask(int64_t time, ProcessingTimeCallback callback)
      : time_(time), callback_(std::move(callback)) {}

  void operator()() const {
    callback_(time_);
  }

 private:
  int64_t time_;
  ProcessingTimeCallback callback_;
};

// Low-level scheduler abstraction: arranges for a callback to fire at a
// given wall-clock timestamp. This is the underlying timing primitive used
// by the higher-level ProcessingTimeTimerService and corresponds to Flink's
// org.apache.flink.streaming.runtime.tasks.ProcessingTimeService interface.
class ProcessingTimeScheduler {
 public:
  virtual ~ProcessingTimeScheduler() = default;

  int64_t getCurrentProcessingTime() {
    auto now = std::chrono::system_clock::now();
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               now.time_since_epoch())
        .count();
  }

  virtual std::optional<std::string> registerTimer(
      int64_t timestamp,
      ProcessingTimerTask target) = 0;
  // Enqueue even when the deadline has already passed. The callback is never
  // invoked inline on the registering thread.
  virtual std::optional<std::string> registerTimerAsync(
      int64_t timestamp,
      ProcessingTimerTask target) = 0;
  virtual void cancel(const std::string& /*task*/) {}
  virtual void close() {}

  void unregister(const std::string& task) {
    std::lock_guard<std::mutex> lock(registryMutex_);
    registry_.erase(task);
  }

  std::string generateTimerTaskName(int64_t timestamp) {
    // boost::uuids::random_generator's constructor is expensive (it opens
    // /dev/urandom to seed its underlying RNG) and the generator itself is
    // not thread-safe. A function-local static thread_local instance gives
    // each thread its own generator, constructed lazily once.
    static thread_local boost::uuids::random_generator generator;
    boost::uuids::uuid uuid = generator();
    return "proc_time_task_" + std::to_string(timestamp) + "-" +
        to_string(uuid);
  }

 protected:
  std::mutex registryMutex_;
  std::set<std::string> registry_;
};

// Concrete scheduler backed by a folly::FunctionScheduler running tasks on a
// background thread when the wall-clock deadline is reached.
class SystemProcessingTimeScheduler : public ProcessingTimeScheduler {
 public:
  SystemProcessingTimeScheduler() : ProcessingTimeScheduler() {
    executor_ = std::make_unique<folly::FunctionScheduler>();
    executor_->start();
  }

  std::optional<std::string> registerTimer(
      int64_t timestamp,
      ProcessingTimerTask task) override {
    if (timestamp > getCurrentProcessingTime()) {
      return registerTimerAsync(timestamp, std::move(task));
    }
    {
      std::lock_guard<std::mutex> lock(registryMutex_);
      if (closed_) {
        return std::nullopt;
      }
    }
    auto taskName = generateTimerTaskName(timestamp);
    task();
    return taskName;
  }

  std::optional<std::string> registerTimerAsync(
      int64_t timestamp,
      ProcessingTimerTask task) override {
    const auto now = getCurrentProcessingTime();
    const auto delay = timestamp > now ? timestamp - now : 0;
    auto taskName = generateTimerTaskName(timestamp);
    std::lock_guard<std::mutex> lock(registryMutex_);
    if (closed_) {
      return std::nullopt;
    }
    executor_->addFunctionOnce(
        std::move(task), taskName, std::chrono::milliseconds(delay));
    registry_.emplace(taskName);
    return taskName;
  }

  void cancel(const std::string& task) override {
    std::lock_guard<std::mutex> lock(registryMutex_);
    if (!closed_ && registry_.erase(task)) {
      executor_->cancelFunction(task);
    }
  }

  void close() override {
    {
      std::lock_guard<std::mutex> lock(registryMutex_);
      if (closed_) {
        return;
      }
      closed_ = true;
      registry_.clear();
    }
    // A running callback may need the registry lock before it can exit.
    executor_->shutdown();
  }

 private:
  std::unique_ptr<folly::FunctionScheduler> executor_;
  bool closed_{false};
};

} // namespace facebook::velox::stateful
