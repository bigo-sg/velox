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
#include "velox/experimental/stateful/StatefulTask.h"

#include <folly/init/Init.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/core/PlanFragment.h"
#include "velox/core/PlanNode.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/experimental/stateful/StatefulPlanNode.h"
#include "velox/experimental/stateful/StreamElement.h"

namespace facebook::velox::stateful::test {
namespace {

class StatefulTaskTest : public exec::test::OperatorTestBase {
 protected:
  void SetUp() override {
    OperatorTestBase::SetUp();
    executor_ = std::make_shared<folly::CPUThreadPoolExecutor>(1);
  }

  void TearDown() override {
    executor_.reset();
    OperatorTestBase::TearDown();
  }

  std::shared_ptr<StatefulTask> newTask() {
    core::PlanFragment planFragment;
    planFragment.planNode = std::make_shared<StatefulPlanNode>(
        std::make_shared<core::ValuesNode>(
            core::PlanNodeId{"values"},
            std::vector<RowVectorPtr>{
                makeRowVector({makeFlatVector<int64_t>({1, 2, 3})})}),
        std::vector<core::PlanNodePtr>{});
    auto task = StatefulTask::create(
        "StatefulTaskTest_task",
        std::move(planFragment),
        core::QueryCtx::create(executor_.get()));
    task->init();
    return task;
  }

  std::shared_ptr<folly::CPUThreadPoolExecutor> executor_;
};

TEST_F(StatefulTaskTest, finishRejectsUnconsumedOutputs) {
  auto task = newTask();
  task->addOutput(std::make_shared<Watermark>("values", 1));
  VELOX_ASSERT_THROW(task->finish(), "Outputs have 1 not been consumed");
  task->teardown();
}

TEST_F(StatefulTaskTest, teardownReleasesTaskWithUnconsumedOutputs) {
  auto task = newTask();
  task->addOutput(std::make_shared<Watermark>("values", 1));
  task->addOutput(std::make_shared<Watermark>("values", 2));
  std::weak_ptr<StatefulTask> observer = task;
  task->teardown();
  EXPECT_EQ(task->state(), exec::TaskState::kFinished);
  task.reset();
  EXPECT_TRUE(observer.expired());
}

} // namespace
} // namespace facebook::velox::stateful::test

int main(int argc, char* argv[]) {
  testing::InitGoogleTest(&argc, argv);
  folly::Init init(&argc, &argv, false);
  gflags::ParseCommandLineFlags(&argc, &argv, true);
  return RUN_ALL_TESTS();
}
