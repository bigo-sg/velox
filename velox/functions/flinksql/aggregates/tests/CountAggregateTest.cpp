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
#include "velox/functions/flinksql/aggregates/CountAggregate.h"

#include <gtest/gtest.h>

#include <vector>

#include "velox/common/base/BitUtil.h"
#include "velox/core/QueryConfig.h"
#include "velox/exec/Aggregate.h"
#include "velox/exec/RowContainer.h"
#include "velox/experimental/stateful/agg/RetractableAggregate.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/SelectivityVector.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::aggregate::flinksql::test {
namespace {

class CountAggregateTest : public ::testing::Test,
                           public facebook::velox::test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance({});
    registerCountAggregate("", true, true);
  }

  class Driver {
   public:
    explicit Driver(std::vector<TypePtr> argTypes, memory::MemoryPool* pool)
        : fn_(exec::Aggregate::create(
              "count",
              core::AggregationNode::Step::kSingle,
              argTypes,
              BIGINT(),
              core::QueryConfig({}))),
          allocator_(pool),
          argTypes_(std::move(argTypes)) {
      fn_->setAllocator(&allocator_);
      const int32_t rowSizeOffset = bits::nbytes(1);
      int32_t offset = rowSizeOffset + sizeof(uint32_t);
      offset = bits::roundUp(offset, fn_->accumulatorAlignmentSize());
      fn_->setOffsets(
          offset,
          exec::RowContainer::nullByte(0),
          exec::RowContainer::nullMask(0),
          exec::RowContainer::initializedByte(0),
          exec::RowContainer::initializedMask(0),
          rowSizeOffset);
      row_.resize(offset + fn_->accumulatorFixedWidthSize());
      std::vector<char*> groups{row_.data()};
      const std::vector<vector_size_t> indices{0};
      fn_->initializeNewGroups(groups.data(), indices);
    }

    int64_t value() {
      auto result = BaseVector::create(BIGINT(), 1, allocator_.pool());
      std::vector<char*> groups{row_.data()};
      fn_->extractValues(groups.data(), 1, &result);
      EXPECT_FALSE(result->isNullAt(0));
      return result->as<FlatVector<int64_t>>()->valueAt(0);
    }

    void addStar(int32_t rows) {
      run(rows, {}, false, false);
    }

    void retractStar(int32_t rows) {
      run(rows, {}, true, false);
    }

    void add(const VectorPtr& arg) {
      run(arg->size(), {arg}, false, false);
    }

    void retract(const VectorPtr& arg) {
      run(arg->size(), {arg}, true, false);
    }

    void addSingleGroup(int32_t rows, const std::vector<VectorPtr>& args) {
      fn_->addSingleGroupRawInput(
          row_.data(), SelectivityVector(rows), args, false);
    }

    VectorPtr extractIntermediate() {
      auto result = BaseVector::create(
          exec::Aggregate::intermediateType("count", argTypes_),
          1,
          allocator_.pool());
      std::vector<char*> groups{row_.data()};
      fn_->extractAccumulators(groups.data(), 1, &result);
      return result;
    }

    void addIntermediate(
        const VectorPtr& intermediate,
        bool singleGroup = false) {
      const SelectivityVector rows(1);
      if (singleGroup) {
        fn_->addSingleGroupIntermediateResults(
            row_.data(), rows, {intermediate}, false);
      } else {
        std::vector<char*> groups{row_.data()};
        fn_->addIntermediateResults(groups.data(), rows, {intermediate}, false);
      }
    }

   private:
    void run(
        int32_t numRows,
        const std::vector<VectorPtr>& args,
        bool retract,
        bool singleGroup) {
      if (singleGroup) {
        fn_->addSingleGroupRawInput(
            row_.data(), SelectivityVector(numRows), args, false);
        return;
      }
      const SelectivityVector rows(numRows);
      std::vector<char*> groups(numRows, row_.data());
      if (retract) {
        auto* retractable =
            dynamic_cast<stateful::RetractableAggregate*>(fn_.get());
        VELOX_CHECK_NOT_NULL(retractable);
        retractable->retractRawInput(groups.data(), rows, args, false);
      } else {
        fn_->addRawInput(groups.data(), rows, args, false);
      }
    }

    std::unique_ptr<exec::Aggregate> fn_;
    HashStringAllocator allocator_;
    std::vector<char> row_;
    std::vector<TypePtr> argTypes_;
  };
};

TEST_F(CountAggregateTest, countStarNullArgumentsAndEmptyInput) {
  Driver driver({}, pool());
  EXPECT_EQ(0, driver.value());
  driver.addStar(3);
  EXPECT_EQ(3, driver.value());
  driver.addStar(0);
  EXPECT_EQ(3, driver.value());

  Driver nullable({BIGINT()}, pool());
  nullable.add(makeNullableFlatVector<int64_t>({1, std::nullopt, 2}));
  EXPECT_EQ(2, nullable.value());
  nullable.retract(makeNullableFlatVector<int64_t>({std::nullopt}));
  EXPECT_EQ(2, nullable.value());
}

TEST_F(CountAggregateTest, retractToZeroAndOverRetract) {
  Driver driver({}, pool());
  driver.addStar(2);
  driver.retractStar(1);
  EXPECT_EQ(1, driver.value());
  driver.retractStar(1);
  EXPECT_EQ(0, driver.value());
  driver.retractStar(5);
  EXPECT_EQ(-5, driver.value());
  driver.addStar(3);
  EXPECT_EQ(-2, driver.value());
}

TEST_F(CountAggregateTest, intermediateRoundTripPreservesNegativeCount) {
  Driver source({}, pool());
  source.addStar(2);
  source.retractStar(5);
  ASSERT_EQ(-3, source.value());

  Driver restored({}, pool());
  restored.addIntermediate(source.extractIntermediate());
  EXPECT_EQ(-3, restored.value());
  restored.addStar(3);
  EXPECT_EQ(0, restored.value());

  Driver singleGroup({}, pool());
  singleGroup.addIntermediate(source.extractIntermediate(), true);
  EXPECT_EQ(-3, singleGroup.value());

  auto nullIntermediate = BaseVector::create(BIGINT(), 1, pool());
  nullIntermediate->setNull(0, true);
  restored.addIntermediate(nullIntermediate);
  EXPECT_EQ(0, restored.value());
}

TEST_F(CountAggregateTest, singleGroupRawAndIntermediatePaths) {
  Driver driver({}, pool());
  driver.addSingleGroup(3, {});
  EXPECT_EQ(3, driver.value());
  driver.addSingleGroup(
      4, {makeNullableFlatVector<int64_t>({1, std::nullopt, 2, std::nullopt})});
  EXPECT_EQ(5, driver.value());

  Driver other({}, pool());
  other.addStar(2);
  driver.addIntermediate(other.extractIntermediate(), true);
  EXPECT_EQ(7, driver.value());
  driver.retractStar(7);
  EXPECT_EQ(0, driver.value());
}

} // namespace
} // namespace facebook::velox::aggregate::flinksql::test
