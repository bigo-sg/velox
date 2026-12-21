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
#include "velox/functions/flinksql/aggregates/SumAggregate.h"

#include <gtest/gtest.h>

#include <array>
#include <cmath>
#include <cstring>
#include <limits>
#include <optional>
#include <vector>

#include "velox/common/base/BitUtil.h"
#include "velox/core/QueryConfig.h"
#include "velox/exec/Aggregate.h"
#include "velox/exec/RowContainer.h"
#include "velox/experimental/stateful/agg/RetractableAggregate.h"
#include "velox/type/DecimalUtil.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/SelectivityVector.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::aggregate::flinksql::test {
namespace {

class SumAggregateTest : public ::testing::Test,
                         public facebook::velox::test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance({});
    registerSumAggregate("", true, true);
  }

  class Driver {
   public:
    Driver(
        std::vector<TypePtr> argTypes,
        const TypePtr& resultType,
        memory::MemoryPool* pool)
        : fn_(exec::Aggregate::create(
              "sum",
              core::AggregationNode::Step::kSingle,
              argTypes,
              resultType,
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

    void add(const VectorPtr& arg) {
      run(arg, false);
    }

    void retract(const VectorPtr& arg) {
      run(arg, true);
    }

    bool supportsSpill() const {
      return fn_->supportsSpill();
    }

    void addSingleGroup(const VectorPtr& arg) {
      fn_->addSingleGroupRawInput(
          row_.data(), SelectivityVector(arg->size()), {arg}, false);
    }

    template <typename TResult>
    std::optional<TResult> value() {
      auto result = BaseVector::create(fn_->resultType(), 1, allocator_.pool());
      std::vector<char*> groups{row_.data()};
      fn_->extractValues(groups.data(), 1, &result);
      if (result->isNullAt(0)) {
        return std::nullopt;
      }
      return result->as<FlatVector<TResult>>()->valueAt(0);
    }

    VectorPtr extractIntermediate() {
      auto result = BaseVector::create(
          exec::Aggregate::intermediateType("sum", argTypes_),
          1,
          allocator_.pool());
      std::vector<char*> groups{row_.data()};
      fn_->extractAccumulators(groups.data(), 1, &result);
      return result;
    }

    void addIntermediate(
        const VectorPtr& intermediate,
        bool singleGroup = false) {
      std::vector<char*> groups{row_.data()};
      if (singleGroup) {
        fn_->addSingleGroupIntermediateResults(
            row_.data(), SelectivityVector(1), {intermediate}, false);
      } else {
        fn_->addIntermediateResults(
            groups.data(), SelectivityVector(1), {intermediate}, false);
      }
    }

   private:
    void run(const VectorPtr& arg, bool retract) {
      std::vector<VectorPtr> args{arg};
      const SelectivityVector rows(arg->size());
      std::vector<char*> groups(arg->size(), row_.data());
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

  template <typename T>
  void assertPositiveZero(Driver& driver) {
    const auto actual = driver.value<T>();
    ASSERT_TRUE(actual.has_value());
    EXPECT_EQ(T{0}, actual.value());
    EXPECT_FALSE(std::signbit(actual.value()));

    std::array<unsigned char, sizeof(T)> bits{};
    std::memcpy(bits.data(), &actual.value(), sizeof(T));
    const std::array<unsigned char, sizeof(T)> positiveZeroBits{};
    EXPECT_EQ(positiveZeroBits, bits);
  }

  template <typename T>
  void testFreshRetractPositiveZero(const TypePtr& type) {
    Driver source({type}, type, pool());
    source.retract(makeNullableFlatVector<T>({T{0}}));
    assertPositiveZero<T>(source);

    Driver restored({type}, type, pool());
    restored.addIntermediate(source.extractIntermediate());
    assertPositiveZero<T>(restored);

    Driver singleGroupRestored({type}, type, pool());
    singleGroupRestored.addIntermediate(source.extractIntermediate(), true);
    assertPositiveZero<T>(singleGroupRestored);
  }

  template <typename T>
  void testIntegralWrap(const TypePtr& type) {
    const auto max = std::numeric_limits<T>::max();
    const auto min = std::numeric_limits<T>::min();
    Driver driver({type}, type, pool());
    driver.add(makeNullableFlatVector<T>({max}));
    driver.add(makeNullableFlatVector<T>({1}));
    EXPECT_EQ(min, driver.value<T>());
    driver.retract(makeNullableFlatVector<T>({1}));
    EXPECT_EQ(max, driver.value<T>());

    // Retraction into a new group is 0 - value at the same narrow width.
    Driver fresh({type}, type, pool());
    fresh.retract(makeNullableFlatVector<T>({min}));
    EXPECT_EQ(min, fresh.value<T>());
  }
};

TEST_F(SumAggregateTest, integralTypesWrapOnAccumulateAndRetract) {
  testIntegralWrap<int8_t>(TINYINT());
  testIntegralWrap<int16_t>(SMALLINT());
  testIntegralWrap<int32_t>(INTEGER());
  testIntegralWrap<int64_t>(BIGINT());
}

TEST_F(SumAggregateTest, freshFloatingRetractPreservesPositiveZero) {
  testFreshRetractPositiveZero<float>(REAL());
  testFreshRetractPositiveZero<double>(DOUBLE());
}

// Only an integral sum can go through its intermediate rows: REAL, DOUBLE
// and DECIMAL sums depend on the order of their rows.
TEST_F(SumAggregateTest, spillCapabilityIsLimitedToIntegralSums) {
  Driver integer({INTEGER()}, INTEGER(), pool());
  Driver real({REAL()}, REAL(), pool());
  Driver doublePrecision({DOUBLE()}, DOUBLE(), pool());
  EXPECT_TRUE(integer.supportsSpill());
  EXPECT_FALSE(real.supportsSpill());
  EXPECT_FALSE(doublePrecision.supportsSpill());

  Driver shortDecimal({DECIMAL(10, 2)}, DECIMAL(38, 2), pool());
  Driver longDecimal({DECIMAL(38, 0)}, DECIMAL(38, 0), pool());
  EXPECT_FALSE(shortDecimal.supportsSpill());
  EXPECT_FALSE(longDecimal.supportsSpill());
}

TEST_F(SumAggregateTest, nullsZeroCountAndOverRetraction) {
  Driver driver({BIGINT()}, BIGINT(), pool());
  driver.add(makeNullableFlatVector<int64_t>({10, std::nullopt}));
  EXPECT_EQ(10, driver.value<int64_t>());
  driver.retract(makeNullableFlatVector<int64_t>({std::nullopt}));
  EXPECT_EQ(10, driver.value<int64_t>());

  driver.retract(makeNullableFlatVector<int64_t>({10}));
  EXPECT_EQ(std::nullopt, driver.value<int64_t>());
  driver.retract(makeNullableFlatVector<int64_t>({3}));
  EXPECT_EQ(-3, driver.value<int64_t>());
  driver.add(makeNullableFlatVector<int64_t>({3}));
  EXPECT_EQ(std::nullopt, driver.value<int64_t>());
  driver.add(makeNullableFlatVector<int64_t>({3}));
  EXPECT_EQ(3, driver.value<int64_t>());
}

TEST_F(SumAggregateTest, intermediateRoundTripPreservesSignedCount) {
  Driver source({BIGINT()}, BIGINT(), pool());
  source.add(makeNullableFlatVector<int64_t>({10}));
  source.retract(makeNullableFlatVector<int64_t>({10}));
  source.retract(makeNullableFlatVector<int64_t>({3}));
  ASSERT_EQ(-3, source.value<int64_t>());

  Driver restored({BIGINT()}, BIGINT(), pool());
  restored.addIntermediate(source.extractIntermediate());
  EXPECT_EQ(-3, restored.value<int64_t>());
  restored.add(makeNullableFlatVector<int64_t>({3}));
  EXPECT_EQ(std::nullopt, restored.value<int64_t>());
  restored.add(makeNullableFlatVector<int64_t>({3}));
  EXPECT_EQ(3, restored.value<int64_t>());

  Driver singleGroupRestore({BIGINT()}, BIGINT(), pool());
  singleGroupRestore.addIntermediate(source.extractIntermediate(), true);
  EXPECT_EQ(-3, singleGroupRestore.value<int64_t>());
}

TEST_F(SumAggregateTest, realUsesFloatArithmeticForEveryInput) {
  constexpr float kValue = 0.1F;
  constexpr int kRows = 10;
  float expected = 0;
  for (int i = 0; i < kRows; ++i) {
    expected += kValue;
  }

  Driver driver({REAL()}, REAL(), pool());
  driver.addSingleGroup(makeConstant<float>(kValue, kRows));
  EXPECT_FLOAT_EQ(expected, driver.value<float>().value());

  for (int i = 0; i < 4; ++i) {
    expected -= kValue;
  }
  driver.retract(makeConstant<float>(kValue, 4));
  EXPECT_FLOAT_EQ(expected, driver.value<float>().value());
}

TEST_F(SumAggregateTest, doubleRetractAndSpecialValues) {
  Driver driver({DOUBLE()}, DOUBLE(), pool());
  driver.add(makeNullableFlatVector<double>({1.5, 2.5}));
  EXPECT_DOUBLE_EQ(4.0, driver.value<double>().value());
  driver.retract(makeNullableFlatVector<double>({2.5}));
  EXPECT_DOUBLE_EQ(1.5, driver.value<double>().value());
  driver.retract(makeNullableFlatVector<double>({1.5}));
  EXPECT_EQ(std::nullopt, driver.value<double>());

  const auto infinity = std::numeric_limits<double>::infinity();
  driver.add(makeNullableFlatVector<double>({infinity, -infinity}));
  EXPECT_TRUE(std::isnan(driver.value<double>().value()));
}

TEST_F(SumAggregateTest, shortAndLongDecimalRetract) {
  Driver shortDecimal({DECIMAL(10, 2)}, DECIMAL(38, 2), pool());
  shortDecimal.add(makeNullableFlatVector<int64_t>({100, 200}, DECIMAL(10, 2)));
  EXPECT_EQ(static_cast<int128_t>(300), shortDecimal.value<int128_t>());
  shortDecimal.retract(makeNullableFlatVector<int64_t>({100}, DECIMAL(10, 2)));
  EXPECT_EQ(static_cast<int128_t>(200), shortDecimal.value<int128_t>());
  shortDecimal.retract(makeNullableFlatVector<int64_t>({200}, DECIMAL(10, 2)));
  EXPECT_EQ(std::nullopt, shortDecimal.value<int128_t>());
  shortDecimal.retract(makeNullableFlatVector<int64_t>({50}, DECIMAL(10, 2)));
  EXPECT_EQ(static_cast<int128_t>(-50), shortDecimal.value<int128_t>());

  Driver longDecimal({DECIMAL(23, 4)}, DECIMAL(38, 4), pool());
  longDecimal.add(makeNullableFlatVector<int128_t>(
      {HugeInt::build(0, 10000), HugeInt::build(0, 25000)}, DECIMAL(23, 4)));
  EXPECT_EQ(static_cast<int128_t>(35000), longDecimal.value<int128_t>());
  longDecimal.retract(makeNullableFlatVector<int128_t>(
      {HugeInt::build(0, 10000)}, DECIMAL(23, 4)));
  EXPECT_EQ(static_cast<int128_t>(25000), longDecimal.value<int128_t>());
}

TEST_F(SumAggregateTest, decimalOverflowIsNullAndNextInputReplacesSum) {
  const auto type = DECIMAL(38, 0);
  const auto max = DecimalUtil::kLongDecimalMax;
  Driver driver({type}, type, pool());
  driver.add(makeNullableFlatVector<int128_t>({max, 1}, type));
  EXPECT_EQ(std::nullopt, driver.value<int128_t>());

  auto intermediate = driver.extractIntermediate();
  Driver restored({type}, type, pool());
  restored.addIntermediate(intermediate);
  EXPECT_EQ(std::nullopt, restored.value<int128_t>());

  // Flink's next accumulate uses isNull(sum) ? operand : sum + operand.
  driver.add(makeNullableFlatVector<int128_t>({7}, type));
  EXPECT_EQ(static_cast<int128_t>(7), driver.value<int128_t>());
  driver.retract(makeNullableFlatVector<int128_t>({7}, type));
  EXPECT_EQ(static_cast<int128_t>(0), driver.value<int128_t>());

  restored.add(makeNullableFlatVector<int128_t>({7}, type));
  EXPECT_EQ(static_cast<int128_t>(7), restored.value<int128_t>());

  // Exercise carries beyond the native int128 representation in both
  // directions, not only values just outside DECIMAL(38).
  Driver positiveCarry({type}, type, pool());
  positiveCarry.add(makeNullableFlatVector<int128_t>({max, max}, type));
  EXPECT_EQ(std::nullopt, positiveCarry.value<int128_t>());
  positiveCarry.add(makeNullableFlatVector<int128_t>({7}, type));
  EXPECT_EQ(static_cast<int128_t>(7), positiveCarry.value<int128_t>());

  Driver negativeCarry({type}, type, pool());
  negativeCarry.add(makeNullableFlatVector<int128_t>(
      {DecimalUtil::kLongDecimalMin, DecimalUtil::kLongDecimalMin}, type));
  EXPECT_EQ(std::nullopt, negativeCarry.value<int128_t>());
  negativeCarry.add(makeNullableFlatVector<int128_t>({-7}, type));
  EXPECT_EQ(static_cast<int128_t>(-7), negativeCarry.value<int128_t>());
}

TEST_F(SumAggregateTest, decimalOverflowHistorySurvivesIntermediateRoundTrip) {
  const auto type = DECIMAL(38, 0);
  Driver source({type}, type, pool());
  source.add(
      makeNullableFlatVector<int128_t>({DecimalUtil::kLongDecimalMax}, type));
  source.add(makeNullableFlatVector<int128_t>({1, -1}, type));
  ASSERT_EQ(static_cast<int128_t>(-1), source.value<int128_t>());

  Driver restored({type}, type, pool());
  restored.addIntermediate(source.extractIntermediate());
  EXPECT_EQ(static_cast<int128_t>(-1), restored.value<int128_t>());

  Driver singleGroupRestored({type}, type, pool());
  singleGroupRestored.addIntermediate(source.extractIntermediate(), true);
  EXPECT_EQ(static_cast<int128_t>(-1), singleGroupRestored.value<int128_t>());
}

TEST_F(SumAggregateTest, decimalMergeIgnoresNullSumButAddsCount) {
  const auto type = DECIMAL(38, 0);
  Driver source({type}, type, pool());
  source.add(makeNullableFlatVector<int128_t>(
      {DecimalUtil::kLongDecimalMax, 1}, type));
  ASSERT_EQ(std::nullopt, source.value<int128_t>());

  Driver target({type}, type, pool());
  target.add(makeNullableFlatVector<int128_t>({5}, type));
  target.addIntermediate(source.extractIntermediate());
  EXPECT_EQ(static_cast<int128_t>(5), target.value<int128_t>());

  // A null-sum state restored into a fresh aggregate remains null.
  Driver fresh({type}, type, pool());
  fresh.addIntermediate(source.extractIntermediate(), true);
  EXPECT_EQ(std::nullopt, fresh.value<int128_t>());
  fresh.add(makeNullableFlatVector<int128_t>({8}, type));
  EXPECT_EQ(static_cast<int128_t>(8), fresh.value<int128_t>());
}

} // namespace
} // namespace facebook::velox::aggregate::flinksql::test
