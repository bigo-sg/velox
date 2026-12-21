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
#include "velox/functions/flinksql/aggregates/AverageAggregate.h"

#include <gtest/gtest.h>

#include <cmath>
#include <cstring>
#include <optional>
#include <vector>

#include "velox/common/base/BitUtil.h"
#include "velox/core/QueryConfig.h"
#include "velox/exec/Aggregate.h"
#include "velox/exec/RowContainer.h"
#include "velox/experimental/stateful/agg/RetractableAggregate.h"
#include "velox/type/DecimalUtil.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/SelectivityVector.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::aggregate::flinksql::test {
namespace {

class AverageAggregateTest : public ::testing::Test,
                             public facebook::velox::test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance({});
    registerAverageAggregate("", true, true);
  }

  // Drives one single-group accumulator directly - the way the group
  // aggregation operator drives aggregate functions outside the plan path -
  // so retraction can be exercised without a retract-aware plan.
  class Driver {
   public:
    Driver(
        std::vector<TypePtr> argTypes,
        const TypePtr& resultType,
        memory::MemoryPool* pool,
        core::AggregationNode::Step step = core::AggregationNode::Step::kSingle)
        : fn_(exec::Aggregate::create(
              "avg",
              step,
              argTypes,
              resultType,
              queryConfig())),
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
      run(arg->size(), arg, /*retract=*/false);
    }

    void addSingleGroup(const VectorPtr& arg) {
      fn_->addSingleGroupRawInput(
          row_.data(),
          SelectivityVector(arg->size()),
          {arg},
          /*mayPushdown=*/false);
    }

    void retract(const VectorPtr& arg) {
      run(arg->size(), arg, /*retract=*/true);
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
      return extractIntermediate(
          exec::Aggregate::intermediateType("avg", argTypes_));
    }

    VectorPtr extractIntermediate(const TypePtr& intermediateType) {
      auto result = BaseVector::create(intermediateType, 1, allocator_.pool());
      std::vector<char*> groups{row_.data()};
      fn_->extractAccumulators(groups.data(), 1, &result);
      return result;
    }

    void addIntermediate(const VectorPtr& intermediate) {
      std::vector<char*> groups{row_.data()};
      fn_->addIntermediateResults(
          groups.data(), SelectivityVector(1), {intermediate}, false);
    }

   private:
    static core::QueryConfig queryConfig() {
      return core::QueryConfig({});
    }

    void run(int32_t numRows, const VectorPtr& arg, bool retract) {
      std::vector<VectorPtr> args{arg};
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

    // The aggregate must outlive the allocator feeding it.
    std::unique_ptr<exec::Aggregate> fn_;
    HashStringAllocator allocator_;
    std::vector<char> row_;
    std::vector<TypePtr> argTypes_;
  };

  template <typename T>
  void verifySingleGroupFloatingPointAddsRows() {
    const auto type = CppToType<T>::create();
    {
      Driver driver({type}, type, pool());
      const T initial = static_cast<T>(1e16);
      const T value = static_cast<T>(1.0);
      driver.addSingleGroup(makeFlatVector<T>(std::vector<T>{initial}));
      driver.addSingleGroup(makeConstant<T>(value, 2));
      double expectedSum = initial;
      for (int i = 0; i < 2; ++i) {
        expectedSum += value;
      }
      auto intermediate = driver.extractIntermediate();
      EXPECT_EQ(
          expectedSum,
          intermediate->as<RowVector>()
              ->childAt(0)
              ->asFlatVector<double>()
              ->valueAt(0));
      EXPECT_EQ(static_cast<T>(expectedSum / 3), driver.value<T>());
    }

    for (bool dictionary : {false, true}) {
      Driver driver({type}, type, pool());
      driver.addSingleGroup(makeFlatVector<T>(std::vector<T>{static_cast<T>(1e16)}));
      VectorPtr batch =
          makeFlatVector<T>(std::vector<T>{static_cast<T>(-1e16), static_cast<T>(1.0)});
      if (dictionary) {
        batch = wrapInDictionary(makeIndices({0, 1}), 2, batch);
      }
      driver.addSingleGroup(batch);
      // Per-row addition produces (1e16 - 1e16) + 1 = 1. A separate
      // batch subtotal rounds (-1e16 + 1) back to -1e16 and produces 0.
      EXPECT_EQ(static_cast<T>(1.0 / 3.0), driver.value<T>());
    }
  }

  // A constant batch must leave the same bits as the same rows given as a
  // flat vector, whether or not the constant allows its additions to be
  // computed as one multiplication.
  template <typename T>
  void verifySingleGroupConstantMatchesFlat(T value, int32_t numRows) {
    const auto type = CppToType<T>::create();
    Driver fromConstant({type}, type, pool());
    Driver fromFlat({type}, type, pool());
    fromConstant.addSingleGroup(makeConstant<T>(value, numRows));
    fromFlat.addSingleGroup(makeFlatVector<T>(std::vector<T>(numRows, value)));
    const auto constantIntermediate = fromConstant.extractIntermediate();
    const auto flatIntermediate = fromFlat.extractIntermediate();
    const double constantSum = constantIntermediate->as<RowVector>()
                                   ->childAt(0)
                                   ->asFlatVector<double>()
                                   ->valueAt(0);
    const double flatSum = flatIntermediate->as<RowVector>()
                               ->childAt(0)
                               ->asFlatVector<double>()
                               ->valueAt(0);
    EXPECT_EQ(0, memcmp(&constantSum, &flatSum, sizeof(double)));
    EXPECT_EQ(
        flatIntermediate->as<RowVector>()->childAt(1)->toString(0),
        constantIntermediate->as<RowVector>()->childAt(1)->toString(0));
    EXPECT_EQ(fromFlat.value<T>(), fromConstant.value<T>());
  }
};

TEST_F(AverageAggregateTest, integralTruncatingDivisionAndRetract) {
  Driver driver({BIGINT()}, BIGINT(), pool());
  driver.add(makeNullableFlatVector<int64_t>({10, 7, 2}));
  EXPECT_EQ(6, driver.value<int64_t>()); // 19 / 3 truncates.
  driver.retract(makeNullableFlatVector<int64_t>({7}));
  EXPECT_EQ(6, driver.value<int64_t>()); // 12 / 2.
  driver.retract(makeNullableFlatVector<int64_t>({2}));
  EXPECT_EQ(10, driver.value<int64_t>()); // 10 / 1.
}

TEST_F(AverageAggregateTest, retractToZeroReadsNull) {
  Driver driver({BIGINT()}, BIGINT(), pool());
  driver.add(makeNullableFlatVector<int64_t>({10}));
  ASSERT_EQ(10, driver.value<int64_t>());
  driver.retract(makeNullableFlatVector<int64_t>({10}));
  // The value follows the count alone: zero count is an empty aggregate.
  EXPECT_EQ(std::nullopt, driver.value<int64_t>());
  // The group comes back on the next input.
  driver.add(makeNullableFlatVector<int64_t>({5}));
  EXPECT_EQ(5, driver.value<int64_t>());
}

TEST_F(AverageAggregateTest, integralNullsSkipBothDirections) {
  Driver driver({BIGINT()}, BIGINT(), pool());
  driver.add(makeNullableFlatVector<int64_t>({1, std::nullopt, 2}));
  EXPECT_EQ(1, driver.value<int64_t>()); // 3 / 2 truncates.
  driver.retract(makeNullableFlatVector<int64_t>({std::nullopt, 2}));
  EXPECT_EQ(1, driver.value<int64_t>()); // 1 / 1.
  driver.retract(makeNullableFlatVector<int64_t>({std::nullopt, std::nullopt}));
  EXPECT_EQ(1, driver.value<int64_t>());
}

TEST_F(AverageAggregateTest, integralSumWrapsAroundBothDirections) {
  Driver driver({BIGINT()}, BIGINT(), pool());
  const int64_t kMax = std::numeric_limits<int64_t>::max();
  driver.add(makeNullableFlatVector<int64_t>({kMax}));
  driver.add(makeNullableFlatVector<int64_t>({1}));
  // The sum wraps like Java's long addition: kMax + 1 = -2^63.
  EXPECT_EQ(-4611686018427387904, driver.value<int64_t>()); // -2^63 / 2.
  // Retraction wraps back: subtracting 1 restores kMax.
  driver.retract(makeNullableFlatVector<int64_t>({1}));
  EXPECT_EQ(kMax, driver.value<int64_t>());
}

TEST_F(AverageAggregateTest, int64MinDividedByMinusOneWrapsAcrossMerge) {
  const int64_t kMin = std::numeric_limits<int64_t>::min();
  Driver source({BIGINT()}, BIGINT(), pool());
  // A first non-null retract must clear the fresh group's null flag. It also
  // creates sum = INT64_MIN and count = -1 without any prior accumulation.
  source.retract(makeNullableFlatVector<int64_t>({kMin}));
  EXPECT_EQ(kMin, source.value<int64_t>());

  auto intermediate = source.extractIntermediate();
  ASSERT_FALSE(intermediate->isNullAt(0));
  const auto intermediateType = ROW({BIGINT(), BIGINT()});
  Driver restored(
      {intermediateType},
      BIGINT(),
      pool(),
      core::AggregationNode::Step::kFinal);
  restored.addIntermediate(intermediate);
  // Java long division wraps this one overflowing quotient back to INT64_MIN.
  EXPECT_EQ(kMin, restored.value<int64_t>());
  EXPECT_FALSE(restored.extractIntermediate(intermediateType)->isNullAt(0));
}

TEST_F(AverageAggregateTest, overRetractKeepsNegativeCount) {
  Driver driver({BIGINT()}, BIGINT(), pool());
  driver.add(makeNullableFlatVector<int64_t>({10}));
  driver.retract(makeNullableFlatVector<int64_t>({10}));
  ASSERT_EQ(std::nullopt, driver.value<int64_t>());
  // Retraction does not stop at zero: the group keeps sum -3, count -1, and
  // the division of the negatives reads back the input, matching Flink,
  // which does not guard the running values.
  driver.retract(makeNullableFlatVector<int64_t>({3}));
  EXPECT_EQ(3, driver.value<int64_t>()); // -3 / -1.
  // Climbing back: -1 + 1 = 0 reads null, another input reads live again.
  driver.add(makeNullableFlatVector<int64_t>({3}));
  EXPECT_EQ(std::nullopt, driver.value<int64_t>());
  driver.add(makeNullableFlatVector<int64_t>({3}));
  EXPECT_EQ(3, driver.value<int64_t>());
}

TEST_F(AverageAggregateTest, intermediateRoundTripCarriesNegativeState) {
  Driver source({BIGINT()}, BIGINT(), pool());
  source.add(makeNullableFlatVector<int64_t>({10}));
  source.retract(makeNullableFlatVector<int64_t>({10}));
  source.retract(makeNullableFlatVector<int64_t>({3}));
  ASSERT_EQ(3, source.value<int64_t>()); // sum -3, count -1.

  // The intermediate carries the negative state, and re-merging it into a
  // fresh accumulator reproduces it - the arithmetic a state restore runs.
  Driver restored({BIGINT()}, BIGINT(), pool());
  restored.addIntermediate(source.extractIntermediate());
  EXPECT_EQ(3, restored.value<int64_t>());
  restored.add(makeNullableFlatVector<int64_t>({3}));
  EXPECT_EQ(std::nullopt, restored.value<int64_t>());
  restored.add(makeNullableFlatVector<int64_t>({3}));
  EXPECT_EQ(3, restored.value<int64_t>());
}

TEST_F(AverageAggregateTest, doubleAverageRetract) {
  Driver driver({DOUBLE()}, DOUBLE(), pool());
  driver.add(makeNullableFlatVector<double>({1.5, 2.5}));
  EXPECT_EQ(2.0, driver.value<double>());
  driver.retract(makeNullableFlatVector<double>({2.5}));
  EXPECT_EQ(1.5, driver.value<double>());
  driver.retract(makeNullableFlatVector<double>({1.5}));
  EXPECT_EQ(std::nullopt, driver.value<double>());
  driver.add(makeNullableFlatVector<double>({4.0}));
  EXPECT_EQ(4.0, driver.value<double>());
}

TEST_F(AverageAggregateTest, realAverageRoundsDoubleQuotient) {
  Driver driver({REAL()}, REAL(), pool());
  driver.add(makeNullableFlatVector<float>({1.0, 2.0}));
  EXPECT_EQ(1.5, driver.value<float>());
  driver.retract(makeNullableFlatVector<float>({2.0}));
  EXPECT_EQ(1.0, driver.value<float>());
}

TEST_F(AverageAggregateTest, singleGroupDoubleAddsEveryRawRow) {
  verifySingleGroupFloatingPointAddsRows<double>();
}

TEST_F(AverageAggregateTest, singleGroupRealAddsEveryRawRow) {
  verifySingleGroupFloatingPointAddsRows<float>();
}

TEST_F(AverageAggregateTest, singleGroupExactConstantMatchesFlatInput) {
  // 0.25 and 1.5 are multiples of a power of two, so adding them any number
  // of times is exact and the constant is applied as one multiplication.
  verifySingleGroupConstantMatchesFlat<double>(0.25, 4096);
  verifySingleGroupConstantMatchesFlat<float>(1.5, 4096);
}

TEST_F(AverageAggregateTest, singleGroupInexactConstantMatchesFlatInput) {
  // 0.1 is not a multiple of a power of two: the rows are added one by one.
  verifySingleGroupConstantMatchesFlat<double>(0.1, 4096);
  verifySingleGroupConstantMatchesFlat<float>(0.1, 4096);
}

TEST_F(AverageAggregateTest, singleGroupConstantNearOverflowMatchesFlatInput) {
  // 2^1023 followed by two rows of -2^1023 stays finite when added row by
  // row. Multiplying first would overflow, so the constant takes the row
  // path.
  const double top = std::ldexp(1.0, 1023);
  Driver fromConstant({DOUBLE()}, DOUBLE(), pool());
  Driver fromFlat({DOUBLE()}, DOUBLE(), pool());
  fromConstant.addSingleGroup(makeFlatVector<double>(std::vector<double>{top}));
  fromConstant.addSingleGroup(makeConstant<double>(-top, 2));
  fromFlat.addSingleGroup(makeFlatVector<double>(std::vector<double>{top}));
  fromFlat.addSingleGroup(
      makeFlatVector<double>(std::vector<double>{-top, -top}));
  ASSERT_TRUE(fromConstant.value<double>().has_value());
  EXPECT_EQ(fromFlat.value<double>(), fromConstant.value<double>());
  EXPECT_EQ(-top / 3, *fromConstant.value<double>());
}

TEST_F(AverageAggregateTest, shortDecimalRetract) {
  Driver driver({DECIMAL(10, 3)}, DECIMAL(38, 6), pool());
  driver.add(makeNullableFlatVector<int64_t>({12500, 7250}, DECIMAL(10, 3)));
  // 19.750 / 2 = 9.875: unscaled 9875 at the input scale, rescaled by 10^3
  // to the result scale of 6.
  EXPECT_EQ((int128_t)9875000, driver.value<int128_t>());
  driver.retract(makeNullableFlatVector<int64_t>({7250}, DECIMAL(10, 3)));
  EXPECT_EQ((int128_t)12500000, driver.value<int128_t>());
}

TEST_F(AverageAggregateTest, decimalFinalOverflowReadsNullRawAndNonRaw) {
  const auto inputType = DECIMAL(38, 0);
  const auto resultType = DECIMAL(38, 6);
  const auto intermediateType = ROW({VARBINARY(), inputType, resultType});
  // The first input overflows int128 during rescale. The second fits int128
  // after rescale (1.1e38) but exceeds the declared DECIMAL(38) precision.
  const int128_t kPrecisionOverflow = DecimalUtil::kPowersOfTen[31] * 11;
  for (const int128_t input :
       {DecimalUtil::kLongDecimalMax, kPrecisionOverflow}) {
    Driver source({inputType}, resultType, pool());
    source.add(makeNullableFlatVector<int128_t>({input}, inputType));
    EXPECT_EQ(std::nullopt, source.value<int128_t>());

    auto intermediate = source.extractIntermediate();
    ASSERT_FALSE(intermediate->isNullAt(0));
    Driver restored(
        {intermediateType},
        resultType,
        pool(),
        core::AggregationNode::Step::kFinal);
    restored.addIntermediate(intermediate);
    EXPECT_EQ(std::nullopt, restored.value<int128_t>());
  }
}

TEST_F(AverageAggregateTest, decimalSumOverflowIsPersistentAcrossMerge) {
  const auto type = DECIMAL(38, 8);
  const auto intermediateType = ROW({VARBINARY(), type, type});
  const int128_t kMax = DecimalUtil::kLongDecimalMax;
  Driver source({type}, type, pool());
  source.add(makeNullableFlatVector<int128_t>({kMax}, type));
  ASSERT_EQ(kMax, source.value<int128_t>());
  source.add(makeNullableFlatVector<int128_t>({kMax}, type));
  ASSERT_EQ(std::nullopt, source.value<int128_t>());

  // Invalid is a non-null serialized state, not a null intermediate row that
  // a later merge would skip.
  auto invalid = source.extractIntermediate();
  ASSERT_FALSE(invalid->isNullAt(0));
  source.retract(makeNullableFlatVector<int128_t>({kMax}, type));
  EXPECT_EQ(std::nullopt, source.value<int128_t>());
  source.add(makeNullableFlatVector<int128_t>({-kMax}, type));
  EXPECT_EQ(std::nullopt, source.value<int128_t>());

  Driver restored(
      {intermediateType}, type, pool(), core::AggregationNode::Step::kFinal);
  restored.addIntermediate(invalid);
  EXPECT_EQ(std::nullopt, restored.value<int128_t>());

  Driver validSource({type}, type, pool());
  validSource.add(makeNullableFlatVector<int128_t>({kMax}, type));
  auto valid = validSource.extractIntermediate();
  restored.addIntermediate(valid);
  EXPECT_EQ(std::nullopt, restored.value<int128_t>());

  Driver validTarget(
      {intermediateType}, type, pool(), core::AggregationNode::Step::kFinal);
  validTarget.addIntermediate(valid);
  ASSERT_EQ(kMax, validTarget.value<int128_t>());
  validTarget.addIntermediate(invalid);
  EXPECT_EQ(std::nullopt, validTarget.value<int128_t>());

  // Re-exporting a merged invalid state preserves it for another merge.
  auto reexported = restored.extractIntermediate(intermediateType);
  ASSERT_FALSE(reexported->isNullAt(0));
  Driver restoredAgain(
      {intermediateType}, type, pool(), core::AggregationNode::Step::kFinal);
  restoredAgain.addIntermediate(reexported);
  EXPECT_EQ(std::nullopt, restoredAgain.value<int128_t>());
}

TEST_F(AverageAggregateTest, decimalFreshRetractAndMixedSignHalfTie) {
  const auto inputType = DECIMAL(10, 8);
  const auto resultType = DECIMAL(38, 8);
  Driver positive({inputType}, resultType, pool());
  positive.retract(
      makeNullableFlatVector<int64_t>({100000001, 100000002}, inputType));
  // Sum and count are both negative: 200000003 / 2 is a positive half tie.
  EXPECT_EQ((int128_t)100000002, positive.value<int128_t>());

  auto intermediate = positive.extractIntermediate();
  ASSERT_FALSE(intermediate->isNullAt(0));
  const auto intermediateType = ROW({VARBINARY(), inputType, resultType});
  Driver restored(
      {intermediateType},
      resultType,
      pool(),
      core::AggregationNode::Step::kFinal);
  restored.addIntermediate(intermediate);
  EXPECT_EQ((int128_t)100000002, restored.value<int128_t>());
  EXPECT_FALSE(restored.extractIntermediate(intermediateType)->isNullAt(0));

  Driver negative({inputType}, resultType, pool());
  negative.retract(
      makeNullableFlatVector<int64_t>({-100000001, -100000002}, inputType));
  // Positive sum and negative count produce a negative half tie.
  EXPECT_EQ((int128_t)-100000002, negative.value<int128_t>());
}

TEST_F(AverageAggregateTest, decimalOverRetractKeepsNegativeCount) {
  Driver driver({DECIMAL(10, 3)}, DECIMAL(38, 6), pool());
  driver.add(makeNullableFlatVector<int64_t>({10000}, DECIMAL(10, 3)));
  driver.retract(makeNullableFlatVector<int64_t>({10000}, DECIMAL(10, 3)));
  ASSERT_EQ(std::nullopt, driver.value<int128_t>());
  // sum -3000, count -1: the division of the negatives reads back the
  // input, rescaled to the result scale like any other value.
  driver.retract(makeNullableFlatVector<int64_t>({3000}, DECIMAL(10, 3)));
  EXPECT_EQ((int128_t)3000000, driver.value<int128_t>());
  driver.add(makeNullableFlatVector<int64_t>({3000}, DECIMAL(10, 3)));
  EXPECT_EQ(std::nullopt, driver.value<int128_t>());
  driver.add(makeNullableFlatVector<int64_t>({3000}, DECIMAL(10, 3)));
  EXPECT_EQ((int128_t)3000000, driver.value<int128_t>());
}

} // namespace
} // namespace facebook::velox::aggregate::flinksql::test
