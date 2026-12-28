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
#include <limits>
#include <optional>

#include "velox/functions/flinksql/aggregates/RegisterAggregateFunctions.h"
#include "velox/functions/lib/aggregates/tests/utils/AggregationTestBase.h"
#include "velox/functions/prestosql/aggregates/RegisterAggregateFunctions.h"
#include "velox/type/DecimalUtil.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

using namespace facebook::velox::exec::test;
using namespace facebook::velox::functions::aggregate::test;

namespace facebook::velox::aggregate::flinksql::test {
namespace {

class SumAggregationTest : public AggregationTestBase {
 protected:
  void SetUp() override {
    AggregationTestBase::SetUp();
    aggregate::prestosql::registerAllAggregateFunctions();
    aggregate::flinksql::registerAggregateFunctions();
  }

  void assertSingleAggregation(
      const std::vector<RowVectorPtr>& input,
      const std::vector<std::string>& groupingKeys,
      const std::vector<std::string>& aggregates,
      const RowVectorPtr& expectedResult) {
    auto plan = PlanBuilder()
                    .values(input)
                    .singleAggregation(groupingKeys, aggregates)
                    .planNode();
    AssertQueryBuilder(plan).assertResults(expectedResult);
  }

  void assertPartialFinalAggregation(
      const RowVectorPtr& input,
      const RowVectorPtr& expectedResult) {
    auto plan = PlanBuilder()
                    .values({input})
                    .partialAggregation({}, {"sum(c0)"})
                    .finalAggregation()
                    .planNode();
    AssertQueryBuilder(plan).assertResults(expectedResult);
  }

  // Restoring a prefix and continuing with raw rows keeps the input order.
  // Merging independently computed partials adds a subtotal for each one.
  template <typename T>
  void checkPartialBoundaries(
      const TypePtr& type,
      T prefix,
      T next,
      T last,
      T sequential,
      T merged) {
    SCOPED_TRACE(type->toString());
    auto batch = [&](std::vector<T> values) {
      return makeRowVector(
          {makeFlatVector(std::vector<int64_t>(values.size(), 0)),
           makeFlatVector(values, type)});
    };
    auto first = batch({prefix});
    auto second = batch({next, last});
    assertSingleAggregation(
        {first, second}, {"c0"}, {"sum(c1)"}, batch({sequential}));
    for (bool global : {false, true}) {
      auto restored = testStreaming(
          "sum", global, {first->childAt(1)}, {second->childAt(1)});
      velox::test::assertEqualVectors(
          batch({sequential})->childAt(1), restored);
    }

    auto ids = std::make_shared<core::PlanNodeIdGenerator>();
    auto partial = [&](const std::vector<RowVectorPtr>& input) {
      return PlanBuilder(ids)
          .values(input)
          .partialAggregation({"c0"}, {"sum(c1)"})
          .planNode();
    };
    auto check = [&](const std::vector<core::PlanNodePtr>& producers, T sum) {
      auto plan = PlanBuilder(ids)
                      .localPartition({"c0"}, producers)
                      .finalAggregation()
                      .planNode();
      AssertQueryBuilder(plan).assertResults(batch({sum}));
    };
    check({partial({first, second})}, sequential);
    check({partial({first}), partial({second})}, merged);
  }

  template <typename T>
  void testIntegralOverflow(const TypePtr& type) {
    const auto max = std::numeric_limits<T>::max();
    const auto min = std::numeric_limits<T>::min();
    assertSingleAggregation(
        {makeRowVector({makeNullableFlatVector<T>({max, 1}, type)})},
        {},
        {"sum(c0)"},
        makeRowVector({makeNullableFlatVector<T>({min}, type)}));
  }
};

TEST_F(SumAggregationTest, integralResultTypesAndOverflow) {
  testIntegralOverflow<int8_t>(TINYINT());
  testIntegralOverflow<int16_t>(SMALLINT());
  testIntegralOverflow<int32_t>(INTEGER());
  testIntegralOverflow<int64_t>(BIGINT());

  assertPartialFinalAggregation(
      makeRowVector({makeNullableFlatVector<int32_t>(
          {std::numeric_limits<int32_t>::max(), 1})}),
      makeRowVector({makeNullableFlatVector<int32_t>(
          {std::numeric_limits<int32_t>::min()})}));

  assertSingleAggregation(
      {makeRowVector({makeNullableFlatVector<int32_t>({-7, 2, 10})})},
      {},
      {"sum(c0)"},
      makeRowVector({makeNullableFlatVector<int32_t>({5})}));
}

TEST_F(SumAggregationTest, nullsEmptyAndGrouped) {
  assertSingleAggregation(
      {makeRowVector(
          {makeNullableFlatVector<int64_t>({1, std::optional<int64_t>(), 3})})},
      {},
      {"sum(c0)"},
      makeRowVector({makeNullableFlatVector<int64_t>({4})}));

  assertSingleAggregation(
      {makeRowVector({makeAllNullFlatVector<int64_t>(10)})},
      {},
      {"sum(c0)"},
      makeRowVector(
          {makeNullableFlatVector<int64_t>({std::optional<int64_t>()})}));

  assertSingleAggregation(
      {makeRowVector({makeFlatVector<int64_t>(std::vector<int64_t>{})})},
      {},
      {"sum(c0)"},
      makeRowVector(
          {makeNullableFlatVector<int64_t>({std::optional<int64_t>()})}));

  assertSingleAggregation(
      {makeRowVector(
          {makeNullableFlatVector<int64_t>({0, 0, 1, 1}),
           makeNullableFlatVector<int64_t>(
               {std::optional<int64_t>(),
                5,
                std::optional<int64_t>(),
                std::optional<int64_t>()})})},
      {"c0"},
      {"sum(c1)"},
      makeRowVector(
          {makeNullableFlatVector<int64_t>({0, 1}),
           makeNullableFlatVector<int64_t>({5, std::optional<int64_t>()})}));
}

TEST_F(SumAggregationTest, filterRejectsAllRows) {
  const auto globalInput = makeRowVector(
      {makeFlatVector<int64_t>({10, 20, 30}),
       makeFlatVector<bool>({false, false, false})});
  const auto globalExpected =
      makeRowVector({makeNullableFlatVector<int64_t>({std::nullopt})});

  auto plan = PlanBuilder()
                  .values({globalInput})
                  .singleAggregation({}, {"sum(c0)"}, {"c1"})
                  .planNode();
  AssertQueryBuilder(plan).assertResults(globalExpected);

  plan = PlanBuilder()
             .values({globalInput})
             .partialAggregation({}, {"sum(c0)"}, {"c1"})
             .finalAggregation()
             .planNode();
  AssertQueryBuilder(plan).assertResults(globalExpected);

  const auto groupedInput = makeRowVector(
      {makeFlatVector<int64_t>({0, 0, 1, 1}),
       makeFlatVector<int64_t>({10, 20, 30, 40}),
       makeFlatVector<bool>({false, false, true, false})});
  const auto groupedExpected = makeRowVector(
      {makeFlatVector<int64_t>({0, 1}),
       makeNullableFlatVector<int64_t>({std::nullopt, 30})});

  plan = PlanBuilder()
             .values({groupedInput})
             .singleAggregation({"c0"}, {"sum(c1)"}, {"c2"})
             .planNode();
  AssertQueryBuilder(plan).assertResults(groupedExpected);

  plan = PlanBuilder()
             .values({groupedInput})
             .partialAggregation({"c0"}, {"sum(c1)"}, {"c2"})
             .finalAggregation()
             .planNode();
  AssertQueryBuilder(plan).assertResults(groupedExpected);
}

TEST_F(SumAggregationTest, emptyInputWithGroupByProducesNoGroups) {
  const auto input = makeRowVector(
      {makeFlatVector<int64_t>(std::vector<int64_t>{}),
       makeFlatVector<int64_t>(std::vector<int64_t>{})});
  const auto expected = makeRowVector(
      {makeFlatVector<int64_t>(std::vector<int64_t>{}),
       makeNullableFlatVector<int64_t>(std::vector<std::optional<int64_t>>{})});

  auto plan = PlanBuilder()
                  .values({input})
                  .singleAggregation({"c0"}, {"sum(c1)"})
                  .planNode();
  AssertQueryBuilder(plan).assertResults(expected);
}

TEST_F(SumAggregationTest, floatingPointUsesFlinkResultType) {
  constexpr float kValue = 0.1F;
  float expected = 0;
  for (int i = 0; i < 10; ++i) {
    expected += kValue;
  }
  assertSingleAggregation(
      {makeRowVector({makeConstant<float>(kValue, 10)})},
      {},
      {"sum(c0)"},
      makeRowVector({makeNullableFlatVector<float>({expected})}));

  assertSingleAggregation(
      {makeRowVector({makeNullableFlatVector<double>(
          {1.5, std::optional<double>(), 2.5})})},
      {},
      {"sum(c0)"},
      makeRowVector({makeNullableFlatVector<double>({4.0})}));
}

TEST_F(SumAggregationTest, decimalResultTypesAndPrecision) {
  assertSingleAggregation(
      {makeRowVector(
          {makeNullableFlatVector<int64_t>({100, 200}, DECIMAL(10, 2))})},
      {},
      {"sum(c0)"},
      makeRowVector(
          {makeFlatVector(std::vector<int128_t>{300}, DECIMAL(38, 2))}));

  assertSingleAggregation(
      {makeRowVector({makeNullableFlatVector<int128_t>(
          {HugeInt::build(0, 10000), HugeInt::build(0, 25000)},
          DECIMAL(23, 4))})},
      {},
      {"sum(c0)"},
      makeRowVector(
          {makeFlatVector(std::vector<int128_t>{35000}, DECIMAL(38, 4))}));

  // Flink AggregateITCase.testPrecisionForSumWithRetractAggregationOnDecimal:
  // SUM keeps DECIMAL(38, 8), rather than the ordinary plus result type.
  assertSingleAggregation(
      {makeRowVector({makeNullableFlatVector<int128_t>(
          {103520274, 213520275, 111111111, 213520275}, DECIMAL(32, 8))})},
      {},
      {"sum(c0)"},
      makeRowVector(
          {makeFlatVector(std::vector<int128_t>{641671935}, DECIMAL(38, 8))}));

  assertSingleAggregation(
      {makeRowVector({makeNullableFlatVector<int64_t>(
          {std::optional<int64_t>()}, DECIMAL(10, 2))})},
      {},
      {"sum(c0)"},
      makeRowVector({makeNullableFlatVector<int128_t>(
          {std::optional<int128_t>()}, DECIMAL(38, 2))}));
}

TEST_F(SumAggregationTest, decimalOverflowReturnsNullAndNextInputReplacesSum) {
  const auto type = DECIMAL(38, 0);
  const auto max = DecimalUtil::kLongDecimalMax;
  auto nullResult = makeRowVector(
      {makeNullableFlatVector<int128_t>({std::optional<int128_t>()}, type)});
  assertSingleAggregation(
      {makeRowVector({makeNullableFlatVector<int128_t>({max, 1}, type)})},
      {},
      {"sum(c0)"},
      nullResult);
  assertPartialFinalAggregation(
      makeRowVector({makeNullableFlatVector<int128_t>({max, 1}, type)}),
      nullResult);

  auto resetResult =
      makeRowVector({makeFlatVector(std::vector<int128_t>{7}, type)});
  assertSingleAggregation(
      {makeRowVector({makeNullableFlatVector<int128_t>({max, 1, 7}, type)})},
      {},
      {"sum(c0)"},
      resetResult);
  assertPartialFinalAggregation(
      makeRowVector({makeNullableFlatVector<int128_t>({max, 1, 7}, type)}),
      resetResult);
}

TEST_F(SumAggregationTest, integralPartialMergeAndRestore) {
  checkPartialBoundaries<int64_t>(BIGINT(), 1, 2, 3, 6, 6);
  const auto max = std::numeric_limits<int64_t>::max();
  checkPartialBoundaries<int64_t>(BIGINT(), max, 1, -1, max, max);
}

TEST_F(SumAggregationTest, floatingPointPartialMergeAndRestore) {
  // The unit is lost when the last two rows form a separate subtotal.
  checkPartialBoundaries<double>(DOUBLE(), 1e16, -1e16, 1, 1, 0);
  checkPartialBoundaries<float>(REAL(), 1e8F, -1e8F, 1, 1, 0);
}

TEST_F(SumAggregationTest, decimalPartialMergeAndRestore) {
  // Both suffixes have state (0, 2). Only [1, -1] overflows when added
  // row by row to the prefix. The last row replaces the null sum.
  const auto max = DecimalUtil::kLongDecimalMax;
  checkPartialBoundaries<int128_t>(DECIMAL(38, 0), max, 1, -1, -1, max);
  checkPartialBoundaries<int128_t>(DECIMAL(38, 0), max, 0, 0, max, max);
}

TEST_F(SumAggregationTest, decimalCompanionMergesStatesInOrder) {
  const auto decimalType = DECIMAL(38, 0);
  auto states = [&](const std::vector<int128_t>& sums) {
    return makeRowVector(
        {makeFlatVector<int64_t>(std::vector<int64_t>(sums.size(), 0)),
         makeRowVector(
             {makeFlatVector(sums, decimalType),
              makeFlatVector<int64_t>(std::vector<int64_t>(sums.size(), 1))})});
  };
  assertSingleAggregation(
      {states({DecimalUtil::kLongDecimalMax}), states({1, -1})},
      {"c0"},
      {"sum_merge_extract(c1)"},
      makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{0}),
           makeFlatVector(std::vector<int128_t>{-1}, decimalType)}));
}

TEST_F(SumAggregationTest, streamingAccumulatorRoundTrip) {
  auto result = testStreaming(
      "sum",
      true,
      {makeNullableFlatVector<int32_t>({20, 5})},
      {makeNullableFlatVector<int32_t>({-3, 2})});
  velox::test::assertEqualVectors(
      makeNullableFlatVector<int32_t>({24}), result);

  constexpr float kValue = 0.1F;
  float expected = 0;
  for (int i = 0; i < 10; ++i) {
    expected += kValue;
  }
  result = testStreaming(
      "sum",
      true,
      {makeConstant<float>(kValue, 4)},
      {makeConstant<float>(kValue, 6)});
  velox::test::assertEqualVectors(
      makeNullableFlatVector<float>({expected}), result);

  const auto type = DECIMAL(38, 0);
  result = testStreaming(
      "sum",
      true,
      {makeNullableFlatVector<int128_t>(
          {DecimalUtil::kLongDecimalMax, 1}, type)},
      {makeNullableFlatVector<int128_t>({7}, type)});
  velox::test::assertEqualVectors(
      makeFlatVector(std::vector<int128_t>{7}, type), result);

  result = testStreaming(
      "sum",
      false,
      {makeNullableFlatVector<int64_t>({100, 200}, DECIMAL(10, 2))},
      {makeNullableFlatVector<int64_t>({-50}, DECIMAL(10, 2))});
  velox::test::assertEqualVectors(
      makeFlatVector(std::vector<int128_t>{250}, DECIMAL(38, 2)), result);
}

TEST_F(SumAggregationTest, nonRawFactoryAndCompanions) {
  const auto intermediate = makeRowVector({makeRowVector(
      {makeFlatVector<int64_t>({5, 7}), makeFlatVector<int64_t>({1, 1})})});
  const auto expected =
      makeRowVector({makeFlatVector<int64_t>(std::vector<int64_t>{12})});

  auto plan = PlanBuilder()
                  .values({intermediate})
                  .singleAggregation({}, {"sum_merge_extract(c0)"})
                  .planNode();
  AssertQueryBuilder(plan).assertResults(expected);

  plan = PlanBuilder()
             .values({intermediate})
             .singleAggregation({}, {"sum_merge(c0)"})
             .project({"sum_extract(a0)"})
             .planNode();
  AssertQueryBuilder(plan).assertResults(expected);

  const auto negative = makeRowVector({makeRowVector(
      {makeFlatVector<int64_t>(std::vector<int64_t>{-3}),
       makeFlatVector<int64_t>(std::vector<int64_t>{-1})})});
  plan = PlanBuilder()
             .values({negative})
             .singleAggregation({}, {"sum_merge_extract(c0)"})
             .planNode();
  AssertQueryBuilder(plan).assertResults(
      makeRowVector({makeFlatVector<int64_t>(std::vector<int64_t>{-3})}));

  const auto decimalIntermediate = makeRowVector({makeRowVector(
      {makeFlatVector(std::vector<int128_t>{100, 200}, DECIMAL(38, 2)),
       makeFlatVector<int64_t>({1, 1})})});
  plan = PlanBuilder()
             .values({decimalIntermediate})
             .singleAggregation({}, {"sum_merge_extract(c0)"})
             .planNode();
  AssertQueryBuilder(plan).assertResults(makeRowVector(
      {makeFlatVector(std::vector<int128_t>{300}, DECIMAL(38, 2))}));
}

} // namespace
} // namespace facebook::velox::aggregate::flinksql::test
