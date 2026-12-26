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

#include "velox/exec/PlanNodeStats.h"
#include "velox/exec/Spill.h"
#include "velox/exec/tests/utils/TempDirectoryPath.h"
#include "velox/functions/flinksql/aggregates/RegisterAggregateFunctions.h"
#include "velox/functions/lib/aggregates/tests/utils/AggregationTestBase.h"
#include "velox/functions/prestosql/aggregates/RegisterAggregateFunctions.h"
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

  // Runs 'plan' with spill injection on and checks the result. 'expectSpill'
  // says whether the aggregation node is expected to spill.
  void assertSpill(
      const core::PlanNodePtr& plan,
      const core::PlanNodeId& aggregationNodeId,
      const RowVectorPtr& expected,
      bool expectSpill) {
    auto spillDirectory = exec::test::TempDirectoryPath::create();
    exec::TestScopedSpillInjection scopedSpillInjection(100);
    auto builder = AssertQueryBuilder(plan);
    builder.config(core::QueryConfig::kSpillEnabled, true)
        .config(core::QueryConfig::kAggregationSpillEnabled, true)
        .spillDirectory(spillDirectory->getPath());
    std::shared_ptr<exec::Task> task;
    auto actual = builder.copyResults(pool(), task);
    velox::test::assertEqualVectors(expected, actual);
    const auto spilledBytes =
        exec::toPlanStats(task->taskStats()).at(aggregationNodeId).spilledBytes;
    if (expectSpill) {
      ASSERT_GT(exec::injectedSpillCount(), 0);
      ASSERT_GT(spilledBytes, 0);
    } else {
      EXPECT_EQ(exec::injectedSpillCount(), 0);
      EXPECT_EQ(spilledBytes, 0);
    }
  }

  // How often a partial aggregation node flushed its groups ahead of the end.
  static int64_t flushTimes(
      const std::shared_ptr<exec::Task>& task,
      const core::PlanNodeId& partialAggregationNodeId) {
    const auto planStats = exec::toPlanStats(task->taskStats());
    const auto& customStats =
        planStats.at(partialAggregationNodeId).customStats;
    const auto it = customStats.find("flushTimes");
    return it == customStats.end() ? 0 : it->second.count;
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

TEST_F(SumAggregationTest, decimalSpillGatePreservesOverflowHistory) {
  const auto decimalType = DECIMAL(38, 0);
  const std::vector<RowVectorPtr> decimalInput{
      makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{0}),
           makeNullableFlatVector<int128_t>(
               {DecimalUtil::kLongDecimalMax}, decimalType)}),
      makeRowVector(
          {makeFlatVector<int64_t>({0, 0}),
           makeNullableFlatVector<int128_t>({1, -1}, decimalType)})};
  const auto decimalExpected = makeRowVector(
      {makeFlatVector<int64_t>(std::vector<int64_t>{0}),
       makeFlatVector(std::vector<int128_t>{-1}, decimalType)});
  core::PlanNodeId decimalNodeId;
  const auto decimalPlan = PlanBuilder()
                               .values(decimalInput)
                               .singleAggregation({"c0"}, {"sum(c1)"})
                               .capturePlanNodeId(decimalNodeId)
                               .planNode();
  AssertQueryBuilder(decimalPlan).assertResults(decimalExpected);
  assertSpill(decimalPlan, decimalNodeId, decimalExpected, false);

  const std::vector<RowVectorPtr> integralInput{
      makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{0}),
           makeFlatVector<int64_t>(std::vector<int64_t>{1})}),
      makeRowVector(
          {makeFlatVector<int64_t>({0, 0}), makeFlatVector<int64_t>({2, 3})})};
  const auto integralExpected = makeRowVector(
      {makeFlatVector<int64_t>(std::vector<int64_t>{0}),
       makeFlatVector<int64_t>(std::vector<int64_t>{6})});
  core::PlanNodeId integralNodeId;
  const auto integralPlan = PlanBuilder()
                                .values(integralInput)
                                .singleAggregation({"c0"}, {"sum(c1)"})
                                .capturePlanNodeId(integralNodeId)
                                .planNode();
  assertSpill(integralPlan, integralNodeId, integralExpected, true);
}

// A floating-point sum is added row by row at the declared precision, so it
// takes the same gate: no spill, and no subtotal of later rows. Row by row,
// DOUBLE batches [1e16] and [-1e16, 1] give 1; added as a subtotal the second
// batch rounds to -1e16 and the sum is 0. REAL batches [1e8] and [-1e8, 1]
// behave the same way.
TEST_F(SumAggregationTest, floatingPointSpillGatePreservesRowWiseSum) {
  core::PlanNodeId doubleNodeId;
  const auto doublePlan =
      PlanBuilder()
          .values(
              {makeRowVector(
                   {makeFlatVector<int64_t>(std::vector<int64_t>{0}),
                    makeFlatVector<double>(std::vector<double>{1e16})}),
               makeRowVector(
                   {makeFlatVector<int64_t>({0, 0}),
                    makeFlatVector<double>({-1e16, 1.0})})})
          .singleAggregation({"c0"}, {"sum(c1)"})
          .capturePlanNodeId(doubleNodeId)
          .planNode();
  const auto doubleExpected = makeRowVector(
      {makeFlatVector<int64_t>(std::vector<int64_t>{0}),
       makeFlatVector<double>(std::vector<double>{1.0})});
  AssertQueryBuilder(doublePlan).assertResults(doubleExpected);
  assertSpill(doublePlan, doubleNodeId, doubleExpected, false);

  core::PlanNodeId realNodeId;
  const auto realPlan =
      PlanBuilder()
          .values(
              {makeRowVector(
                   {makeFlatVector<int64_t>(std::vector<int64_t>{0}),
                    makeFlatVector<float>(std::vector<float>{1e8f})}),
               makeRowVector(
                   {makeFlatVector<int64_t>({0, 0}),
                    makeFlatVector<float>({-1e8f, 1.0f})})})
          .singleAggregation({"c0"}, {"sum(c1)"})
          .capturePlanNodeId(realNodeId)
          .planNode();
  const auto realExpected = makeRowVector(
      {makeFlatVector<int64_t>(std::vector<int64_t>{0}),
       makeFlatVector<float>(std::vector<float>{1.0f})});
  AssertQueryBuilder(realPlan).assertResults(realExpected);
  assertSpill(realPlan, realNodeId, realExpected, false);
}

// The companion function wraps the SUM aggregate, so the gate has to reach
// the aggregate through the wrapper. States (sum, count) of DECIMAL(38, 0)
// merged in a row: 10^38 - 1 and 1 overflow, and -1 replaces the null sum.
TEST_F(SumAggregationTest, decimalCompanionSpillGatePreservesOverflowHistory) {
  const auto decimalType = DECIMAL(38, 0);
  auto states = [&](const std::vector<int128_t>& sums) {
    return makeRowVector(
        {makeFlatVector<int64_t>(std::vector<int64_t>(sums.size(), 0)),
         makeRowVector(
             {makeFlatVector(sums, decimalType),
              makeFlatVector<int64_t>(std::vector<int64_t>(sums.size(), 1))})});
  };
  core::PlanNodeId nodeId;
  const auto plan =
      PlanBuilder()
          .values({states({DecimalUtil::kLongDecimalMax}), states({1, -1})})
          .singleAggregation({"c0"}, {"sum_merge_extract(c1)"})
          .capturePlanNodeId(nodeId)
          .planNode();
  const auto expected = makeRowVector(
      {makeFlatVector<int64_t>(std::vector<int64_t>{0}),
       makeFlatVector(std::vector<int128_t>{-1}, decimalType)});
  AssertQueryBuilder(plan).assertResults(expected);
  assertSpill(plan, nodeId, expected, false);
}

// A partial aggregation flushes its groups when it reaches its memory limit,
// which splits a group over two partial rows in the same way a spill does.
// The gate covers the flush too: with the smallest memory limit, DECIMAL(38,
// 0) batches [10^38 - 1] and [1, -1] still give -1 and the partial operator
// does not flush. An integral sum keeps the flush: BIGINT batches [1] and [2,
// 3] give 6, and the partial operator flushes at least once.
TEST_F(SumAggregationTest, decimalPartialFlushGatePreservesOverflowHistory) {
  auto run = [&](const RowVectorPtr& batch1,
                 const RowVectorPtr& batch2,
                 const std::string& aggregate,
                 const RowVectorPtr& expected,
                 bool expectFlush) {
    core::PlanNodeId partialNodeId;
    const auto plan = PlanBuilder()
                          .values({batch1, batch2})
                          .partialAggregation({"c0"}, {aggregate})
                          .capturePlanNodeId(partialNodeId)
                          .finalAggregation()
                          .planNode();
    auto builder = AssertQueryBuilder(plan);
    // The smallest partial memory limit, and thresholds that give up on
    // partial aggregation as soon as there is input: either one asks for a
    // flush after the first batch.
    builder.config(core::QueryConfig::kMaxPartialAggregationMemory, "1")
        .config(core::QueryConfig::kAbandonPartialAggregationMinRows, "0")
        .config(core::QueryConfig::kAbandonPartialAggregationMinPct, "0");
    std::shared_ptr<exec::Task> task;
    velox::test::assertEqualVectors(
        expected, builder.copyResults(pool(), task));
    const auto flushes = flushTimes(task, partialNodeId);
    if (expectFlush) {
      ASSERT_GE(flushes, 1);
    } else {
      EXPECT_EQ(0, flushes);
    }
  };

  const auto decimalType = DECIMAL(38, 0);
  run(makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{0}),
           makeFlatVector(
               std::vector<int128_t>{DecimalUtil::kLongDecimalMax},
               decimalType)}),
      makeRowVector(
          {makeFlatVector<int64_t>({0, 0}),
           makeFlatVector(std::vector<int128_t>{1, -1}, decimalType)}),
      "sum(c1)",
      makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{0}),
           makeFlatVector(std::vector<int128_t>{-1}, decimalType)}),
      false);
  run(makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{0}),
           makeFlatVector<int64_t>(std::vector<int64_t>{1})}),
      makeRowVector(
          {makeFlatVector<int64_t>({0, 0}), makeFlatVector<int64_t>({2, 3})}),
      "sum(c1)",
      makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{0}),
           makeFlatVector<int64_t>(std::vector<int64_t>{6})}),
      true);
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
