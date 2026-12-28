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
#include <optional>

#include "velox/functions/flinksql/aggregates/RegisterAggregateFunctions.h"
#include "velox/functions/lib/aggregates/tests/utils/AggregationTestBase.h"
#include "velox/functions/prestosql/aggregates/RegisterAggregateFunctions.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

using namespace facebook::velox::exec::test;
using namespace facebook::velox::functions::aggregate::test;

namespace facebook::velox::aggregate::flinksql::test {
namespace {

class CountAggregationTest : public AggregationTestBase {
 protected:
  void SetUp() override {
    AggregationTestBase::SetUp();
    aggregate::prestosql::registerAllAggregateFunctions();
    aggregate::flinksql::registerAggregateFunctions();
  }

  void assertSingleAggregation(
      const RowVectorPtr& input,
      const std::vector<std::string>& groupingKeys,
      const std::vector<std::string>& aggregates,
      const RowVectorPtr& expectedResult) {
    auto plan = PlanBuilder()
                    .values({input})
                    .singleAggregation(groupingKeys, aggregates)
                    .planNode();
    AssertQueryBuilder(plan).assertResults(expectedResult);
  }
};

TEST_F(CountAggregationTest, countStarAndNullableExpression) {
  assertSingleAggregation(
      makeRowVector({makeNullableFlatVector<int64_t>(
          {1, std::optional<int64_t>(), 2, std::optional<int64_t>()})}),
      {},
      {"count()", "count(c0)"},
      makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{4}),
           makeFlatVector<int64_t>(std::vector<int64_t>{2})}));
}

TEST_F(CountAggregationTest, emptyAndAllNullReturnZero) {
  assertSingleAggregation(
      makeRowVector({makeFlatVector<int64_t>(std::vector<int64_t>{})}),
      {},
      {"count()", "count(c0)"},
      makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{0}),
           makeFlatVector<int64_t>(std::vector<int64_t>{0})}));

  assertSingleAggregation(
      makeRowVector({makeAllNullFlatVector<int64_t>(5)}),
      {},
      {"count()", "count(c0)"},
      makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{5}),
           makeFlatVector<int64_t>(std::vector<int64_t>{0})}));
}

TEST_F(CountAggregationTest, filterRejectsAllRows) {
  const auto globalInput = makeRowVector(
      {makeFlatVector<int64_t>({10, 20, 30}),
       makeFlatVector<bool>({false, false, false})});
  const auto globalExpected = makeRowVector(
      {makeFlatVector<int64_t>(std::vector<int64_t>{0}),
       makeFlatVector<int64_t>(std::vector<int64_t>{0})});

  auto plan = PlanBuilder()
                  .values({globalInput})
                  .singleAggregation({}, {"count()", "count(c0)"}, {"c1", "c1"})
                  .planNode();
  AssertQueryBuilder(plan).assertResults(globalExpected);

  plan = PlanBuilder()
             .values({globalInput})
             .partialAggregation({}, {"count()", "count(c0)"}, {"c1", "c1"})
             .finalAggregation()
             .planNode();
  AssertQueryBuilder(plan).assertResults(globalExpected);

  const auto groupedInput = makeRowVector(
      {makeFlatVector<int64_t>({0, 0, 1, 1}),
       makeFlatVector<int64_t>({10, 20, 30, 40}),
       makeFlatVector<bool>({false, false, true, false})});
  const auto groupedExpected = makeRowVector(
      {makeFlatVector<int64_t>({0, 1}),
       makeFlatVector<int64_t>({0, 1}),
       makeFlatVector<int64_t>({0, 1})});

  plan = PlanBuilder()
             .values({groupedInput})
             .singleAggregation({"c0"}, {"count()", "count(c1)"}, {"c2", "c2"})
             .planNode();
  AssertQueryBuilder(plan).assertResults(groupedExpected);

  plan = PlanBuilder()
             .values({groupedInput})
             .partialAggregation({"c0"}, {"count()", "count(c1)"}, {"c2", "c2"})
             .finalAggregation()
             .planNode();
  AssertQueryBuilder(plan).assertResults(groupedExpected);
}

TEST_F(CountAggregationTest, emptyInputWithGroupByProducesNoGroups) {
  const auto input = makeRowVector(
      {makeFlatVector<int64_t>(std::vector<int64_t>{}),
       makeFlatVector<int64_t>(std::vector<int64_t>{})});
  const auto expected = makeRowVector(
      {makeFlatVector<int64_t>(std::vector<int64_t>{}),
       makeFlatVector<int64_t>(std::vector<int64_t>{}),
       makeFlatVector<int64_t>(std::vector<int64_t>{})});

  auto plan = PlanBuilder()
                  .values({input})
                  .singleAggregation({"c0"}, {"count()", "count(c1)"})
                  .planNode();
  AssertQueryBuilder(plan).assertResults(expected);
}

TEST_F(CountAggregationTest, groupedCount) {
  assertSingleAggregation(
      makeRowVector(
          {makeFlatVector<int64_t>({0, 0, 1, 1, 2}),
           makeNullableFlatVector<int64_t>(
               {1, std::optional<int64_t>(), 2, 3, std::optional<int64_t>()})}),
      {"c0"},
      {"count()", "count(c1)"},
      makeRowVector(
          {makeFlatVector<int64_t>({0, 1, 2}),
           makeFlatVector<int64_t>({2, 2, 1}),
           makeFlatVector<int64_t>({1, 2, 0})}));
}

TEST_F(CountAggregationTest, varcharInput) {
  assertSingleAggregation(
      makeRowVector({makeNullableFlatVector<std::string>(
          {"a", std::optional<std::string>(), "b"})}),
      {},
      {"count(c0)"},
      makeRowVector({makeFlatVector<int64_t>(std::vector<int64_t>{2})}));
}

TEST_F(CountAggregationTest, partialFinalAndStreaming) {
  auto input = makeRowVector({makeNullableFlatVector<int64_t>(
      {1, std::optional<int64_t>(), 2, std::optional<int64_t>(), 3})});
  auto plan = PlanBuilder()
                  .values({input})
                  .partialAggregation({}, {"count()", "count(c0)"})
                  .finalAggregation()
                  .planNode();
  AssertQueryBuilder(plan).assertResults(makeRowVector(
      {makeFlatVector<int64_t>(std::vector<int64_t>{5}),
       makeFlatVector<int64_t>(std::vector<int64_t>{3})}));

  auto result = testStreaming(
      "count",
      true,
      {makeNullableFlatVector<int64_t>({1, std::optional<int64_t>()})},
      {makeNullableFlatVector<int64_t>({2, 3})});
  velox::test::assertEqualVectors(makeNullableFlatVector<int64_t>({3}), result);

  result = testStreaming(
      "count",
      false,
      {makeAllNullFlatVector<int64_t>(3)},
      {makeNullableFlatVector<int64_t>({4, std::optional<int64_t>()})});
  velox::test::assertEqualVectors(makeNullableFlatVector<int64_t>({1}), result);
}

TEST_F(CountAggregationTest, nonRawFactoryAndCompanions) {
  const auto intermediate = makeRowVector({makeFlatVector<int64_t>({1, 2, 3})});
  const auto expected =
      makeRowVector({makeFlatVector<int64_t>(std::vector<int64_t>{6})});

  auto plan = PlanBuilder()
                  .values({intermediate})
                  .singleAggregation({}, {"count_merge_extract_bigint(c0)"})
                  .planNode();
  AssertQueryBuilder(plan).assertResults(expected);

  plan = PlanBuilder()
             .values({intermediate})
             .singleAggregation({}, {"count_merge(c0)"})
             .project({"count_extract_bigint(a0)"})
             .planNode();
  AssertQueryBuilder(plan).assertResults(expected);
}

} // namespace
} // namespace facebook::velox::aggregate::flinksql::test
