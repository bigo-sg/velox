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

#include <cmath>
#include <limits>

#include "velox/exec/tests/utils/AssertQueryBuilder.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/functions/flinksql/aggregates/RegisterAggregateFunctions.h"
#include "velox/functions/lib/aggregates/tests/utils/AggregationTestBase.h"
#include "velox/functions/prestosql/aggregates/RegisterAggregateFunctions.h"

using namespace facebook::velox::functions::aggregate::test;

namespace facebook::velox::aggregate::flinksql::test {
namespace {

class MinMaxAggregationTest : public AggregationTestBase {
 protected:
  void SetUp() override {
    AggregationTestBase::SetUp();
    aggregate::prestosql::registerAllAggregateFunctions();
    aggregate::flinksql::registerAggregateFunctions();
  }
};

TEST_F(MinMaxAggregationTest, ordinaryFloatingPointOrderBy) {
  // The sort key places NaN and negative zero first, reversing input order.
  auto data = makeRowVector({
      makeFlatVector<int32_t>({1, 0}),
      makeFlatVector<double>({1.0, std::numeric_limits<double>::quiet_NaN()}),
      makeFlatVector<float>({0.0f, -0.0f}),
  });
  auto plan = exec::test::PlanBuilder()
                  .values({data})
                  .singleAggregation(
                      {},
                      {"min(c1 order by c0)",
                       "max(c1 order by c0)",
                       "min(c2 order by c0)",
                       "max(c2 order by c0)"})
                  .planNode();
  auto result = exec::test::AssertQueryBuilder(plan).copyResults(pool());
  ASSERT_EQ(result->size(), 1);
  for (auto i : {0, 1}) {
    ASSERT_FALSE(result->childAt(i)->isNullAt(0));
    EXPECT_TRUE(
        std::isnan(result->childAt(i)->asFlatVector<double>()->valueAt(0)))
        << i;
    ASSERT_FALSE(result->childAt(i + 2)->isNullAt(0));
    const auto zero = result->childAt(i + 2)->asFlatVector<float>()->valueAt(0);
    EXPECT_EQ(zero, 0.0f) << i;
    EXPECT_TRUE(std::signbit(zero)) << i;
  }
}

TEST_F(MinMaxAggregationTest, ordinaryGlobalGroupedAndFilter) {
  auto data = makeRowVector({
      makeFlatVector<int32_t>({0, 0, 1, 1, 1}),
      makeNullableFlatVector<int32_t>({5, std::nullopt, 2, 8, std::nullopt}),
      makeFlatVector<bool>({false, false, false, false, false}),
  });

  auto globalExpected = makeRowVector({
      makeNullableFlatVector<int32_t>({2}),
      makeNullableFlatVector<int32_t>({8}),
      makeAllNullFlatVector<int32_t>(1),
  });
  testAggregations(
      {data},
      {},
      {"min(c1)", "max(c1)", "min(c1) filter (where c2)"},
      {globalExpected});

  auto groupedExpected = makeRowVector({
      makeFlatVector<int32_t>({0, 1}),
      makeNullableFlatVector<int32_t>({5, 2}),
      makeNullableFlatVector<int32_t>({5, 8}),
      makeAllNullFlatVector<int32_t>(2),
  });
  testAggregations(
      {data},
      {"c0"},
      {"min(c1)", "max(c1)", "min(c1) filter (where c2)"},
      {groupedExpected});

  auto filteredData = makeRowVector({
      makeFlatVector<int32_t>({0, 0, 1, 1, 1}),
      makeNullableFlatVector<int32_t>({5, std::nullopt, 2, 8, std::nullopt}),
      makeFlatVector<bool>({true, false, false, true, false}),
  });
  auto filteredExpected = makeRowVector({
      makeNullableFlatVector<int32_t>({5}),
      makeNullableFlatVector<int32_t>({8}),
  });
  testAggregations(
      {filteredData},
      {},
      {"min(c1) filter (where c2)", "max(c1) filter (where c2)"},
      {filteredExpected});

  auto retractFilterExpected = makeRowVector({
      makeAllNullFlatVector<int32_t>(1),
      makeAllNullFlatVector<int32_t>(1),
  });
  testAggregations(
      {data},
      {},
      {"min_with_retract(c1) filter (where c2)",
       "max_with_retract(c1) filter (where c2)"},
      {retractFilterExpected});

  auto retractGroupedFilterExpected = makeRowVector({
      makeFlatVector<int32_t>({0, 1}),
      makeAllNullFlatVector<int32_t>(2),
      makeAllNullFlatVector<int32_t>(2),
  });
  testAggregations(
      {data},
      {"c0"},
      {"min_with_retract(c1) filter (where c2)",
       "max_with_retract(c1) filter (where c2)"},
      {retractGroupedFilterExpected});
}

TEST_F(MinMaxAggregationTest, emptyAllNullAndEmptyGroups) {
  auto empty = makeRowVector({makeFlatVector<int32_t>({})});
  auto nullResult = makeRowVector({
      makeAllNullFlatVector<int32_t>(1),
      makeAllNullFlatVector<int32_t>(1),
  });
  testAggregations({empty}, {}, {"min(c0)", "max(c0)"}, {nullResult});
  testAggregations(
      {empty},
      {},
      {"min_with_retract(c0)", "max_with_retract(c0)"},
      {nullResult});

  auto emptyGrouped = makeRowVector({
      makeFlatVector<int32_t>({}),
      makeFlatVector<int32_t>({}),
  });
  auto emptyGroupedResult = makeRowVector({
      makeFlatVector<int32_t>({}),
      makeFlatVector<int32_t>({}),
      makeFlatVector<int32_t>({}),
  });
  testAggregations(
      {emptyGrouped}, {"c0"}, {"min(c1)", "max(c1)"}, {emptyGroupedResult});
  testAggregations(
      {emptyGrouped},
      {"c0"},
      {"min_with_retract(c1)", "max_with_retract(c1)"},
      {emptyGroupedResult});

  auto allNull = makeRowVector({
      makeFlatVector<int32_t>({0, 0, 1}),
      makeAllNullFlatVector<int32_t>(3),
  });
  testAggregations({allNull}, {}, {"min(c1)", "max(c1)"}, {nullResult});
  testAggregations(
      {allNull},
      {},
      {"min_with_retract(c1)", "max_with_retract(c1)"},
      {nullResult});

  auto groupedNullResult = makeRowVector({
      makeFlatVector<int32_t>({0, 1}),
      makeAllNullFlatVector<int32_t>(2),
      makeAllNullFlatVector<int32_t>(2),
  });
  testAggregations(
      {allNull}, {"c0"}, {"min(c1)", "max(c1)"}, {groupedNullResult});
  testAggregations(
      {allNull},
      {"c0"},
      {"min_with_retract(c1)", "max_with_retract(c1)"},
      {groupedNullResult});
}

TEST_F(MinMaxAggregationTest, ordinaryAndRetractVarchar) {
  auto data = makeRowVector({makeNullableFlatVector<StringView>({
      "pear"_sv,
      std::nullopt,
      "a much longer apple string"_sv,
      "zebra"_sv,
  })});
  auto expected = makeRowVector({
      makeFlatVector<StringView>({"a much longer apple string"_sv}),
      makeFlatVector<StringView>({"zebra"_sv}),
      makeFlatVector<StringView>({"a much longer apple string"_sv}),
      makeFlatVector<StringView>({"zebra"_sv}),
  });
  testAggregations(
      {data},
      {},
      {"min(c0)", "max(c0)", "min_with_retract(c0)", "max_with_retract(c0)"},
      {expected});
  testAggregationsWithCompanion(
      {data},
      [](auto& /*builder*/) {},
      {},
      {"min(c0)", "max(c0)", "min_with_retract(c0)", "max_with_retract(c0)"},
      {{VARCHAR()}, {VARCHAR()}, {VARCHAR()}, {VARCHAR()}},
      {},
      {expected},
      {});
}

TEST_F(MinMaxAggregationTest, shortDecimalOrdinaryAndRetractPlans) {
  const auto type = DECIMAL(18, 2);
  auto data = makeRowVector({makeNullableFlatVector<int64_t>(
      {500, std::nullopt, 200, 900, 200}, type)});
  auto expected = makeRowVector({
      makeNullableFlatVector<int64_t>({200}, type),
      makeNullableFlatVector<int64_t>({900}, type),
      makeNullableFlatVector<int64_t>({200}, type),
      makeNullableFlatVector<int64_t>({900}, type),
  });
  testAggregations(
      {data},
      {},
      {"min(c0)", "max(c0)", "min_with_retract(c0)", "max_with_retract(c0)"},
      {expected});
  testAggregationsWithCompanion(
      {data},
      [](auto& /*builder*/) {},
      {},
      {"min(c0)", "max(c0)", "min_with_retract(c0)", "max_with_retract(c0)"},
      {{type}, {type}, {type}, {type}},
      {},
      {expected},
      {});
}

TEST_F(MinMaxAggregationTest, longDecimalOrdinaryAndRetractPlans) {
  const auto type = DECIMAL(20, 2);
  auto data = makeRowVector({makeNullableFlatVector<int128_t>(
      {int128_t{500},
       std::nullopt,
       int128_t{200},
       int128_t{900},
       int128_t{200}},
      type)});
  auto expected = makeRowVector({
      makeNullableFlatVector<int128_t>({int128_t{200}}, type),
      makeNullableFlatVector<int128_t>({int128_t{900}}, type),
      makeNullableFlatVector<int128_t>({int128_t{200}}, type),
      makeNullableFlatVector<int128_t>({int128_t{900}}, type),
  });
  testAggregations(
      {data},
      {},
      {"min(c0)", "max(c0)", "min_with_retract(c0)", "max_with_retract(c0)"},
      {expected});
  testAggregationsWithCompanion(
      {data},
      [](auto& /*builder*/) {},
      {},
      {"min(c0)", "max(c0)", "min_with_retract(c0)", "max_with_retract(c0)"},
      {{type}, {type}, {type}, {type}},
      {},
      {expected},
      {});
}

TEST_F(MinMaxAggregationTest, retractGroupedPlan) {
  auto data = makeRowVector({
      makeFlatVector<int32_t>({0, 0, 1, 1, 1}),
      makeNullableFlatVector<int32_t>({5, std::nullopt, 2, 8, std::nullopt}),
  });
  auto expected = makeRowVector({
      makeFlatVector<int32_t>({0, 1}),
      makeNullableFlatVector<int32_t>({5, 2}),
      makeNullableFlatVector<int32_t>({5, 8}),
  });
  testAggregations(
      {data},
      {"c0"},
      {"min_with_retract(c1)", "max_with_retract(c1)"},
      {expected});
}

TEST_F(MinMaxAggregationTest, ordinaryCompanions) {
  auto data = makeRowVector(
      {makeNullableFlatVector<int32_t>({5, std::nullopt, 2, 9, 2, 7, 1, 8})});
  auto expected = makeRowVector({
      makeNullableFlatVector<int32_t>({1}),
      makeNullableFlatVector<int32_t>({9}),
  });
  testAggregationsWithCompanion(
      {data},
      [](auto& /*builder*/) {},
      {},
      {"min(c0)", "max(c0)"},
      {{INTEGER()}, {INTEGER()}},
      {},
      {expected},
      {});
}

TEST_F(MinMaxAggregationTest, retractCompanions) {
  auto data = makeRowVector(
      {makeNullableFlatVector<int32_t>({5, std::nullopt, 2, 9, 2, 7, 1, 8})});
  auto expected = makeRowVector({
      makeNullableFlatVector<int32_t>({1}),
      makeNullableFlatVector<int32_t>({9}),
  });
  testAggregationsWithCompanion(
      {data},
      [](auto& /*builder*/) {},
      {},
      {"min_with_retract(c0)", "max_with_retract(c0)"},
      {{INTEGER()}, {INTEGER()}},
      {},
      {expected},
      {});
}

} // namespace
} // namespace facebook::velox::aggregate::flinksql::test
