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

#include <fmt/format.h>
#include <gtest/gtest.h>

#include <cmath>
#include <limits>
#include <map>
#include <numeric>
#include <optional>
#include <vector>

#include "velox/common/base/BitUtil.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/exec/Aggregate.h"
#include "velox/exec/AggregateCompanionSignatures.h"
#include "velox/exec/RowContainer.h"
#include "velox/experimental/stateful/agg/RetractableAggregate.h"
#include "velox/functions/flinksql/aggregates/MinMaxAggregate.h"
#include "velox/functions/flinksql/aggregates/RegisterAggregateFunctions.h"
#include "velox/functions/lib/aggregates/MinMaxAggregateBase.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

using namespace facebook::velox::functions::aggregate;

namespace facebook::velox::aggregate::flinksql::test {
namespace {

TypePtr stateTypeFor(const TypePtr& t) {
  return ROW({t, BIGINT(), MAP(t, BIGINT())});
}

using Step = core::AggregationNode::Step;

class AggregateLab {
 public:
  AggregateLab(
      memory::MemoryPool* pool,
      const std::string& name,
      Step step,
      const TypePtr& valueType,
      const TypePtr& intermediateType,
      int32_t numGroups = 1)
      : pool_(pool),
        function_(create(name, step, valueType, intermediateType)),
        allocator_(pool) {
    function_->setAllocator(&allocator_);

    constexpr int32_t kAccumulatorFlagsOffset = 0;
    rowSizeOffset_ = bits::nbytes(1);
    const int32_t accumulatorOffset = bits::roundUp(
        rowSizeOffset_ + static_cast<int32_t>(sizeof(uint32_t)),
        function_->accumulatorAlignmentSize());
    function_->setOffsets(
        accumulatorOffset,
        exec::RowContainer::nullByte(kAccumulatorFlagsOffset),
        exec::RowContainer::nullMask(kAccumulatorFlagsOffset),
        exec::RowContainer::initializedByte(kAccumulatorFlagsOffset),
        exec::RowContainer::initializedMask(kAccumulatorFlagsOffset),
        rowSizeOffset_);

    buffers_.reserve(numGroups);
    groups_.reserve(numGroups);
    for (int32_t i = 0; i < numGroups; ++i) {
      buffers_.push_back(AlignedBuffer::allocate<char>(
          accumulatorOffset + function_->accumulatorFixedWidthSize(),
          pool_,
          char{0}));
      groups_.push_back(buffers_.back()->asMutable<char>());
    }

    std::vector<vector_size_t> indices(numGroups);
    std::iota(indices.begin(), indices.end(), 0);
    function_->initializeNewGroups(groups_.data(), indices);
  }

  ~AggregateLab() {
    if (!groups_.empty()) {
      function_->destroy(folly::Range(groups_.data(), groups_.size()));
    }
  }

  void addRaw(
      const VectorPtr& input,
      bool singleGroup = false,
      const std::vector<int32_t>& groupIndices = {}) {
    SelectivityVector rows(input->size());
    if (singleGroup) {
      function_->addSingleGroupRawInput(groups_[0], rows, {input}, false);
      return;
    }
    auto rowGroups = rowGroupsFor(input->size(), groupIndices);
    function_->addRawInput(rowGroups.data(), rows, {input}, false);
  }

  void retract(
      const VectorPtr& input,
      const std::vector<int32_t>& groupIndices = {}) {
    auto* retractable =
        dynamic_cast<stateful::RetractableAggregate*>(function_.get());
    VELOX_CHECK_NOT_NULL(retractable);
    SelectivityVector rows(input->size());
    auto rowGroups = rowGroupsFor(input->size(), groupIndices);
    retractable->retractRawInput(rowGroups.data(), rows, {input}, false);
  }

  void addIntermediate(
      const VectorPtr& input,
      bool singleGroup = false,
      const std::vector<int32_t>& groupIndices = {}) {
    SelectivityVector rows(input->size());
    if (singleGroup) {
      function_->addSingleGroupIntermediateResults(
          groups_[0], rows, {input}, false);
      return;
    }
    auto rowGroups = rowGroupsFor(input->size(), groupIndices);
    function_->addIntermediateResults(rowGroups.data(), rows, {input}, false);
  }

  VectorPtr extractValues(const TypePtr& type) {
    auto result = BaseVector::create(type, groups_.size(), pool_);
    function_->extractValues(
        groups_.data(), static_cast<int32_t>(groups_.size()), &result);
    return result;
  }

  VectorPtr extractAccumulators(const TypePtr& type) {
    auto result = BaseVector::create(type, groups_.size(), pool_);
    function_->extractAccumulators(
        groups_.data(), static_cast<int32_t>(groups_.size()), &result);
    return result;
  }

  uint32_t variableRowSize(int32_t group = 0) const {
    return *reinterpret_cast<const uint32_t*>(groups_[group] + rowSizeOffset_);
  }

 private:
  static std::unique_ptr<exec::Aggregate> create(
      const std::string& name,
      Step step,
      const TypePtr& valueType,
      const TypePtr& intermediateType) {
    const auto rawInput = exec::isRawInput(step);
    return exec::Aggregate::create(
        name,
        step,
        {rawInput ? valueType : intermediateType},
        exec::isPartialOutput(step) ? intermediateType : valueType,
        core::QueryConfig({}));
  }

  std::vector<char*> rowGroupsFor(
      vector_size_t size,
      const std::vector<int32_t>& groupIndices) const {
    VELOX_CHECK(
        groupIndices.empty() ||
        static_cast<vector_size_t>(groupIndices.size()) == size);
    std::vector<char*> rowGroups(size);
    for (vector_size_t i = 0; i < size; ++i) {
      rowGroups[i] = groups_[groupIndices.empty() ? 0 : groupIndices[i]];
    }
    return rowGroups;
  }

  memory::MemoryPool* pool_;
  std::unique_ptr<exec::Aggregate> function_;
  HashStringAllocator allocator_;
  std::vector<BufferPtr> buffers_;
  std::vector<char*> groups_;
  int32_t rowSizeOffset_{0};
};

class MinMaxAggregateTest : public testing::Test,
                            public velox::test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance({});
  }

  void SetUp() override {
    registerAggregateFunctions("", true, true);
  }

  template <typename T>
  void expectValue(const VectorPtr& result, std::optional<T> expected) {
    ASSERT_EQ(1, result->size());
    ASSERT_EQ(!expected.has_value(), result->isNullAt(0));
    if (expected.has_value()) {
      EXPECT_TRUE(result->asFlatVector<T>()->valueAt(0) == expected.value())
          << result->toString(0);
    }
  }

  template <typename T>
  void expectValues(
      const VectorPtr& result,
      const std::vector<std::optional<T>>& expected) {
    ASSERT_EQ(expected.size(), result->size());
    for (vector_size_t i = 0; i < expected.size(); ++i) {
      ASSERT_EQ(!expected[i].has_value(), result->isNullAt(i)) << i;
      if (expected[i].has_value()) {
        EXPECT_TRUE(
            result->asFlatVector<T>()->valueAt(i) == expected[i].value())
            << i;
      }
    }
  }

  template <typename T>
  void testOrdinaryType(
      const TypePtr& type,
      const std::vector<std::optional<T>>& inputValues,
      T expectedMin,
      T expectedMax) {
    const auto input = makeNullableFlatVector<T>(inputValues, type);
    for (const auto& [name, expected] :
         {std::pair<std::string, T>{"min", expectedMin},
          {"max", expectedMax}}) {
      for (auto step :
           {Step::kSingle, Step::kPartial, Step::kIntermediate, Step::kFinal}) {
        SCOPED_TRACE(fmt::format("{} {}", name, static_cast<int>(step)));
        AggregateLab lab(pool(), name, step, type, type);
        if (exec::isRawInput(step)) {
          lab.addRaw(input, step == Step::kSingle);
        } else {
          lab.addIntermediate(input, step == Step::kFinal);
        }
        auto result = exec::isPartialOutput(step)
            ? lab.extractAccumulators(type)
            : lab.extractValues(type);
        expectValue<T>(result, expected);
      }
    }
  }

  template <typename T>
  void testRetractType(
      const TypePtr& type,
      const std::vector<T>& inputValues,
      T small,
      T large) {
    const auto intermediateType = stateTypeFor(type);
    const auto input = makeFlatVector<T>(inputValues, type);
    for (const auto& name : {"min_with_retract", "max_with_retract"}) {
      AggregateLab partial(
          pool(), name, Step::kPartial, type, intermediateType);
      partial.addRaw(input);
      auto state = partial.extractAccumulators(intermediateType);
      EXPECT_GT(partial.variableRowSize(), 0);

      AggregateLab lab(pool(), name, Step::kFinal, type, intermediateType);
      lab.addIntermediate(state, true);
      lab.retract(makeFlatVector<T>(std::vector<T>{small}, type));
      expectValue<T>(
          lab.extractValues(type),
          std::string(name) == "min_with_retract" ? small : large);
      lab.retract(makeFlatVector<T>(std::vector<T>{small}, type));
      expectValue<T>(lab.extractValues(type), large);
      lab.retract(makeFlatVector<T>(std::vector<T>{large}, type));
      expectValue<T>(lab.extractValues(type), std::optional<T>{});
    }
  }

  std::map<int32_t, int64_t> readIntMap(const VectorPtr& vector) {
    std::map<int32_t, int64_t> result;
    if (vector->isNullAt(0)) {
      return result;
    }
    const auto* maps = vector->as<RowVector>()->childAt(2)->as<MapVector>();
    const auto* keys = maps->mapKeys()->asFlatVector<int32_t>();
    const auto* values = maps->mapValues()->asFlatVector<int64_t>();
    for (vector_size_t i = maps->offsetAt(0);
         i < maps->offsetAt(0) + maps->sizeAt(0);
         ++i) {
      result.emplace(keys->valueAt(i), values->valueAt(i));
    }
    return result;
  }
};

TEST_F(MinMaxAggregateTest, ordinaryNumericTypesAllSteps) {
  testOrdinaryType<int8_t>(TINYINT(), {5, std::nullopt, 2, 9, 2}, 2, 9);
  testOrdinaryType<int16_t>(
      SMALLINT(), {500, std::nullopt, 200, 900, 200}, 200, 900);
  testOrdinaryType<int32_t>(
      INTEGER(), {50'000, std::nullopt, 20'000, 90'000}, 20'000, 90'000);
  testOrdinaryType<int64_t>(
      BIGINT(),
      {5'000'000'000LL, std::nullopt, 2'000'000'000LL, 9'000'000'000LL},
      2'000'000'000LL,
      9'000'000'000LL);
  testOrdinaryType<float>(REAL(), {1.5F, std::nullopt, 2.5F}, 1.5F, 2.5F);
  testOrdinaryType<double>(DOUBLE(), {1.5, std::nullopt, 2.5}, 1.5, 2.5);
}

TEST_F(MinMaxAggregateTest, ordinaryBooleanVarcharAndDecimals) {
  testOrdinaryType<bool>(
      BOOLEAN(), {true, std::nullopt, false, true}, false, true);
  testOrdinaryType<StringView>(
      VARCHAR(),
      {"pear"_sv, std::nullopt, "a much longer apple string"_sv, "zebra"_sv},
      "a much longer apple string"_sv,
      "zebra"_sv);
  testOrdinaryType<int64_t>(
      DECIMAL(18, 3), {500, std::nullopt, 200, 900}, 200, 900);
  testOrdinaryType<int128_t>(
      DECIMAL(20, 3),
      {int128_t{500}, std::nullopt, int128_t{200}, int128_t{900}},
      int128_t{200},
      int128_t{900});
  testOrdinaryType<int32_t>(DATE(), {5, std::nullopt, 2, 9}, 2, 9);
  testOrdinaryType<Timestamp>(
      TIMESTAMP(),
      {Timestamp(100, 900),
       std::nullopt,
       Timestamp(100, 100),
       Timestamp(101, 0)},
      Timestamp(100, 100),
      Timestamp(101, 0));
}

TEST_F(MinMaxAggregateTest, ordinaryEmptyAllNullAndGrouped) {
  const auto allNull = makeAllNullFlatVector<int32_t>(4);
  for (const auto& name : {"min", "max"}) {
    AggregateLab empty(pool(), name, Step::kSingle, INTEGER(), INTEGER());
    expectValue<int32_t>(empty.extractValues(INTEGER()), std::nullopt);

    AggregateLab nulls(pool(), name, Step::kSingle, INTEGER(), INTEGER());
    nulls.addRaw(allNull, true);
    expectValue<int32_t>(nulls.extractValues(INTEGER()), std::nullopt);
  }

  const auto input = makeFlatVector<int32_t>({4, 8, 3, 9});
  AggregateLab partial(
      pool(),
      "min_with_retract",
      Step::kPartial,
      INTEGER(),
      stateTypeFor(INTEGER()),
      2);
  partial.addRaw(input, false, {0, 1, 0, 1});
  auto state = partial.extractAccumulators(stateTypeFor(INTEGER()));

  AggregateLab final(
      pool(),
      "min_with_retract",
      Step::kFinal,
      INTEGER(),
      stateTypeFor(INTEGER()),
      2);
  final.addIntermediate(state, false, {0, 1});
  expectValues<int32_t>(final.extractValues(INTEGER()), {3, 8});
}

TEST_F(MinMaxAggregateTest, ordinaryFloatingPointUsesJavaOperators) {
  const auto testType = [&](auto tag, const TypePtr& type) {
    using T = decltype(tag);
    const T nan = std::numeric_limits<T>::quiet_NaN();
    for (const auto& name : {"min", "max"}) {
      AggregateLab leadingNan(pool(), name, Step::kSingle, type, type);
      leadingNan.addRaw(
          makeFlatVector<T>(std::vector<T>{nan, T{1}}, type), true);
      auto result = leadingNan.extractValues(type);
      EXPECT_TRUE(std::isnan(result->asFlatVector<T>()->valueAt(0))) << name;

      AggregateLab laterNan(pool(), name, Step::kSingle, type, type);
      laterNan.addRaw(makeFlatVector<T>(std::vector<T>{T{1}, nan}, type), true);
      result = laterNan.extractValues(type);
      EXPECT_EQ(T{1}, result->asFlatVector<T>()->valueAt(0)) << name;

      AggregateLab positiveZeroFirst(pool(), name, Step::kSingle, type, type);
      positiveZeroFirst.addRaw(
          makeFlatVector<T>(std::vector<T>{T{0}, -T{0}}, type), true);
      result = positiveZeroFirst.extractValues(type);
      EXPECT_FALSE(std::signbit(result->asFlatVector<T>()->valueAt(0))) << name;

      AggregateLab negativeZeroFirst(pool(), name, Step::kSingle, type, type);
      negativeZeroFirst.addRaw(
          makeFlatVector<T>(std::vector<T>{-T{0}, T{0}}, type), true);
      result = negativeZeroFirst.extractValues(type);
      EXPECT_TRUE(std::signbit(result->asFlatVector<T>()->valueAt(0))) << name;
    }
  };
  testType(float{}, REAL());
  testType(double{}, DOUBLE());
}

TEST_F(MinMaxAggregateTest, ordinaryOrderSensitiveRegistration) {
  for (const auto& name : {"min", "max"}) {
    EXPECT_TRUE(exec::getAggregateFunctionMetadata(name).orderSensitive)
        << name;
  }
}

TEST_F(MinMaxAggregateTest, ordinaryFloatingPointPartialOrder) {
  const auto testType = [&](auto tag, const TypePtr& type) {
    using T = decltype(tag);
    const T nan = std::numeric_limits<T>::quiet_NaN();
    for (const auto& name : {"min", "max"}) {
      SCOPED_TRACE(fmt::format("{} {}", name, type->toString()));
      auto partial = [&](const std::vector<T>& values) {
        AggregateLab lab(pool(), name, Step::kPartial, type, type);
        lab.addRaw(makeFlatVector<T>(values, type), true);
        return lab.extractAccumulators(type);
      };
      auto merge = [&](const VectorPtr& first, const VectorPtr& second) {
        AggregateLab lab(pool(), name, Step::kFinal, type, type);
        lab.addIntermediate(first, true);
        lab.addIntermediate(second, true);
        return lab.extractValues(type);
      };

      auto one = partial({T{1}});
      auto nanState = partial({nan});
      expectValue<T>(merge(one, nanState), T{1});
      VectorPtr result = merge(nanState, one);
      ASSERT_FALSE(result->isNullAt(0));
      EXPECT_TRUE(std::isnan(result->asFlatVector<T>()->valueAt(0)));

      auto positive = partial({T{0}});
      auto negative = partial({-T{0}});
      result = merge(positive, negative);
      expectValue<T>(result, T{0});
      EXPECT_FALSE(std::signbit(result->asFlatVector<T>()->valueAt(0)));
      result = merge(negative, positive);
      expectValue<T>(result, T{0});
      EXPECT_TRUE(std::signbit(result->asFlatVector<T>()->valueAt(0)));

      // A leading NaN hides the next value inside the second partial.
      const T candidate = std::string(name) == "min" ? T{1} : T{9};
      AggregateLab single(pool(), name, Step::kSingle, type, type);
      single.addRaw(
          makeFlatVector<T>(std::vector<T>{T{5}, nan, candidate}, type), true);
      expectValue<T>(single.extractValues(type), candidate);
      auto prefix = partial({T{5}});
      auto suffix = partial({nan, candidate});
      expectValue<T>(merge(prefix, suffix), T{5});
      result = merge(suffix, prefix);
      ASSERT_FALSE(result->isNullAt(0));
      EXPECT_TRUE(std::isnan(result->asFlatVector<T>()->valueAt(0)));
    }
  };
  testType(float{}, REAL());
  testType(double{}, DOUBLE());
}

TEST_F(MinMaxAggregateTest, retractFloatingPointUsesJavaCompareTo) {
  const auto testType = [&](auto tag, const TypePtr& type) {
    using T = decltype(tag);
    const auto intermediateType = stateTypeFor(type);
    const T nan = std::numeric_limits<T>::quiet_NaN();
    const auto input =
        makeFlatVector<T>(std::vector<T>{nan, T{1}, -T{0}, T{0}}, type);

    AggregateLab min(
        pool(), "min_with_retract", Step::kSingle, type, intermediateType);
    min.addRaw(input, true);
    auto result = min.extractValues(type);
    EXPECT_TRUE(std::signbit(result->asFlatVector<T>()->valueAt(0)));
    min.retract(makeFlatVector<T>(std::vector<T>{-T{0}}, type));
    result = min.extractValues(type);
    EXPECT_FALSE(std::signbit(result->asFlatVector<T>()->valueAt(0)));
    min.retract(makeFlatVector<T>(std::vector<T>{T{0}}, type));
    EXPECT_EQ(T{1}, min.extractValues(type)->asFlatVector<T>()->valueAt(0));
    min.retract(makeFlatVector<T>(std::vector<T>{T{1}}, type));
    EXPECT_TRUE(
        std::isnan(min.extractValues(type)->asFlatVector<T>()->valueAt(0)));
    min.retract(makeFlatVector<T>(std::vector<T>{nan}, type));
    EXPECT_TRUE(min.extractValues(type)->isNullAt(0));

    AggregateLab max(
        pool(), "max_with_retract", Step::kSingle, type, intermediateType);
    max.addRaw(input, true);
    EXPECT_TRUE(
        std::isnan(max.extractValues(type)->asFlatVector<T>()->valueAt(0)));
    max.retract(makeFlatVector<T>(std::vector<T>{nan}, type));
    EXPECT_EQ(T{1}, max.extractValues(type)->asFlatVector<T>()->valueAt(0));
    max.retract(makeFlatVector<T>(std::vector<T>{T{1}}, type));
    result = max.extractValues(type);
    EXPECT_FALSE(std::signbit(result->asFlatVector<T>()->valueAt(0)));
    max.retract(makeFlatVector<T>(std::vector<T>{T{0}}, type));
    result = max.extractValues(type);
    EXPECT_TRUE(std::signbit(result->asFlatVector<T>()->valueAt(0)));
    max.retract(makeFlatVector<T>(std::vector<T>{-T{0}}, type));
    EXPECT_TRUE(max.extractValues(type)->isNullAt(0));

    // Different NaN payloads share one Java-style map key.
    AggregateLab canonicalNan(
        pool(), "max_with_retract", Step::kSingle, type, intermediateType);
    canonicalNan.addRaw(
        makeFlatVector<T>(std::vector<T>{nan, -nan, T{1}}, type), true);
    canonicalNan.retract(makeFlatVector<T>(std::vector<T>{nan}, type));
    EXPECT_TRUE(std::isnan(
        canonicalNan.extractValues(type)->asFlatVector<T>()->valueAt(0)));
    canonicalNan.retract(makeFlatVector<T>(std::vector<T>{-nan}, type));
    EXPECT_EQ(
        T{1}, canonicalNan.extractValues(type)->asFlatVector<T>()->valueAt(0));
  };
  testType(float{}, REAL());
  testType(double{}, DOUBLE());
}

TEST_F(MinMaxAggregateTest, retractAllTypesAndNullInputs) {
  testRetractType<int8_t>(TINYINT(), {2, 9, 2}, 2, 9);
  testRetractType<int16_t>(SMALLINT(), {200, 900, 200}, 200, 900);
  testRetractType<int32_t>(INTEGER(), {2, 9, 2}, 2, 9);
  testRetractType<int64_t>(BIGINT(), {2, 9, 2}, 2, 9);
  testRetractType<float>(REAL(), {2.0F, 9.0F, 2.0F}, 2.0F, 9.0F);
  testRetractType<double>(DOUBLE(), {2.0, 9.0, 2.0}, 2.0, 9.0);
  testRetractType<bool>(BOOLEAN(), {false, true, false}, false, true);
  testRetractType<int64_t>(DECIMAL(18, 2), {200, 900, 200}, 200, 900);
  testRetractType<int128_t>(
      DECIMAL(20, 2),
      {int128_t{200}, int128_t{900}, int128_t{200}},
      int128_t{200},
      int128_t{900});
  testRetractType<int32_t>(DATE(), {2, 9, 2}, 2, 9);
  testRetractType<Timestamp>(
      TIMESTAMP(),
      {Timestamp(100, 100), Timestamp(100, 900), Timestamp(100, 100)},
      Timestamp(100, 100),
      Timestamp(100, 900));

  const auto intermediateType = stateTypeFor(INTEGER());
  AggregateLab nulls(
      pool(), "min_with_retract", Step::kSingle, INTEGER(), intermediateType);
  const auto nullInput = makeAllNullFlatVector<int32_t>(3);
  nulls.addRaw(nullInput, true);
  nulls.retract(nullInput);
  expectValue<int32_t>(nulls.extractValues(INTEGER()), std::nullopt);
  EXPECT_TRUE(nulls.extractAccumulators(intermediateType)->isNullAt(0));
}

TEST_F(MinMaxAggregateTest, retractNonCurrentAndRepeatedCurrentExtreme) {
  const auto intermediateType = stateTypeFor(INTEGER());
  AggregateLab min(
      pool(), "min_with_retract", Step::kSingle, INTEGER(), intermediateType);
  min.addRaw(makeFlatVector<int32_t>({1, 1, 2, 3}), true);
  min.retract(makeFlatVector<int32_t>(std::vector<int32_t>{3}));
  expectValue<int32_t>(min.extractValues(INTEGER()), 1);
  min.retract(makeFlatVector<int32_t>(std::vector<int32_t>{1}));
  expectValue<int32_t>(min.extractValues(INTEGER()), 1);
  min.retract(makeFlatVector<int32_t>(std::vector<int32_t>{1}));
  expectValue<int32_t>(min.extractValues(INTEGER()), 2);

  AggregateLab max(
      pool(), "max_with_retract", Step::kSingle, INTEGER(), intermediateType);
  max.addRaw(makeFlatVector<int32_t>({1, 2, 3, 3}), true);
  max.retract(makeFlatVector<int32_t>(std::vector<int32_t>{1}));
  expectValue<int32_t>(max.extractValues(INTEGER()), 3);
  max.retract(makeFlatVector<int32_t>(std::vector<int32_t>{3}));
  expectValue<int32_t>(max.extractValues(INTEGER()), 3);
  max.retract(makeFlatVector<int32_t>(std::vector<int32_t>{3}));
  expectValue<int32_t>(max.extractValues(INTEGER()), 2);
}

TEST_F(MinMaxAggregateTest, retractAllAndOverRetractDebt) {
  const auto intermediateType = stateTypeFor(INTEGER());
  AggregateLab all(
      pool(), "min_with_retract", Step::kSingle, INTEGER(), intermediateType);
  all.addRaw(makeFlatVector<int32_t>({1, 2}), true);
  all.retract(makeFlatVector<int32_t>({1, 2}));
  expectValue<int32_t>(all.extractValues(INTEGER()), std::nullopt);
  EXPECT_TRUE(all.extractAccumulators(intermediateType)->isNullAt(0));

  AggregateLab debt(
      pool(), "min_with_retract", Step::kSingle, INTEGER(), intermediateType);
  debt.retract(makeFlatVector<int32_t>({3, 3}));
  expectValue<int32_t>(debt.extractValues(INTEGER()), std::nullopt);
  debt.addRaw(makeFlatVector<int32_t>(std::vector<int32_t>{5}), true);
  expectValue<int32_t>(debt.extractValues(INTEGER()), 5);
  debt.addRaw(makeFlatVector<int32_t>({3, 3}), true);
  expectValue<int32_t>(debt.extractValues(INTEGER()), 3);
  debt.addRaw(makeFlatVector<int32_t>(std::vector<int32_t>{3}), true);
  expectValue<int32_t>(debt.extractValues(INTEGER()), 3);
}

TEST_F(MinMaxAggregateTest, retractVarcharOwnsKeysAcrossRestore) {
  const auto intermediateType = stateTypeFor(VARCHAR());
  const auto apple = "apple-long-value-111"_sv;
  const auto pear = "pear-long-value-000"_sv;
  const auto zebra = "zebra-long-value-222"_sv;

  VectorPtr input = makeFlatVector<StringView>(
      std::vector<StringView>{pear, apple, apple, zebra});
  AggregateLab partial(
      pool(), "min_with_retract", Step::kPartial, VARCHAR(), intermediateType);
  partial.addRaw(input);
  input.reset();
  EXPECT_GT(partial.variableRowSize(), 0);

  VectorPtr state = partial.extractAccumulators(intermediateType);
  AggregateLab restored(
      pool(), "min_with_retract", Step::kFinal, VARCHAR(), intermediateType);
  restored.addIntermediate(state, true);
  state.reset();
  expectValue<StringView>(restored.extractValues(VARCHAR()), apple);
  restored.retract(makeFlatVector<StringView>(std::vector<StringView>{apple}));
  expectValue<StringView>(restored.extractValues(VARCHAR()), apple);
  restored.retract(makeFlatVector<StringView>(std::vector<StringView>{apple}));
  expectValue<StringView>(restored.extractValues(VARCHAR()), pear);

  VectorPtr maxInput =
      makeFlatVector<StringView>(std::vector<StringView>{pear, apple, zebra});
  AggregateLab max(
      pool(), "max_with_retract", Step::kSingle, VARCHAR(), intermediateType);
  max.addRaw(maxInput, true);
  maxInput.reset();
  expectValue<StringView>(max.extractValues(VARCHAR()), zebra);
  max.retract(makeFlatVector<StringView>(std::vector<StringView>{zebra}));
  expectValue<StringView>(max.extractValues(VARCHAR()), pear);

  const auto debt = "ghost-long-negative"_sv;
  VectorPtr debtState = makeRowVector(
      {makeNullableFlatVector<StringView>({std::nullopt}),
       makeFlatVector<int64_t>(std::vector<int64_t>{0}),
       makeMapVector<StringView, int64_t>({{{debt, -1}}})});
  AggregateLab negative(
      pool(), "min_with_retract", Step::kFinal, VARCHAR(), intermediateType);
  negative.addIntermediate(debtState, true);
  debtState.reset();
  EXPECT_TRUE(negative.extractValues(VARCHAR())->isNullAt(0));
  negative.addRaw(
      makeFlatVector<StringView>(std::vector<StringView>{debt}), true);
  EXPECT_TRUE(negative.extractValues(VARCHAR())->isNullAt(0));
  negative.addRaw(
      makeFlatVector<StringView>(std::vector<StringView>{debt}), true);
  expectValue<StringView>(negative.extractValues(VARCHAR()), debt);
}

TEST_F(MinMaxAggregateTest, negativeCountsDoNotSetInitialExtreme) {
  const auto intermediateType = stateTypeFor(INTEGER());
  AggregateLab min(
      pool(), "min_with_retract", Step::kSingle, INTEGER(), intermediateType);
  min.retract(makeFlatVector<int32_t>(std::vector<int32_t>{1}));
  min.addRaw(makeFlatVector<int32_t>({5, 10}), true);
  expectValue<int32_t>(min.extractValues(INTEGER()), 5);

  AggregateLab max(
      pool(), "max_with_retract", Step::kSingle, INTEGER(), intermediateType);
  max.retract(makeFlatVector<int32_t>(std::vector<int32_t>{100}));
  max.addRaw(makeFlatVector<int32_t>({5, 10}), true);
  expectValue<int32_t>(max.extractValues(INTEGER()), 10);
}

TEST_F(MinMaxAggregateTest, mergeSignedMapsAndNegativeOnlyRoundTrip) {
  const auto intermediateType = stateTypeFor(INTEGER());
  AggregateLab positive(
      pool(), "max_with_retract", Step::kPartial, INTEGER(), intermediateType);
  positive.addRaw(makeFlatVector<int32_t>({1, 1, 2, 5, 5, 5}));
  auto positiveState = positive.extractAccumulators(intermediateType);

  auto negativeState = makeRowVector(
      {makeNullableFlatVector<int32_t>({std::nullopt}),
       makeFlatVector<int64_t>(std::vector<int64_t>{0}),
       makeMapVector<int32_t, int64_t>({{{1, -2}, {5, -4}, {7, -2}}})});
  AggregateLab merged(
      pool(), "max_with_retract", Step::kFinal, INTEGER(), intermediateType);
  merged.addIntermediate(positiveState, true);
  merged.addIntermediate(negativeState, true);
  expectValue<int32_t>(merged.extractValues(INTEGER()), 7);
  EXPECT_EQ(
      (std::map<int32_t, int64_t>{{2, 1}, {5, -1}, {7, -2}}),
      readIntMap(merged.extractAccumulators(intermediateType)));

  AggregateLab negativeOnly(
      pool(), "max_with_retract", Step::kPartial, INTEGER(), intermediateType);
  negativeOnly.retract(makeFlatVector<int32_t>({7, 7}));
  auto debtState = negativeOnly.extractAccumulators(intermediateType);
  EXPECT_EQ((std::map<int32_t, int64_t>{{7, -2}}), readIntMap(debtState));

  AggregateLab intermediate(
      pool(),
      "max_with_retract",
      Step::kIntermediate,
      INTEGER(),
      intermediateType);
  intermediate.addIntermediate(debtState);
  auto restoredState = intermediate.extractAccumulators(intermediateType);
  EXPECT_EQ((std::map<int32_t, int64_t>{{7, -2}}), readIntMap(restoredState));

  AggregateLab restored(
      pool(), "max_with_retract", Step::kFinal, INTEGER(), intermediateType);
  restored.addIntermediate(restoredState, true);
  expectValue<int32_t>(restored.extractValues(INTEGER()), std::nullopt);
  restored.addRaw(makeFlatVector<int32_t>({2, 7, 7}), true);
  expectValue<int32_t>(restored.extractValues(INTEGER()), 7);
  restored.addRaw(makeFlatVector<int32_t>(std::vector<int32_t>{7}), true);
  expectValue<int32_t>(restored.extractValues(INTEGER()), 7);
}

TEST_F(MinMaxAggregateTest, cancelledKeyRemainsExtremeAfterRestore) {
  const auto state = stateTypeFor(VARCHAR());
  const auto middle = "middle-long-value"_sv;
  for (const auto& name : {"min_with_retract", "max_with_retract"}) {
    const auto key = std::string(name) == "min_with_retract"
        ? "apple-long-value"_sv
        : "zebra-long-value"_sv;
    AggregateLab restored(pool(), name, Step::kFinal, VARCHAR(), state);
    {
      AggregateLab partial(pool(), name, Step::kPartial, VARCHAR(), state);
      partial.retract(makeFlatVector<StringView>(std::vector<StringView>{key}));
      partial.addRaw(makeFlatVector<StringView>({middle, key}));
      expectValue<StringView>(partial.extractValues(VARCHAR()), key);
      restored.addIntermediate(partial.extractAccumulators(state), true);
    }
    expectValue<StringView>(restored.extractValues(VARCHAR()), key);
    restored.retract(
        makeFlatVector<StringView>(std::vector<StringView>{middle}));
    EXPECT_TRUE(restored.extractValues(VARCHAR())->isNullAt(0));
  }
}

TEST_F(MinMaxAggregateTest, rebuildAfterMergingAllPartialStates) {
  const auto state = stateTypeFor(INTEGER());
  AggregateLab partial(
      pool(), "max_with_retract", Step::kPartial, INTEGER(), state, 3);
  partial.addRaw(makeFlatVector<int32_t>({4, 1}), false, {0, 2});
  partial.retract(makeFlatVector<int32_t>({4, 5}), {1, 2});
  auto input = partial.extractAccumulators(state);
  for (bool single : {true, false}) {
    AggregateLab result(
        pool(), "max_with_retract", Step::kFinal, INTEGER(), state);
    result.addIntermediate(input, single, {0, 0, 0});
    // Flink scans all remaining keys, including the negative entry for 5.
    expectValue<int32_t>(result.extractValues(INTEGER()), 5);
  }
}

TEST_F(MinMaxAggregateTest, groupedRetraction) {
  const auto intermediateType = stateTypeFor(INTEGER());
  AggregateLab min(
      pool(),
      "min_with_retract",
      Step::kSingle,
      INTEGER(),
      intermediateType,
      2);
  min.addRaw(makeFlatVector<int32_t>({4, 8, 3, 9}), false, {0, 1, 0, 1});
  expectValues<int32_t>(min.extractValues(INTEGER()), {3, 8});
  min.retract(makeFlatVector<int32_t>({3, 9}), {0, 1});
  expectValues<int32_t>(min.extractValues(INTEGER()), {4, 8});
  min.retract(makeFlatVector<int32_t>({4, 8}), {0, 1});
  expectValues<int32_t>(
      min.extractValues(INTEGER()), {std::nullopt, std::nullopt});
}

TEST_F(MinMaxAggregateTest, rejectsInvalidRetractState) {
  for (const auto& name : {"min_with_retract", "max_with_retract"}) {
    for (const auto step : {Step::kIntermediate, Step::kFinal}) {
      const TypePtr result = step == Step::kFinal
          ? TypePtr(INTEGER())
          : TypePtr(stateTypeFor(INTEGER()));
      for (const auto& state : std::vector<TypePtr>{
               INTEGER(),
               MAP(INTEGER(), INTEGER()),
               ROW({INTEGER(), BIGINT(), MAP(INTEGER(), DOUBLE())})}) {
        VELOX_ASSERT_THROW(
            exec::Aggregate::create(
                name, step, {state}, result, core::QueryConfig({})),
            "requires ROW(T, BIGINT, MAP(T, BIGINT))");
      }
    }
  }
}

TEST_F(MinMaxAggregateTest, companionsAndUnsupportedRegistrations) {
  const auto intermediateType = stateTypeFor(INTEGER());
  for (const auto& name :
       {"min", "max", "min_with_retract", "max_with_retract"}) {
    const auto companions = exec::getCompanionFunctionSignatures(name);
    ASSERT_TRUE(companions.has_value()) << name;
    EXPECT_FALSE(companions->partial.empty()) << name;
    EXPECT_FALSE(companions->merge.empty()) << name;
    EXPECT_FALSE(companions->extract.empty()) << name;
    EXPECT_FALSE(companions->mergeExtract.empty()) << name;

    const bool retract =
        std::string(name).find("with_retract") != std::string::npos;
    const TypePtr stateType =
        retract ? TypePtr(intermediateType) : TypePtr(INTEGER());
    EXPECT_NO_THROW(exec::Aggregate::create(
        std::string(name) + "_partial",
        Step::kPartial,
        {INTEGER()},
        stateType,
        core::QueryConfig({})));
    EXPECT_NO_THROW(exec::Aggregate::create(
        std::string(name) + "_merge",
        Step::kSingle,
        {stateType},
        stateType,
        core::QueryConfig({})));
    EXPECT_NO_THROW(exec::Aggregate::create(
        std::string(name) + "_merge_extract",
        Step::kSingle,
        {stateType},
        INTEGER(),
        core::QueryConfig({})));
  }

  VELOX_ASSERT_THROW(
      exec::Aggregate::intermediateType("min_with_retract", {VARBINARY()}),
      "Aggregate function signature is not supported");
  VELOX_ASSERT_THROW(
      exec::Aggregate::intermediateType("min", {VARBINARY()}),
      "Aggregate function signature is not supported");
}

} // namespace
} // namespace facebook::velox::aggregate::flinksql::test
