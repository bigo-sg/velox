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

#include <type_traits>

#include "velox/exec/Aggregate.h"
#include "velox/experimental/stateful/agg/RetractableAggregate.h"
#include "velox/type/DecimalUtil.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::aggregate::flinksql {
namespace {

template <typename T>
struct SumAccumulator {
  T sum{0};
  int64_t count{0};
  bool sumIsNull{false};
};

/// Flink's SumWithRetractAggFunction keeps (sum, count), skips null inputs,
/// returns null exactly when count is zero, and permits over-retraction. The
/// intermediate row deliberately uses the result type for sum, as Flink does.
/// Integral arithmetic wraps at the input/result width like Java. REAL uses
/// float addition at every step instead of accumulating in double. Decimal
/// addition checks DECIMAL(38, scale) after every operation and produces a
/// null sum on overflow; the next raw input then replaces that null sum.
template <typename TInput, typename TResult, bool kDecimal = false>
class SumAggregate : public exec::Aggregate,
                     public stateful::RetractableAggregate {
 public:
  explicit SumAggregate(TypePtr resultType) : exec::Aggregate(resultType) {}

  int32_t accumulatorFixedWidthSize() const override {
    return sizeof(Accumulator);
  }

  int32_t accumulatorAlignmentSize() const override {
    return alignof(Accumulator);
  }

  bool supportsSpill() const override {
    // Only an integral sum is order-independent: it wraps around at the
    // result width, so partial results merge into the same sum. A
    // floating-point sum is added row by row at the declared precision, and
    // a decimal overflow resets the sum on the next input. Merging (sum,
    // count) rows of one group loses both: the later rows turn into a
    // subtotal, and the reset is not replayed.
    return !kDecimal && std::is_integral_v<TResult>;
  }

  void addRawInput(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    DecodedVector decoded(*args[0], rows);
    rows.applyToSelected([&](vector_size_t i) {
      if (!decoded.isNullAt(i)) {
        updateRawValue(groups[i], decoded.valueAt<TInput>(i), false);
      }
    });
  }

  void retractRawInput(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    DecodedVector decoded(*args[0], rows);
    rows.applyToSelected([&](vector_size_t i) {
      if (!decoded.isNullAt(i)) {
        updateRawValue(groups[i], decoded.valueAt<TInput>(i), true);
      }
    });
  }

  void addSingleGroupRawInput(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    DecodedVector decoded(*args[0], rows);
    // Do not replace this with value * rowCount. Flink evaluates each input
    // separately, which is observable for REAL/DOUBLE and decimal overflow.
    rows.applyToSelected([&](vector_size_t i) {
      if (!decoded.isNullAt(i)) {
        updateRawValue(group, decoded.valueAt<TInput>(i), false);
      }
    });
  }

  void addIntermediateResults(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    DecodedVector decoded(*args[0], rows);
    const auto* rowVector = decoded.base()->as<RowVector>();
    VELOX_CHECK_NOT_NULL(rowVector);
    DecodedVector sums(*rowVector->childAt(0));
    DecodedVector counts(*rowVector->childAt(1));
    rows.applyToSelected([&](vector_size_t i) {
      mergeIntermediate(groups[i], decoded, sums, counts, i);
    });
  }

  void addSingleGroupIntermediateResults(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    DecodedVector decoded(*args[0], rows);
    const auto* rowVector = decoded.base()->as<RowVector>();
    VELOX_CHECK_NOT_NULL(rowVector);
    DecodedVector sums(*rowVector->childAt(0));
    DecodedVector counts(*rowVector->childAt(1));
    rows.applyToSelected([&](vector_size_t i) {
      mergeIntermediate(group, decoded, sums, counts, i);
    });
  }

  void extractAccumulators(char** groups, int32_t numGroups, VectorPtr* result)
      override {
    auto rowVector = (*result)->as<RowVector>();
    VELOX_CHECK_NOT_NULL(rowVector);
    auto sumVector = rowVector->childAt(0)->asFlatVector<TResult>();
    auto countVector = rowVector->childAt(1)->asFlatVector<int64_t>();
    VELOX_CHECK_NOT_NULL(sumVector);
    VELOX_CHECK_NOT_NULL(countVector);

    rowVector->resize(numGroups);
    sumVector->resize(numGroups);
    countVector->resize(numGroups);
    auto* rawRowNulls = getRawNulls(rowVector);
    auto* rawSumNulls = getRawNulls(sumVector);
    auto* rawCountNulls = getRawNulls(countVector);
    auto* rawSums = sumVector->mutableRawValues();
    auto* rawCounts = countVector->mutableRawValues();

    for (int32_t i = 0; i < numGroups; ++i) {
      char* group = groups[i];
      if (isNull(group)) {
        rowVector->setNull(i, true);
        continue;
      }
      clearNull(rawRowNulls, i);
      clearNull(rawCountNulls, i);
      const auto* accumulator = this->accumulator(group);
      rawCounts[i] = accumulator->count;
      if (accumulator->sumIsNull) {
        sumVector->setNull(i, true);
      } else {
        clearNull(rawSumNulls, i);
        rawSums[i] = accumulator->sum;
      }
    }
  }

  void extractValues(char** groups, int32_t numGroups, VectorPtr* result)
      override {
    auto vector = (*result)->as<FlatVector<TResult>>();
    VELOX_CHECK_NOT_NULL(vector);
    vector->resize(numGroups);
    auto* rawNulls = getRawNulls(vector);
    auto* rawValues = vector->mutableRawValues();

    for (int32_t i = 0; i < numGroups; ++i) {
      char* group = groups[i];
      const auto* accumulator = this->accumulator(group);
      if (isNull(group) || accumulator->count == 0 || accumulator->sumIsNull) {
        vector->setNull(i, true);
      } else {
        clearNull(rawNulls, i);
        rawValues[i] = accumulator->sum;
      }
    }
  }

 private:
  using Accumulator = SumAccumulator<TResult>;

  Accumulator* accumulator(char* group) {
    return exec::Aggregate::value<Accumulator>(group);
  }

  const Accumulator* accumulator(char* group) const {
    return exec::Aggregate::value<Accumulator>(group);
  }

  static void addCount(Accumulator* accumulator, int64_t count) {
    accumulator->count = static_cast<int64_t>(
        static_cast<uint64_t>(accumulator->count) +
        static_cast<uint64_t>(count));
  }

  static TResult initialValue(TResult value, bool retract) {
    if (!retract) {
      return value;
    }
    if constexpr (kDecimal) {
      // DECIMAL(38) values cannot be int128_t::min(), so this is exact.
      return -value;
    } else if constexpr (std::is_integral_v<TResult>) {
      using U = std::make_unsigned_t<TResult>;
      return static_cast<TResult>(U{0} - static_cast<U>(value));
    } else {
      // Flink evaluates 0 - value for the first retraction. In particular,
      // subtracting +0.0 from +0.0 must preserve the positive zero sign.
      return TResult{0} - value;
    }
  }

  static void addToSum(Accumulator* accumulator, TResult value, bool retract) {
    if constexpr (kDecimal) {
      const TResult adjustedValue = retract ? -value : value;
      int128_t result;
      const auto overflow =
          DecimalUtil::addWithOverflow(result, accumulator->sum, adjustedValue);
      const auto adjusted = DecimalUtil::adjustSumForOverflow(result, overflow);
      if (!adjusted.has_value() ||
          !DecimalUtil::valueInPrecisionRange<int128_t>(
              adjusted.value(), LongDecimalType::kMaxPrecision)) {
        // DecimalData.fromBigDecimal returns null when the precision exceeds
        // 38. The next raw input replaces this null sum; count is unaffected.
        accumulator->sumIsNull = true;
      } else {
        accumulator->sum = adjusted.value();
        accumulator->sumIsNull = false;
      }
    } else if constexpr (std::is_integral_v<TResult>) {
      using U = std::make_unsigned_t<TResult>;
      const auto lhs = static_cast<U>(accumulator->sum);
      const auto rhs = static_cast<U>(value);
      accumulator->sum = static_cast<TResult>(retract ? lhs - rhs : lhs + rhs);
    } else {
      if (retract) {
        accumulator->sum -= value;
      } else {
        accumulator->sum += value;
      }
    }
  }

  void updateRawValue(char* group, TInput value, bool retract) {
    auto* accumulator = this->accumulator(group);
    const bool assign = isNull(group) || accumulator->sumIsNull;
    exec::Aggregate::clearNull(group);
    const auto converted = static_cast<TResult>(value);
    if (assign) {
      accumulator->sum = initialValue(converted, retract);
      accumulator->sumIsNull = false;
    } else {
      addToSum(accumulator, converted, retract);
    }
    addCount(accumulator, retract ? -1 : 1);
  }

  void mergeIntermediate(
      char* group,
      const DecodedVector& rows,
      const DecodedVector& sums,
      const DecodedVector& counts,
      vector_size_t row) {
    if (rows.isNullAt(row)) {
      return;
    }
    const auto index = rows.index(row);
    VELOX_USER_CHECK(!counts.isNullAt(index), "SUM count must not be null");

    auto* accumulator = this->accumulator(group);
    const bool wasNull = isNull(group);
    exec::Aggregate::clearNull(group);
    if (wasNull) {
      // Flink's merge starts from a null sum, including when the incoming sum
      // is null after decimal overflow.
      accumulator->sumIsNull = true;
    }
    if (!sums.isNullAt(index)) {
      const auto sum = sums.valueAt<TResult>(index);
      if (wasNull || accumulator->sumIsNull) {
        accumulator->sum = sum;
        accumulator->sumIsNull = false;
      } else {
        addToSum(accumulator, sum, false);
      }
    }
    // Flink adds the incoming count even when its sum is null.
    addCount(accumulator, counts.valueAt<int64_t>(index));
  }

  void initializeNewGroupsInternal(
      char** groups,
      folly::Range<const vector_size_t*> indices) override {
    setAllNulls(groups, indices);
    for (auto i : indices) {
      new (groups[i] + offset_) Accumulator();
    }
  }
};

} // namespace

void registerSumAggregate(
    const std::string& prefix,
    bool withCompanionFunctions,
    bool overwrite) {
  std::vector<std::shared_ptr<exec::AggregateFunctionSignature>> signatures;
  for (const std::string inputType :
       {"tinyint", "smallint", "integer", "bigint", "real", "double"}) {
    signatures.push_back(exec::AggregateFunctionSignatureBuilder()
                             .returnType(inputType)
                             .intermediateType("row(" + inputType + ",bigint)")
                             .argumentType(inputType)
                             .build());
  }
  signatures.push_back(exec::AggregateFunctionSignatureBuilder()
                           .integerVariable("a_precision")
                           .integerVariable("a_scale")
                           .argumentType("DECIMAL(a_precision, a_scale)")
                           .intermediateType("row(DECIMAL(38, a_scale),bigint)")
                           .returnType("DECIMAL(38, a_scale)")
                           .build());

  const auto name = prefix + "sum";
  exec::registerAggregateFunction(
      name,
      std::move(signatures),
      [name](
          core::AggregationNode::Step step,
          const std::vector<TypePtr>& argTypes,
          const TypePtr& resultType,
          const core::QueryConfig& /*config*/)
          -> std::unique_ptr<exec::Aggregate> {
        VELOX_CHECK_EQ(
            argTypes.size(), 1, "{} takes exactly one argument", name);
        auto inputType = argTypes[0];
        if (!exec::isRawInput(step)) {
          VELOX_USER_CHECK(
              inputType->isRow() && inputType->asRow().size() == 2 &&
                  inputType->childAt(1)->kind() == TypeKind::BIGINT,
              "{} intermediate type must be row(sum,bigint), got {}",
              name,
              inputType->toString());
          // Non-raw steps consume the intermediate sum type. For DECIMAL it
          // is already DECIMAL(38,s), so the long-decimal instantiation below
          // is valid without the original short-decimal input type.
          inputType = inputType->childAt(0);
        }
        switch (inputType->kind()) {
          case TypeKind::TINYINT:
            return std::make_unique<SumAggregate<int8_t, int8_t>>(resultType);
          case TypeKind::SMALLINT:
            return std::make_unique<SumAggregate<int16_t, int16_t>>(resultType);
          case TypeKind::INTEGER:
            return std::make_unique<SumAggregate<int32_t, int32_t>>(resultType);
          case TypeKind::BIGINT:
            if (inputType->isShortDecimal()) {
              return std::make_unique<SumAggregate<int64_t, int128_t, true>>(
                  resultType);
            }
            return std::make_unique<SumAggregate<int64_t, int64_t>>(resultType);
          case TypeKind::HUGEINT:
            if (inputType->isLongDecimal()) {
              return std::make_unique<SumAggregate<int128_t, int128_t, true>>(
                  resultType);
            }
            VELOX_NYI();
          case TypeKind::REAL:
            return std::make_unique<SumAggregate<float, float>>(resultType);
          case TypeKind::DOUBLE:
            return std::make_unique<SumAggregate<double, double>>(resultType);
          default:
            VELOX_FAIL(
                "Unknown input type for {} aggregation {}",
                name,
                inputType->kindName());
        }
      },
      withCompanionFunctions,
      overwrite);
}

} // namespace facebook::velox::aggregate::flinksql
