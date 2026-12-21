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

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>

#include "velox/common/base/Nulls.h"
#include "velox/experimental/stateful/agg/RetractableAggregate.h"
#include "velox/functions/lib/aggregates/AverageAggregateBase.h"
#include "velox/functions/lib/aggregates/DecimalAggregate.h"
#include "velox/type/DecimalUtil.h"

using namespace facebook::velox::functions::aggregate;

namespace facebook::velox::aggregate::flinksql {
namespace {

/// Writes a finite double as an odd integer times a power of two:
/// value == odd * 2^exponent. Zero gives odd == 0.
void splitOddTimesPowerOfTwo(double value, int64_t& odd, int& exponent) {
  uint64_t bits;
  static_assert(sizeof(bits) == sizeof(value));
  memcpy(&bits, &value, sizeof(bits));
  const uint64_t biasedExponent = (bits >> 52) & 0x7ff;
  uint64_t significand = bits & ((1ULL << 52) - 1);
  int e;
  if (biasedExponent == 0) {
    if (significand == 0) {
      odd = 0;
      exponent = 0;
      return;
    }
    e = -1074;
  } else {
    significand |= 1ULL << 52;
    e = static_cast<int>(biasedExponent) - 1075;
  }
  const int trailing = __builtin_ctzll(significand);
  significand >>= trailing;
  e += trailing;
  odd = static_cast<int64_t>(significand);
  if ((bits >> 63) != 0) {
    odd = -odd;
  }
  exponent = e;
}

int128_t absolute(int128_t value) {
  return value < 0 ? -value : value;
}

/// True when adding value to sum count times rounds at no step, so that the
/// additions leave the same bits as sum + value * count. A count of one or
/// less takes the row loop: with no addition the sum keeps its sign bit, and
/// a single addition is the same operation either way.
/// Both numbers are written as integer multiples of 2^unit, the finer of
/// their two powers of two. Adding value count times moves the sum from
/// A * 2^unit to (A + count * B) * 2^unit in steps of B, and no step rounds
/// as long as every step stays within the 53-bit significand of a double.
bool repeatedAdditionIsExact(double sum, double value, int64_t count) {
  if (count <= 1 || !std::isfinite(sum) || !std::isfinite(value)) {
    return false;
  }
  int64_t oddSum;
  int64_t oddValue;
  int exponentSum;
  int exponentValue;
  splitOddTimesPowerOfTwo(sum, oddSum, exponentSum);
  splitOddTimesPowerOfTwo(value, oddValue, exponentValue);
  if (oddValue == 0) {
    return false;
  }
  const int unit = std::min(exponentSum, exponentValue);
  // A full 53-bit multiple of a larger unit is above the largest finite
  // double, and the multiplication would overflow before it is added.
  if (unit > 970) {
    return false;
  }
  // Only the magnitudes matter below, and shifting a negative value is
  // undefined.
  int128_t magnitudeSum = absolute(oddSum);
  int128_t magnitudeValue = absolute(oddValue);
  if (exponentSum > exponentValue) {
    const int shift = exponentSum - exponentValue;
    if (magnitudeSum != 0) {
      if (shift >= 64) {
        return false;
      }
      magnitudeSum <<= shift;
    }
  } else if (exponentValue > exponentSum) {
    const int shift = exponentValue - exponentSum;
    if (shift >= 64) {
      return false;
    }
    magnitudeValue <<= shift;
  }
  // Divide first: count times the value has to fit on its own, and this
  // keeps the product below from overflowing.
  const int128_t kSignificandLimit = static_cast<int128_t>(1) << 53;
  if (magnitudeValue > kSignificandLimit / count) {
    return false;
  }
  return magnitudeSum <=
      kSignificandLimit - static_cast<int128_t>(count) * magnitudeValue;
}

/// Average with retraction support built in, registered under the SQL name
/// so accumulate-only and retracting plans resolve to the same function.
/// Semantics follow Flink's AvgAggFunction: integral sums accumulate in
/// BIGINT with wrap-around addition and subtraction (uint64_t produces the
/// same bit pattern as Java's long arithmetic without signed-overflow UB),
/// integral results use truncating division, REAL results round the double
/// quotient, and the final value depends on the count alone - a count of
/// zero is an empty aggregate and reads as null however it was reached
/// (accumulation never saw input, or retraction took every row back).
/// Retraction subtracts the value from the sum and one from the count and
/// does not stop at zero: an over-retracted group keeps its negative count,
/// matching Flink, which does not guard the running values.
template <typename TInput, typename TResult, typename TAccumulator = uint64_t>
class AverageAggregate
    : public AverageAggregateBase<TInput, TAccumulator, TResult>,
      public stateful::RetractableAggregate {
 public:
  using Base = AverageAggregateBase<TInput, TAccumulator, TResult>;

  explicit AverageAggregate(TypePtr resultType) : Base(std::move(resultType)) {}

  // The base's extractAccumulators casts the intermediate sum column to
  // FlatVector<TAccumulator>, but a BIGINT column is a FlatVector<int64_t>,
  // which dynamic_cast cannot see as FlatVector<uint64_t>. The uint64_t sum
  // and the BIGINT column share the bit pattern, so extract through
  // int64_t and cast bit-preservingly.
  void extractAccumulators(char** groups, int32_t numGroups, VectorPtr* result)
      override {
    if constexpr (std::is_same_v<TAccumulator, uint64_t>) {
      auto rowVector = (*result)->as<RowVector>();
      auto sumVector = rowVector->childAt(0)->asFlatVector<int64_t>();
      auto countVector = rowVector->childAt(1)->asFlatVector<int64_t>();

      rowVector->resize(numGroups);
      sumVector->resize(numGroups);
      countVector->resize(numGroups);
      uint64_t* rawNulls = this->getRawNulls(rowVector);

      int64_t* rawCounts = countVector->mutableRawValues();
      int64_t* rawSums = sumVector->mutableRawValues();
      for (auto i = 0; i < numGroups; ++i) {
        char* group = groups[i];
        if (this->isNull(group)) {
          rowVector->setNull(i, true);
        } else {
          this->clearNull(rawNulls, i);
          auto* sumCount = this->accumulator(group);
          rawCounts[i] = sumCount->count;
          rawSums[i] = static_cast<int64_t>(sumCount->sum);
        }
      }
    } else {
      Base::extractAccumulators(groups, numGroups, result);
    }
  }

  void extractValues(char** groups, int32_t numGroups, VectorPtr* result)
      override {
    auto vector = (*result)->as<FlatVector<TResult>>();
    VELOX_CHECK(vector);
    vector->resize(numGroups);
    uint64_t* rawNulls = this->getRawNulls(vector);

    TResult* rawValues = vector->mutableRawValues();
    for (int32_t i = 0; i < numGroups; ++i) {
      char* group = groups[i];
      if (this->isNull(group)) {
        vector->setNull(i, true);
      } else {
        auto* sumCount = this->accumulator(group);
        if (sumCount->count == 0) {
          vector->setNull(i, true);
        } else {
          this->clearNull(rawNulls, i);
          if constexpr (std::is_integral_v<TResult>) {
            const int64_t sum = static_cast<int64_t>(sumCount->sum);
            // Java long division wraps MIN / -1 back to MIN. Avoid the
            // corresponding C++ signed division overflow (SIGFPE on x86).
            const int64_t quotient =
                sum == std::numeric_limits<int64_t>::min() &&
                    sumCount->count == -1
                ? std::numeric_limits<int64_t>::min()
                : sum / sumCount->count;
            rawValues[i] = static_cast<TResult>(quotient);
          } else {
            rawValues[i] =
                static_cast<TResult>(sumCount->sum / sumCount->count);
          }
        }
      }
    }
  }

  void addSingleGroupRawInput(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool mayPushdown) override {
    if constexpr (std::is_floating_point_v<TInput>) {
      // Unlike the shared base, do not batch a floating-point subtotal or
      // multiply a constant by numRows. Flink adds each value to the running
      // double sum in row order, and the rounding difference is observable.
      // A constant is the one case where multiplying is safe: when none of
      // the additions can round, it gives the same bits.
      // The remaining additions still happen one row at a time, in order,
      // but they go into a copy of the group's sum that is written back once,
      // and the null bits are read once instead of through the per-row
      // isNullAt() call, which is a function call for every row.
      Base::decodedRaw_.decode(*args[0], rows);
      auto* sumCount = Base::accumulator(group);
      TAccumulator sum = sumCount->sum;
      int64_t countAdded = 0;
      if (Base::decodedRaw_.isConstantMapping() &&
          !Base::decodedRaw_.isNullAt(0)) {
        const TAccumulator value = static_cast<TAccumulator>(
            Base::decodedRaw_.template valueAt<TInput>(0));
        const int64_t numRows = rows.countSelected();
        if (repeatedAdditionIsExact(sum, value, numRows)) {
          sum += value * numRows;
          countAdded = numRows;
        }
      }
      if (countAdded == 0) {
        const uint64_t* nulls = Base::decodedRaw_.nulls(&rows);
        rows.applyToSelected([&](vector_size_t i) {
          if (nulls == nullptr || !bits::isBitNull(nulls, i)) {
            sum += TAccumulator(Base::decodedRaw_.template valueAt<TInput>(i));
            ++countAdded;
          }
        });
      }
      if (countAdded > 0) {
        exec::Aggregate::clearNull(group);
        sumCount->sum = sum;
        sumCount->count = checkedPlus<int64_t>(sumCount->count, countAdded);
      }
    } else {
      Base::addSingleGroupRawInput(group, rows, args, mayPushdown);
    }
  }

  // Retraction mirrors the base's non-null accumulation: subtract the
  // argument from the sum and one from the count. The null filter matches
  // accumulation (null arguments never contributed), unsigned sums wrap
  // around like Java's long subtraction, and the count may go negative on
  // over-retraction.
  void retractRawInput(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    Base::decodedRaw_.decode(*args[0], rows);
    rows.applyToSelected([&](vector_size_t i) {
      if (Base::decodedRaw_.isNullAt(i)) {
        return;
      }
      auto* group = groups[i];
      exec::Aggregate::clearNull(group);
      auto* sumCount = Base::accumulator(group);
      sumCount->sum -= static_cast<TAccumulator>(
          Base::decodedRaw_.template valueAt<TInput>(i));
      sumCount->count -= 1;
    });
  }
};

/// Average over DECIMAL(p, s) with Flink semantics: the sum stays at the
/// input scale while the result type is DECIMAL(38, max(6, s)), so the final
/// division rescales the fraction by 10^k, k = max(6, s) - s, with HALF_UP
/// rounding, matching Flink's decimal division. A sum overflow makes the
/// group permanently invalid, including after retraction or another merge.
/// The shared overflow word is used as a Flink-local persistent invalid flag
/// (zero is valid, non-zero is invalid), so the state survives serialization.
/// Final rescale, int128, or DECIMAL(38) overflow reads as null rather than
/// throwing or returning a wrapped value.
template <typename TInput>
class DecimalAverageAggregate : public DecimalAggregate<int128_t, TInput>,
                                public stateful::RetractableAggregate {
 public:
  using Base = DecimalAggregate<int128_t, TInput>;
  using Acc = functions::aggregate::LongDecimalWithOverflowState;

  explicit DecimalAverageAggregate(TypePtr resultType, uint8_t resultRescale)
      : Base(std::move(resultType)), resultRescale_(resultRescale) {}

  void addRawInput(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    addRawInputImpl(nullptr, groups, rows, args);
  }

  void addSingleGroupRawInput(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    addRawInputImpl(group, nullptr, rows, args);
  }

  void extractAccumulators(char** groups, int32_t numGroups, VectorPtr* result)
      override {
    auto rowVector = (*result)->as<RowVector>();
    VELOX_CHECK(rowVector);
    rowVector->resize(numGroups);
    auto& serialized = rowVector->childAt(0);
    Base::extractAccumulators(groups, numGroups, &serialized);
    auto inputTypeVector = rowVector->childAt(1);
    auto resultTypeVector = rowVector->childAt(2);
    inputTypeVector->resize(numGroups);
    resultTypeVector->resize(numGroups);

    uint64_t* rawNulls = this->getRawNulls(rowVector);
    for (int32_t i = 0; i < numGroups; ++i) {
      // Typed nulls retain the raw and result DECIMAL types in the
      // intermediate type so non-raw factories and companion signatures can
      // restore the result rescale.
      inputTypeVector->setNull(i, true);
      resultTypeVector->setNull(i, true);
      if (this->isNull(groups[i])) {
        rowVector->setNull(i, true);
      } else {
        this->clearNull(rawNulls, i);
      }
    }
  }

  void addIntermediateResults(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool mayPushdown) override {
    addIntermediateResultsImpl<false>(groups, rows, args, mayPushdown);
  }

  void addSingleGroupIntermediateResults(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool mayPushdown) override {
    char* groups[]{group};
    addIntermediateResultsImpl<true>(groups, rows, args, mayPushdown);
  }

  // The base hook cannot express null. Flink extraction therefore uses the
  // checked helper directly for empty groups, persistent sum overflow, and
  // final rescale/precision overflow.
  void extractValues(char** groups, int32_t numGroups, VectorPtr* result)
      override {
    auto vector = (*result)->as<FlatVector<int128_t>>();
    VELOX_CHECK(vector);
    vector->resize(numGroups);
    uint64_t* rawNulls = this->getRawNulls(vector);

    int128_t* rawValues = vector->mutableRawValues();
    for (int32_t i = 0; i < numGroups; ++i) {
      char* group = groups[i];
      int128_t finalValue;
      if (this->isNull(group) ||
          !tryComputeFinalValue(
              exec::Aggregate::value<Acc>(group), finalValue)) {
        vector->setNull(i, true);
      } else {
        this->clearNull(rawNulls, i);
        rawValues[i] = finalValue;
      }
    }
  }

  int128_t computeFinalValue(Acc* accumulator) override {
    // DecimalAggregate requires this scalar hook, but this class overrides
    // extractValues and uses tryComputeFinalValue there to emit null.
    int128_t result = 0;
    tryComputeFinalValue(accumulator, result);
    return result;
  }

  // Retraction uses the same checked addition with the negated input and a
  // negative count delta. DECIMAL(38) values fit the 127-bit magnitude, so
  // negation is exact. A non-null first retraction also clears the fresh
  // group's null flag, matching accumulation.
  void retractRawInput(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    DecodedVector decoded;
    decoded.decode(*args[0], rows);
    rows.applyToSelected([&](vector_size_t i) {
      if (!decoded.isNullAt(i)) {
        addValue(
            groups[i], -static_cast<int128_t>(decoded.valueAt<TInput>(i)), -1);
      }
    });
  }

 private:
  static bool isInvalid(const Acc* accumulator) {
    return accumulator->overflow != 0;
  }

  static void markInvalid(Acc* accumulator) {
    accumulator->sum = 0;
    accumulator->count = 0;
    accumulator->overflow = 1;
  }

  void addValue(char* group, int128_t value, int64_t countDelta) {
    exec::Aggregate::clearNull(group);
    auto* accumulator = exec::Aggregate::value<Acc>(group);
    if (isInvalid(accumulator)) {
      return;
    }
    const auto overflow =
        DecimalUtil::addWithOverflow(accumulator->sum, value, accumulator->sum);
    if (overflow != 0) {
      markInvalid(accumulator);
      return;
    }
    accumulator->count += countDelta;
  }

  void addRawInputImpl(
      char* singleGroup,
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args) {
    decodedRaw_.decode(*args[0], rows);
    rows.applyToSelected([&](vector_size_t i) {
      if (!decodedRaw_.isNullAt(i)) {
        addValue(
            singleGroup == nullptr ? groups[i] : singleGroup,
            static_cast<int128_t>(decodedRaw_.valueAt<TInput>(i)),
            1);
      }
    });
  }

  void mergeAccumulator(char* group, const StringView& serialized) {
    VELOX_CHECK_EQ(serialized.size(), Acc::serializedSize());
    common::InputByteStream stream(serialized.data());
    const int64_t otherCount = stream.read<int64_t>();
    const int64_t otherOverflow = stream.read<int64_t>();
    const uint64_t otherLowerSum = stream.read<uint64_t>();
    const int64_t otherUpperSum = stream.read<int64_t>();

    exec::Aggregate::clearNull(group);
    auto* accumulator = exec::Aggregate::value<Acc>(group);
    if (isInvalid(accumulator) || otherOverflow != 0) {
      markInvalid(accumulator);
      return;
    }

    const auto overflow = DecimalUtil::addWithOverflow(
        accumulator->sum,
        accumulator->sum,
        HugeInt::build(otherUpperSum, otherLowerSum));
    if (overflow != 0) {
      markInvalid(accumulator);
      return;
    }
    accumulator->count += otherCount;
  }

  bool tryComputeFinalValue(const Acc* accumulator, int128_t& finalValue)
      const {
    if (isInvalid(accumulator) || accumulator->count == 0) {
      return false;
    }

    const int128_t sum = accumulator->sum;
    const int64_t count = accumulator->count;
    if (sum == std::numeric_limits<int128_t>::min() && count == -1) {
      return false;
    }
    const int128_t quotient = sum / count;
    int128_t remainder = sum % count;

    // Round the rescaled fraction HALF_UP. Use int128 for the divisor so a
    // negative INT64_MIN count can be negated safely, and track the signs
    // explicitly so mixed-sign half ties round away from zero.
    int resultSign = 1;
    if (remainder < 0) {
      remainder = -remainder;
      resultSign = -1;
    }
    int128_t divisor = count;
    if (divisor < 0) {
      divisor = -divisor;
      resultSign = -resultSign;
    }

    const int128_t rescale = DecimalUtil::kPowersOfTen[resultRescale_];
    if (__builtin_mul_overflow(remainder, rescale, &remainder)) {
      return false;
    }
    int128_t scaledRemainder = remainder / divisor;
    const int128_t roundingRemainder = remainder % divisor;
    // divisor is a positive int64 magnitude widened to int128, so divisor + 1
    // is exact. This is equivalent to 2 * roundingRemainder >= divisor without
    // performing another multiplication.
    if (roundingRemainder >= (divisor + 1) / 2) {
      ++scaledRemainder;
    }
    scaledRemainder *= resultSign;

    int128_t scaledQuotient;
    if (__builtin_mul_overflow(quotient, rescale, &scaledQuotient) ||
        __builtin_add_overflow(scaledQuotient, scaledRemainder, &finalValue)) {
      return false;
    }
    return DecimalUtil::valueInPrecisionRange(
        finalValue, LongDecimalType::kMaxPrecision);
  }

  template <bool singleGroup>
  void addIntermediateResultsImpl(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) {
    decodedPartial_.decode(*args[0], rows);
    auto baseRowVector = decodedPartial_.base()->as<RowVector>();
    VELOX_CHECK(baseRowVector);

    SelectivityVector baseRowsHolder;
    auto* baseRows = getBaseRows(decodedPartial_, rows, baseRowsHolder);
    DecodedVector serialized{*baseRowVector->childAt(0), *baseRows};

    rows.applyToSelected([&](vector_size_t i) {
      if (decodedPartial_.isNullAt(i)) {
        return;
      }
      const auto decodedIndex = decodedPartial_.index(i);
      VELOX_USER_CHECK(
          !serialized.isNullAt(decodedIndex),
          "DECIMAL avg intermediate sum must not be null");
      mergeAccumulator(
          groups[singleGroup ? 0 : i],
          serialized.valueAt<StringView>(decodedIndex));
    });
  }

  /// Extra fractional digits of the result type over the input type.
  uint8_t resultRescale_;
  DecodedVector decodedRaw_;
  DecodedVector decodedPartial_;
};

uint8_t decimalScaleOf(const TypePtr& type) {
  VELOX_CHECK(type->isDecimal());
  if (type->isShortDecimal()) {
    return static_cast<const ShortDecimalType&>(*type).scale();
  }
  return static_cast<const LongDecimalType&>(*type).scale();
}

uint8_t decimalResultRescale(
    const TypePtr& inputType,
    const TypePtr& resultType) {
  auto decimalResultType = resultType;
  if (!decimalResultType->isDecimal()) {
    VELOX_CHECK(
        decimalResultType->isRow() && decimalResultType->asRow().size() == 3);
    decimalResultType = decimalResultType->childAt(2);
  }
  return decimalScaleOf(decimalResultType) - decimalScaleOf(inputType);
}

std::unique_ptr<exec::Aggregate> createNonRawAverage(
    const std::string& name,
    const TypePtr& inputType,
    const TypePtr& resultType) {
  if (inputType->isRow() && inputType->asRow().size() == 3 &&
      inputType->childAt(0)->isVarbinary() &&
      inputType->childAt(1)->isDecimal() &&
      inputType->childAt(2)->isDecimal()) {
    const auto& rawInputType = inputType->childAt(1);
    const auto& decimalResultType = inputType->childAt(2);
    const auto inputScale = decimalScaleOf(rawInputType);
    VELOX_USER_CHECK_EQ(
        decimalScaleOf(decimalResultType), std::max<uint8_t>(6, inputScale));
    const auto resultRescale = decimalScaleOf(decimalResultType) - inputScale;
    if (resultType->isDecimal()) {
      VELOX_USER_CHECK(
          resultType->equivalent(*decimalResultType),
          "{} DECIMAL final result type must be {}, got {}",
          name,
          decimalResultType->toString(),
          resultType->toString());
    } else {
      VELOX_USER_CHECK(
          resultType->equivalent(*inputType),
          "{} DECIMAL merge result type must be {}, got {}",
          name,
          inputType->toString(),
          resultType->toString());
    }
    return std::make_unique<DecimalAverageAggregate<int64_t>>(
        resultType, resultRescale);
  }

  VELOX_USER_CHECK(
      inputType->isRow() && inputType->asRow().size() == 2 &&
          inputType->childAt(1)->kind() == TypeKind::BIGINT,
      "{} intermediate type must be row(sum,bigint) or "
      "row(varbinary,decimal,decimal), got {}",
      name,
      inputType->toString());
  const auto& sumType = inputType->childAt(0);

  // Intermediate-to-intermediate merge does not extract a final value, so the
  // exact original integral result type is not needed here.
  if (resultType->isRow()) {
    if (sumType->kind() == TypeKind::BIGINT) {
      return std::make_unique<AverageAggregate<int64_t, int64_t, uint64_t>>(
          resultType);
    }
    VELOX_USER_CHECK_EQ(
        sumType->kind(),
        TypeKind::DOUBLE,
        "{} REAL/DOUBLE intermediate sum must be DOUBLE",
        name);
    return std::make_unique<AverageAggregate<double, double, double>>(
        resultType);
  }

  switch (resultType->kind()) {
    case TypeKind::TINYINT:
      VELOX_USER_CHECK_EQ(sumType->kind(), TypeKind::BIGINT);
      return std::make_unique<AverageAggregate<int64_t, int8_t, uint64_t>>(
          resultType);
    case TypeKind::SMALLINT:
      VELOX_USER_CHECK_EQ(sumType->kind(), TypeKind::BIGINT);
      return std::make_unique<AverageAggregate<int64_t, int16_t, uint64_t>>(
          resultType);
    case TypeKind::INTEGER:
      VELOX_USER_CHECK_EQ(sumType->kind(), TypeKind::BIGINT);
      return std::make_unique<AverageAggregate<int64_t, int32_t, uint64_t>>(
          resultType);
    case TypeKind::BIGINT:
      VELOX_USER_CHECK_EQ(sumType->kind(), TypeKind::BIGINT);
      return std::make_unique<AverageAggregate<int64_t, int64_t, uint64_t>>(
          resultType);
    case TypeKind::REAL:
      VELOX_USER_CHECK_EQ(sumType->kind(), TypeKind::DOUBLE);
      return std::make_unique<AverageAggregate<float, float, double>>(
          resultType);
    case TypeKind::DOUBLE:
      VELOX_USER_CHECK_EQ(sumType->kind(), TypeKind::DOUBLE);
      return std::make_unique<AverageAggregate<double, double, double>>(
          resultType);
    default:
      VELOX_USER_FAIL(
          "Unsupported {} non-raw result type {}",
          name,
          resultType->toString());
  }
}

} // namespace

/// Count is BIGINT. Following Flink's AvgAggFunction, the sum and result
/// types depend on the input type:
///       INPUT TYPE    |     SUM           |     AVG
///   ------------------|-------------------|------------------------
///     TINYINT         |     BIGINT        |    TINYINT
///     SMALLINT        |     BIGINT        |    SMALLINT
///     INTEGER         |     BIGINT        |    INTEGER
///     BIGINT          |     BIGINT        |    BIGINT
///     REAL            |     DOUBLE        |    REAL
///     DOUBLE          |     DOUBLE        |    DOUBLE
///     DECIMAL(p, s)   |     DECIMAL       |    DECIMAL(38, max(6, s))
/// The integral sums wrap around like Java's long, the integral results use
/// truncating division, and REAL results round the double quotient to
/// FLOAT, all matching Flink's AvgAggFunction.
void registerAverageAggregate(
    const std::string& prefix,
    bool withCompanionFunctions,
    bool overwrite) {
  std::vector<std::shared_ptr<exec::AggregateFunctionSignature>> signatures;

  for (const auto& inputType : {"tinyint", "smallint", "integer", "bigint"}) {
    signatures.push_back(exec::AggregateFunctionSignatureBuilder()
                             .returnType(inputType)
                             .intermediateType("row(bigint,bigint)")
                             .argumentType(inputType)
                             .build());
  }

  for (const auto& inputType : {"real", "double"}) {
    signatures.push_back(exec::AggregateFunctionSignatureBuilder()
                             .returnType(inputType)
                             .intermediateType("row(double,bigint)")
                             .argumentType(inputType)
                             .build());
  }

  signatures.push_back(
      exec::AggregateFunctionSignatureBuilder()
          .integerVariable("a_precision")
          .integerVariable("a_scale")
          .integerVariable("r_scale", "max(6, a_scale)")
          .argumentType("DECIMAL(a_precision, a_scale)")
          .intermediateType("row(varbinary,DECIMAL(a_precision,a_scale),"
                            "DECIMAL(38,r_scale))")
          .returnType("DECIMAL(38, r_scale)")
          .build());

  const auto name = prefix + "avg";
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
        if (exec::isRawInput(step)) {
          const auto& inputType = argTypes[0];
          switch (inputType->kind()) {
            case TypeKind::TINYINT:
              return std::make_unique<AverageAggregate<int8_t, int8_t>>(
                  resultType);
            case TypeKind::SMALLINT:
              return std::make_unique<AverageAggregate<int16_t, int16_t>>(
                  resultType);
            case TypeKind::INTEGER:
              return std::make_unique<AverageAggregate<int32_t, int32_t>>(
                  resultType);
            case TypeKind::BIGINT: {
              if (inputType->isShortDecimal()) {
                return std::make_unique<DecimalAverageAggregate<int64_t>>(
                    resultType, decimalResultRescale(inputType, resultType));
              }
              return std::make_unique<AverageAggregate<int64_t, int64_t>>(
                  resultType);
            }
            case TypeKind::HUGEINT: {
              if (inputType->isLongDecimal()) {
                return std::make_unique<DecimalAverageAggregate<int128_t>>(
                    resultType, decimalResultRescale(inputType, resultType));
              }
              VELOX_NYI();
            }
            case TypeKind::REAL:
              return std::make_unique<AverageAggregate<float, float, double>>(
                  resultType);
            case TypeKind::DOUBLE:
              return std::make_unique<AverageAggregate<double, double, double>>(
                  resultType);
            default:
              VELOX_FAIL(
                  "Unknown input type for {} aggregation {}",
                  name,
                  inputType->kindName());
          }
        } else {
          return createNonRawAverage(name, argTypes[0], resultType);
        }
      },
      withCompanionFunctions,
      overwrite);
}

} // namespace facebook::velox::aggregate::flinksql
