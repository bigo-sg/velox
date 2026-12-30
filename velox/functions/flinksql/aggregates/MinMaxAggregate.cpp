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

#include "velox/functions/flinksql/aggregates/MinMaxAggregate.h"

#include <folly/container/F14Map.h>

#include <cmath>
#include <cstring>
#include <functional>
#include <limits>
#include <type_traits>
#include <utility>

#include "velox/experimental/stateful/agg/RetractableAggregate.h"
#include "velox/functions/lib/aggregates/MinMaxAggregateBase.h"
#include "velox/functions/lib/aggregates/ValueSet.h"
#include "velox/type/HugeInt.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/FlatVector.h"

using namespace facebook::velox::functions::aggregate;

namespace facebook::velox::aggregate::flinksql {
namespace {

bool isSupportedType(const TypePtr& type) {
  return type->equivalent(*BOOLEAN()) || type->equivalent(*TINYINT()) ||
      type->equivalent(*SMALLINT()) || type->equivalent(*INTEGER()) ||
      type->equivalent(*BIGINT()) || type->equivalent(*REAL()) ||
      type->equivalent(*DOUBLE()) || type->equivalent(*VARCHAR()) ||
      type->isDate() || type->kind() == TypeKind::TIMESTAMP ||
      type->isDecimal();
}

bool isSupportedRetractType(const TypePtr& type) {
  return isSupportedType(type);
}

std::vector<exec::AggregateFunctionSignaturePtr> ordinarySignatures() {
  std::vector<exec::AggregateFunctionSignaturePtr> signatures;
  for (const auto* type :
       {"boolean",
        "tinyint",
        "smallint",
        "integer",
        "bigint",
        "real",
        "double",
        "varchar",
        "date",
        "timestamp"}) {
    signatures.push_back(exec::AggregateFunctionSignatureBuilder()
                             .returnType(type)
                             .intermediateType(type)
                             .argumentType(type)
                             .build());
  }
  signatures.push_back(exec::AggregateFunctionSignatureBuilder()
                           .integerVariable("a_precision")
                           .integerVariable("a_scale")
                           .returnType("DECIMAL(a_precision, a_scale)")
                           .intermediateType("DECIMAL(a_precision, a_scale)")
                           .argumentType("DECIMAL(a_precision, a_scale)")
                           .build());
  return signatures;
}

std::vector<exec::AggregateFunctionSignaturePtr> retractableSignatures() {
  std::vector<exec::AggregateFunctionSignaturePtr> signatures;
  for (const auto* type :
       {"boolean",
        "tinyint",
        "smallint",
        "integer",
        "bigint",
        "real",
        "double",
        "varchar",
        "date",
        "timestamp"}) {
    signatures.push_back(exec::AggregateFunctionSignatureBuilder()
                             .returnType(type)
                             .intermediateType(fmt::format(
                                 "row({0},bigint,map({0},bigint))", type))
                             .argumentType(type)
                             .build());
  }
  signatures.push_back(
      exec::AggregateFunctionSignatureBuilder()
          .integerVariable("a_precision")
          .integerVariable("a_scale")
          .returnType("DECIMAL(a_precision, a_scale)")
          .intermediateType(
              "row(DECIMAL(a_precision, a_scale),bigint,map(DECIMAL(a_precision, a_scale),bigint))")
          .argumentType("DECIMAL(a_precision, a_scale)")
          .build());
  return signatures;
}

template <typename T>
struct MinMaxEqual {
  bool operator()(const T& left, const T& right) const {
    if constexpr (std::is_floating_point_v<T>) {
      if (std::isnan(left) && std::isnan(right)) {
        return true;
      }
      if (left == 0 && right == 0) {
        return std::signbit(left) == std::signbit(right);
      }
    }
    return left == right;
  }
};

template <typename T>
struct MinMaxHash {
  size_t operator()(const T& value) const {
    if constexpr (std::is_same_v<T, int128_t>) {
      return static_cast<size_t>(
          HugeInt::lower(value) ^ static_cast<uint64_t>(HugeInt::upper(value)));
    } else if constexpr (std::is_floating_point_v<T>) {
      using Bits =
          std::conditional_t<std::is_same_v<T, float>, uint32_t, uint64_t>;
      // Java Float/Double.equals canonicalizes NaNs and distinguishes -0/+0.
      const T normalized =
          std::isnan(value) ? std::numeric_limits<T>::quiet_NaN() : value;
      Bits bits;
      static_assert(sizeof(bits) == sizeof(normalized));
      std::memcpy(&bits, &normalized, sizeof(bits));
      return std::hash<Bits>{}(bits);
    } else {
      return std::hash<T>{}(value);
    }
  }
};

template <typename T>
int32_t compareRetractValues(const T& left, const T& right) {
  if (MinMaxEqual<T>{}(left, right)) {
    return 0;
  }
  if constexpr (std::is_floating_point_v<T>) {
    if (std::isnan(left)) {
      return 1;
    }
    if (std::isnan(right)) {
      return -1;
    }
    if (left == 0 && right == 0) {
      return std::signbit(left) ? -1 : 1;
    }
  }
  return left < right ? -1 : 1;
}

/// Ordinary Flink floating-point MIN/MAX uses the generated Java </>
/// operators, not a NaN-aware total order. Consequently a leading NaN sticks,
/// a later NaN is ignored, and the first signed zero wins ties.
template <bool kMin, typename T>
class OrdinaryFloatingMinMaxAggregate final : public exec::Aggregate {
  static_assert(std::is_floating_point_v<T>);

 public:
  explicit OrdinaryFloatingMinMaxAggregate(TypePtr resultType)
      : exec::Aggregate(std::move(resultType)) {}

  int32_t accumulatorFixedWidthSize() const override {
    return sizeof(T);
  }

  int32_t accumulatorAlignmentSize() const override {
    return alignof(T);
  }

  void addRawInput(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    addInput(groups, rows, args);
  }

  void addIntermediateResults(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    addInput(groups, rows, args);
  }

  void addSingleGroupRawInput(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    addSingleGroupInput(group, rows, args);
  }

  void addSingleGroupIntermediateResults(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    addSingleGroupInput(group, rows, args);
  }

  void extractAccumulators(char** groups, int32_t numGroups, VectorPtr* result)
      override {
    extractValues(groups, numGroups, result);
  }

  void extractValues(char** groups, int32_t numGroups, VectorPtr* result)
      override {
    auto values = (*result)->as<FlatVector<T>>();
    VELOX_CHECK_NOT_NULL(values);
    values->resize(numGroups);
    auto* rawNulls = getRawNulls(values);
    auto* rawValues = values->mutableRawValues();
    for (int32_t i = 0; i < numGroups; ++i) {
      if (isNull(groups[i])) {
        values->setNull(i, true);
      } else {
        clearNull(rawNulls, i);
        rawValues[i] = *value<T>(groups[i]);
      }
    }
  }

 protected:
  void initializeNewGroupsInternal(
      char** groups,
      folly::Range<const vector_size_t*> indices) override {
    setAllNulls(groups, indices);
    for (auto index : indices) {
      new (groups[index] + offset_) T{};
    }
  }

 private:
  void addInput(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args) {
    decoded_.decode(*args[0], rows);
    rows.applyToSelected([&](vector_size_t row) {
      if (!decoded_.isNullAt(row)) {
        update(groups[row], decoded_.valueAt<T>(row));
      }
    });
  }

  void addSingleGroupInput(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args) {
    decoded_.decode(*args[0], rows);
    rows.applyToSelected([&](vector_size_t row) {
      if (!decoded_.isNullAt(row)) {
        update(group, decoded_.valueAt<T>(row));
      }
    });
  }

  void update(char* group, T input) {
    if (isNull(group)) {
      *value<T>(group) = input;
      clearNull(group);
      return;
    }
    auto* current = value<T>(group);
    if constexpr (kMin) {
      if (input < *current) {
        *current = input;
      }
    } else {
      if (input > *current) {
        *current = input;
      }
    }
  }

  DecodedVector decoded_;
};

TypePtr retractStateType(const TypePtr& type) {
  return ROW({type, BIGINT(), MAP(type, BIGINT())});
}

template <bool kMin>
struct RetractableMinMaxAggregate {
  template <typename T>
  struct Accumulator {
    using CountMap = folly::F14FastMap<
        T,
        int64_t,
        MinMaxHash<T>,
        MinMaxEqual<T>,
        AlignedStlAllocator<std::pair<const T, int64_t>, 16>>;

    // Flink updates the extreme before cancelling a negative count. It may
    // therefore outlive its map entry and must be owned and serialized
    // separately.
    CountMap counts;
    ::facebook::velox::aggregate::ValueSet strings_;
    T extreme{};
    int64_t activeDistinct{0};
    bool hasExtreme{false};
    bool needsRebuild{false};

    explicit Accumulator(HashStringAllocator* allocator)
        : counts{AlignedStlAllocator<std::pair<const T, int64_t>, 16>(
              allocator)},
          strings_(allocator) {}

    ~Accumulator() {
      clearExtreme();
      if constexpr (std::is_same_v<T, StringView>) {
        for (const auto& [value, count] : counts) {
          strings_.free(value);
        }
      }
    }

    static bool isBetter(const T& left, const T& right) {
      if constexpr (kMin) {
        return compareRetractValues(left, right) < 0;
      } else {
        return compareRetractValues(left, right) > 0;
      }
    }

    void clearExtreme() {
      if (hasExtreme) {
        releaseValue(extreme);
        hasExtreme = false;
      }
    }

    void setExtreme(const T& input) {
      auto copy = ownValue(input);
      clearExtreme();
      extreme = copy;
      hasExtreme = true;
    }

    void rebuildExtreme() {
      // Flink updateMin/updateMax scans MapView.keys(), including negative
      // keys.
      const T* best = nullptr;
      for (const auto& entry : counts) {
        if (!best || isBetter(entry.first, *best)) {
          best = &entry.first;
        }
      }
      if (best) {
        setExtreme(*best);
      } else {
        clearExtreme();
      }
    }

    T ownValue(const T& value) {
      if constexpr (std::is_same_v<T, StringView>) {
        return strings_.write(value);
      } else {
        return value;
      }
    }

    void releaseValue(const T& value) {
      if constexpr (std::is_same_v<T, StringView>) {
        strings_.free(value);
      }
    }

    // Returns true if merging or retracting removed the current extreme.
    bool updateCount(const T& input, int64_t delta) {
      auto it = counts.find(input);
      const int64_t old = it == counts.end() ? 0 : it->second;
      const int64_t next = static_cast<int64_t>(
          static_cast<uint64_t>(old) + static_cast<uint64_t>(delta));
      if (it == counts.end()) {
        if (next != 0) {
          counts.emplace(ownValue(input), next);
        }
      } else if (next == 0) {
        const auto key = it->first;
        counts.erase(it);
        releaseValue(key);
      } else {
        it->second = next;
      }
      activeDistinct += (next > 0) - (old > 0);
      return old > 0 && next <= 0 && hasExtreme &&
          MinMaxEqual<T>{}(input, extreme);
    }

    void add(const T& input, int64_t delta) {
      if (delta > 0 && (activeDistinct == 0 || isBetter(input, extreme))) {
        setExtreme(input);
      }
      const bool removed = updateCount(input, delta);
      if (!activeDistinct) {
        clearExtreme();
      } else if (removed) {
        rebuildExtreme();
      }
    }
  };

  template <typename T>
  class AggregateImpl final : public exec::Aggregate,
                              public stateful::RetractableAggregate {
   public:
    AggregateImpl(TypePtr resultType, TypePtr valueType)
        : exec::Aggregate(std::move(resultType)),
          valueType_(std::move(valueType)) {}

    int32_t accumulatorFixedWidthSize() const override {
      return sizeof(Accumulator<T>);
    }

    int32_t accumulatorAlignmentSize() const override {
      return alignof(Accumulator<T>);
    }

    bool isFixedSize() const override {
      return false;
    }

    void addRawInput(
        char** groups,
        const SelectivityVector& rows,
        const std::vector<VectorPtr>& args,
        bool /*mayPushdown*/) override {
      decodedValue_.decode(*args[0], rows);
      rows.applyToSelected([&](vector_size_t row) {
        if (decodedValue_.isNullAt(row)) {
          return;
        }
        auto tracker = trackRowSize(groups[row]);
        updateRawValue(groups[row], row, 1);
      });
    }

    void retractRawInput(
        char** groups,
        const SelectivityVector& rows,
        const std::vector<VectorPtr>& args,
        bool /*mayPushdown*/) override {
      decodedValue_.decode(*args[0], rows);
      rows.applyToSelected([&](vector_size_t row) {
        if (decodedValue_.isNullAt(row)) {
          return;
        }
        auto tracker = trackRowSize(groups[row]);
        updateRawValue(groups[row], row, -1);
      });
    }

    void addSingleGroupRawInput(
        char* group,
        const SelectivityVector& rows,
        const std::vector<VectorPtr>& args,
        bool /*mayPushdown*/) override {
      decodedValue_.decode(*args[0], rows);
      auto tracker = trackRowSize(group);
      rows.applyToSelected([&](vector_size_t row) {
        if (!decodedValue_.isNullAt(row)) {
          updateRawValue(group, row, 1);
        }
      });
    }

    void addIntermediateResults(
        char** groups,
        const SelectivityVector& rows,
        const std::vector<VectorPtr>& args,
        bool /*mayPushdown*/) override {
      const auto* maps = decodeIntermediate(args[0], rows);
      bool rebuild = false;
      rows.applyToSelected([&](vector_size_t row) {
        if (decodedIntermediate_.isNullAt(row)) {
          return;
        }
        auto tracker = trackRowSize(groups[row]);
        rebuild |= mergeIntermediateRow(groups[row], row, *maps);
      });
      // Flink refreshes a removed extreme after consuming the entire iterable.
      if (rebuild) {
        rows.applyToSelected([&](vector_size_t row) {
          if (!decodedIntermediate_.isNullAt(row)) {
            auto* acc = value<Accumulator<T>>(groups[row]);
            if (acc->needsRebuild) {
              auto tracker = trackRowSize(groups[row]);
              acc->rebuildExtreme();
              acc->needsRebuild = false;
            }
          }
        });
      }
    }

    void addSingleGroupIntermediateResults(
        char* group,
        const SelectivityVector& rows,
        const std::vector<VectorPtr>& args,
        bool /*mayPushdown*/) override {
      const auto* maps = decodeIntermediate(args[0], rows);
      auto tracker = trackRowSize(group);
      rows.applyToSelected([&](vector_size_t row) {
        if (!decodedIntermediate_.isNullAt(row)) {
          mergeIntermediateRow(group, row, *maps);
        }
      });
      auto* acc = value<Accumulator<T>>(group);
      if (acc->needsRebuild) {
        acc->rebuildExtreme();
        acc->needsRebuild = false;
      }
    }

    void extractValues(char** groups, int32_t numGroups, VectorPtr* result)
        override {
      VELOX_CHECK(result);
      auto* values = (*result)->as<FlatVector<T>>();
      VELOX_CHECK_NOT_NULL(values);
      values->resize(numGroups);
      auto* rawNulls = getRawNulls(values);

      for (int32_t i = 0; i < numGroups; ++i) {
        const auto* accumulator = value<Accumulator<T>>(groups[i]);
        if (accumulator->activeDistinct == 0) {
          values->setNull(i, true);
        } else {
          clearNull(rawNulls, i);
          VELOX_DCHECK(accumulator->hasExtreme);
          values->set(i, accumulator->extreme);
        }
      }
    }

    void extractAccumulators(
        char** groups,
        int32_t numGroups,
        VectorPtr* result) override {
      VELOX_CHECK(result);
      auto* states = (*result)->as<RowVector>();
      VELOX_CHECK_NOT_NULL(states);
      states->resize(numGroups);
      auto* extremes = states->childAt(0)->asFlatVector<T>();
      auto* sizes = states->childAt(1)->asFlatVector<int64_t>();
      auto* mapVector = states->childAt(2)->as<MapVector>();
      VELOX_CHECK_NOT_NULL(mapVector);
      mapVector->resize(numGroups);

      auto& mapKeys = mapVector->mapKeys();
      auto& mapValues = mapVector->mapValues();
      VELOX_CHECK_NOT_NULL(mapKeys);
      VELOX_CHECK_NOT_NULL(mapValues);

      vector_size_t numElements = 0;
      for (int32_t i = 0; i < numGroups; ++i) {
        numElements += value<Accumulator<T>>(groups[i])->counts.size();
      }
      mapKeys->resize(numElements);
      mapValues->resize(numElements);

      auto* flatKeys = mapKeys->as<FlatVector<T>>();
      auto* flatValues = mapValues->as<FlatVector<int64_t>>();
      VELOX_CHECK_NOT_NULL(flatKeys);
      VELOX_CHECK_NOT_NULL(flatValues);

      vector_size_t offset = 0;
      for (int32_t i = 0; i < numGroups; ++i) {
        const auto* accumulator = value<Accumulator<T>>(groups[i]);
        const auto mapSize =
            static_cast<vector_size_t>(accumulator->counts.size());
        mapVector->setOffsetAndSize(i, offset, mapSize);
        if (mapSize == 0) {
          states->setNull(i, true);
          continue;
        }

        states->setNull(i, false);
        sizes->set(i, accumulator->activeDistinct);
        if (accumulator->activeDistinct) {
          extremes->set(i, accumulator->extreme);
        } else {
          extremes->setNull(i, true);
        }
        mapVector->setNull(i, false);
        for (const auto& [key, count] : accumulator->counts) {
          flatKeys->set(offset, key);
          flatValues->set(offset, count);
          ++offset;
        }
      }
    }

   protected:
    void initializeNewGroupsInternal(
        char** groups,
        folly::Range<const vector_size_t*> indices) override {
      exec::Aggregate::setAllNulls(groups, indices);
      for (auto index : indices) {
        new (groups[index] + offset_) Accumulator<T>(allocator_);
      }
    }

    void destroyInternal(folly::Range<char**> groups) override {
      destroyAccumulators<Accumulator<T>>(groups);
    }

   private:
    void updateRawValue(char* group, vector_size_t row, int64_t delta) {
      auto* accumulator = value<Accumulator<T>>(group);
      accumulator->add(decodedValue_.valueAt<T>(row), delta);
      updateGroupNull(group);
    }

    void updateGroupNull(char* group) {
      if (value<Accumulator<T>>(group)->counts.empty()) {
        setNull(group);
      } else {
        clearNull(group);
      }
    }

    const MapVector* decodeIntermediate(
        const VectorPtr& input,
        const SelectivityVector& rows) {
      decodedIntermediate_.decode(*input, rows);
      const auto* states = decodedIntermediate_.base()->as<RowVector>();
      VELOX_USER_CHECK(
          states && states->type()->equivalent(*retractStateType(valueType_)),
          "Unexpected MIN/MAX retract intermediate type");
      decodedExtremes_.decode(*states->childAt(0));
      decodedSizes_.decode(*states->childAt(1));
      decodedMaps_.decode(*states->childAt(2));
      const auto* maps = decodedMaps_.base()->as<MapVector>();
      VELOX_CHECK_NOT_NULL(maps);
      decodedMapKeys_.decode(*maps->mapKeys());
      decodedMapValues_.decode(*maps->mapValues());
      return maps;
    }

    bool mergeIntermediateRow(
        char* group,
        vector_size_t row,
        const MapVector& maps) {
      const auto index = decodedIntermediate_.index(row);
      VELOX_USER_CHECK(
          !decodedSizes_.isNullAt(index) && !decodedMaps_.isNullAt(index),
          "Missing MIN/MAX retract state");
      const auto mapRow = decodedMaps_.index(index);
      const auto offset = maps.offsetAt(mapRow);
      const auto size = maps.sizeAt(mapRow);
      auto* accumulator = value<Accumulator<T>>(group);

      const auto incoming = decodedSizes_.valueAt<int64_t>(index);
      VELOX_USER_CHECK(
          incoming >= 0 && incoming <= size, "Invalid MIN/MAX distinct count");
      if (incoming > 0) {
        VELOX_USER_CHECK(
            !decodedExtremes_.isNullAt(index), "Missing MIN/MAX extreme");
        const auto input = decodedExtremes_.valueAt<T>(index);
        if (!accumulator->activeDistinct ||
            accumulator->isBetter(input, accumulator->extreme)) {
          accumulator->setExtreme(input);
        }
      }
      bool rebuild = false;
      for (vector_size_t i = offset; i < offset + size; ++i) {
        VELOX_USER_CHECK(
            !decodedMapKeys_.isNullAt(i),
            "MIN/MAX retract intermediate map contains a null key");
        VELOX_USER_CHECK(
            !decodedMapValues_.isNullAt(i),
            "MIN/MAX retract intermediate map contains a null count");
        rebuild |= accumulator->updateCount(
            decodedMapKeys_.valueAt<T>(i),
            decodedMapValues_.valueAt<int64_t>(i));
      }
      accumulator->needsRebuild |= rebuild;
      VELOX_USER_CHECK(
          !accumulator->activeDistinct || accumulator->hasExtreme,
          "Missing MIN/MAX extreme");
      updateGroupNull(group);
      return rebuild;
    }

    DecodedVector decodedExtremes_;
    DecodedVector decodedSizes_;
    DecodedVector decodedMaps_;
    TypePtr valueType_;
    DecodedVector decodedValue_;
    DecodedVector decodedIntermediate_;
    DecodedVector decodedMapKeys_;
    DecodedVector decodedMapValues_;
  };

  template <typename T>
  static std::unique_ptr<exec::Aggregate> create(
      TypePtr resultType,
      const TypePtr& valueType) {
    return std::make_unique<AggregateImpl<T>>(std::move(resultType), valueType);
  }
};

std::unique_ptr<exec::Aggregate> createRetractableMinMax(
    const std::string& name,
    bool min,
    core::AggregationNode::Step step,
    const std::vector<TypePtr>& argTypes,
    const TypePtr& resultType) {
  VELOX_CHECK_EQ(argTypes.size(), 1, "{} takes one argument", name);
  if (!exec::isRawInput(step)) {
    VELOX_USER_CHECK(
        argTypes[0]->isRow() && argTypes[0]->size() == 3 &&
            argTypes[0]->equivalent(*retractStateType(argTypes[0]->childAt(0))),
        "{} requires ROW(T, BIGINT, MAP(T, BIGINT)) intermediate state, got {}",
        name,
        argTypes[0]->toString());
  }
  const auto& valueType =
      exec::isRawInput(step) ? argTypes[0] : argTypes[0]->childAt(0);
  VELOX_CHECK(
      isSupportedRetractType(valueType),
      "Unsupported input type for {} aggregation: {}",
      name,
      valueType->toString());

  if (valueType->equivalent(*BOOLEAN())) {
    return min
        ? RetractableMinMaxAggregate<true>::create<bool>(resultType, valueType)
        : RetractableMinMaxAggregate<false>::create<bool>(
              resultType, valueType);
  }
  if (valueType->equivalent(*TINYINT())) {
    return min ? RetractableMinMaxAggregate<true>::create<int8_t>(
                     resultType, valueType)
               : RetractableMinMaxAggregate<false>::create<int8_t>(
                     resultType, valueType);
  }
  if (valueType->equivalent(*SMALLINT())) {
    return min ? RetractableMinMaxAggregate<true>::create<int16_t>(
                     resultType, valueType)
               : RetractableMinMaxAggregate<false>::create<int16_t>(
                     resultType, valueType);
  }
  if (valueType->equivalent(*INTEGER())) {
    return min ? RetractableMinMaxAggregate<true>::create<int32_t>(
                     resultType, valueType)
               : RetractableMinMaxAggregate<false>::create<int32_t>(
                     resultType, valueType);
  }
  if (valueType->equivalent(*BIGINT()) || valueType->isShortDecimal()) {
    return min ? RetractableMinMaxAggregate<true>::create<int64_t>(
                     resultType, valueType)
               : RetractableMinMaxAggregate<false>::create<int64_t>(
                     resultType, valueType);
  }
  if (valueType->equivalent(*VARCHAR())) {
    return min ? RetractableMinMaxAggregate<true>::create<StringView>(
                     resultType, valueType)
               : RetractableMinMaxAggregate<false>::create<StringView>(
                     resultType, valueType);
  }
  if (valueType->equivalent(*REAL())) {
    return min
        ? RetractableMinMaxAggregate<true>::create<float>(resultType, valueType)
        : RetractableMinMaxAggregate<false>::create<float>(
              resultType, valueType);
  }
  if (valueType->equivalent(*DOUBLE())) {
    return min ? RetractableMinMaxAggregate<true>::create<double>(
                     resultType, valueType)
               : RetractableMinMaxAggregate<false>::create<double>(
                     resultType, valueType);
  }
  if (valueType->isDate()) {
    return min ? RetractableMinMaxAggregate<true>::create<int32_t>(
                     resultType, valueType)
               : RetractableMinMaxAggregate<false>::create<int32_t>(
                     resultType, valueType);
  }
  if (valueType->kind() == TypeKind::TIMESTAMP) {
    return min ? RetractableMinMaxAggregate<true>::create<Timestamp>(
                     resultType, valueType)
               : RetractableMinMaxAggregate<false>::create<Timestamp>(
                     resultType, valueType);
  }
  if (valueType->isLongDecimal()) {
    return min ? RetractableMinMaxAggregate<true>::create<int128_t>(
                     resultType, valueType)
               : RetractableMinMaxAggregate<false>::create<int128_t>(
                     resultType, valueType);
  }
  VELOX_UNREACHABLE(
      "Unsupported input type for {} aggregation: {}",
      name,
      valueType->toString());
}

void registerOrdinaryMinMax(
    const std::string& name,
    bool min,
    bool withCompanionFunctions,
    bool overwrite) {
  auto flinkFactory = min
      ? getMinFunctionFactory(
            name,
            CompareFlags::NullHandlingMode::kNullAsIndeterminate,
            TimestampPrecision::kNanoseconds)
      : getMaxFunctionFactory(
            name,
            CompareFlags::NullHandlingMode::kNullAsIndeterminate,
            TimestampPrecision::kNanoseconds);

  // All overloads share this flag. For REAL and DOUBLE, NaNs and signed
  // zeros make the result depend on input order.
  exec::registerAggregateFunction(
      name,
      ordinarySignatures(),
      [name, min, flinkFactory = std::move(flinkFactory)](
          core::AggregationNode::Step step,
          const std::vector<TypePtr>& argTypes,
          const TypePtr& resultType,
          const core::QueryConfig& config) -> std::unique_ptr<exec::Aggregate> {
        VELOX_CHECK_EQ(argTypes.size(), 1, "{} takes one argument", name);
        if (argTypes[0]->equivalent(*REAL())) {
          if (min) {
            return std::make_unique<
                OrdinaryFloatingMinMaxAggregate<true, float>>(resultType);
          }
          return std::make_unique<
              OrdinaryFloatingMinMaxAggregate<false, float>>(resultType);
        }
        if (argTypes[0]->equivalent(*DOUBLE())) {
          if (min) {
            return std::make_unique<
                OrdinaryFloatingMinMaxAggregate<true, double>>(resultType);
          }
          return std::make_unique<
              OrdinaryFloatingMinMaxAggregate<false, double>>(resultType);
        }
        return flinkFactory(step, argTypes, resultType, config);
      },
      {true /*orderSensitive*/, false /*companionFunction*/},
      withCompanionFunctions,
      overwrite);
}

void registerRetractableMinMax(
    const std::string& name,
    bool min,
    bool withCompanionFunctions,
    bool overwrite) {
  exec::registerAggregateFunction(
      name,
      retractableSignatures(),
      [name, min](
          core::AggregationNode::Step step,
          const std::vector<TypePtr>& argTypes,
          const TypePtr& resultType,
          const core::QueryConfig& /*config*/)
          -> std::unique_ptr<exec::Aggregate> {
        return createRetractableMinMax(name, min, step, argTypes, resultType);
      },
      {false /*orderSensitive*/, false /*companionFunction*/},
      withCompanionFunctions,
      overwrite);
}

} // namespace

void registerMinMaxAggregates(
    const std::string& prefix,
    bool withCompanionFunctions,
    bool overwrite) {
  registerOrdinaryMinMax(
      prefix + "min", true, withCompanionFunctions, overwrite);
  registerOrdinaryMinMax(
      prefix + "max", false, withCompanionFunctions, overwrite);
  registerRetractableMinMax(
      prefix + "min_with_retract", true, withCompanionFunctions, overwrite);
  registerRetractableMinMax(
      prefix + "max_with_retract", false, withCompanionFunctions, overwrite);
}

} // namespace facebook::velox::aggregate::flinksql
