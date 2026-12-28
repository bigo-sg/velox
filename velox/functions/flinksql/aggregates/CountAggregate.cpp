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
#include "velox/functions/flinksql/aggregates/CountAggregate.h"

#include <type_traits>

#include "velox/exec/Aggregate.h"
#include "velox/experimental/stateful/agg/RetractableAggregate.h"
#include "velox/functions/lib/aggregates/SimpleNumericAggregate.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::aggregate::flinksql {
namespace {

using functions::aggregate::SimpleNumericAggregate;

/// Flink CountAggFunction: COUNT(expr) counts non-null values, while the
/// no-argument COUNT(*) counts all rows. The result is BIGINT and never null;
/// empty/all-null input returns zero. Retraction decrements non-null inputs,
/// including across zero into negative counts, and merge adds BIGINT counts.
class CountAggregate final
    : public SimpleNumericAggregate<bool, int64_t, int64_t>,
      public stateful::RetractableAggregate {
 public:
  CountAggregate() : SimpleNumericAggregate(BIGINT()) {}

  int32_t accumulatorFixedWidthSize() const override {
    return sizeof(int64_t);
  }

  // The accumulator is accessed through typed int64_t loads and stores, and
  // RowContainer aligns an accumulator's offset only by this value.
  int32_t accumulatorAlignmentSize() const override {
    return alignof(int64_t);
  }

  void extractValues(char** groups, int32_t numGroups, VectorPtr* result)
      override {
    doExtractValues(groups, numGroups, result, [&](char* group) {
      return *exec::Aggregate::value<int64_t>(group);
    });
  }

  void addRawInput(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    updateRawRows(groups, rows, args, 1);
  }

  void retractRawInput(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    updateRawRows(groups, rows, args, -1);
  }

  void addSingleGroupRawInput(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    if (args.empty()) {
      addToGroup(group, rows.countSelected());
      return;
    }

    DecodedVector decoded(*args[0], rows);
    if (decoded.isConstantMapping()) {
      if (!decoded.isNullAt(0)) {
        addToGroup(group, rows.countSelected());
      }
    } else if (decoded.mayHaveNulls()) {
      int64_t nonNullCount = 0;
      rows.applyToSelected([&](vector_size_t i) {
        if (!decoded.isNullAt(i)) {
          ++nonNullCount;
        }
      });
      addToGroup(group, nonNullCount);
    } else {
      addToGroup(group, rows.countSelected());
    }
  }

  void addIntermediateResults(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    DecodedVector decoded(*args[0], rows);
    rows.applyToSelected([&](vector_size_t i) {
      if (!decoded.isNullAt(i)) {
        addToGroup(groups[i], decoded.valueAt<int64_t>(i));
      }
    });
  }

  void addSingleGroupIntermediateResults(
      char* group,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      bool /*mayPushdown*/) override {
    DecodedVector decoded(*args[0], rows);
    rows.applyToSelected([&](vector_size_t i) {
      if (!decoded.isNullAt(i)) {
        addToGroup(group, decoded.valueAt<int64_t>(i));
      }
    });
  }

 private:
  void addToGroup(char* group, int64_t count) {
    auto* current = exec::Aggregate::value<int64_t>(group);
    *current = static_cast<int64_t>(
        static_cast<uint64_t>(*current) + static_cast<uint64_t>(count));
  }

  void updateRows(
      char** groups,
      const SelectivityVector& rows,
      const DecodedVector& decoded,
      int64_t delta) {
    if (decoded.isConstantMapping()) {
      if (!decoded.isNullAt(0)) {
        rows.applyToSelected(
            [&](vector_size_t i) { addToGroup(groups[i], delta); });
      }
      return;
    }
    if (decoded.mayHaveNulls()) {
      rows.applyToSelected([&](vector_size_t i) {
        if (!decoded.isNullAt(i)) {
          addToGroup(groups[i], delta);
        }
      });
    } else {
      rows.applyToSelected(
          [&](vector_size_t i) { addToGroup(groups[i], delta); });
    }
  }

  void updateRawRows(
      char** groups,
      const SelectivityVector& rows,
      const std::vector<VectorPtr>& args,
      int64_t delta) {
    if (args.empty()) {
      rows.applyToSelected(
          [&](vector_size_t i) { addToGroup(groups[i], delta); });
      return;
    }
    DecodedVector decoded(*args[0], rows);
    updateRows(groups, rows, decoded, delta);
  }

  void initializeNewGroupsInternal(
      char** groups,
      folly::Range<const vector_size_t*> indices) override {
    // Count is never null; the null bit stays clear as in the baseline count.
    for (auto i : indices) {
      *exec::Aggregate::value<int64_t>(groups[i]) = 0;
    }
  }
};

} // namespace

void registerCountAggregate(
    const std::string& prefix,
    bool withCompanionFunctions,
    bool overwrite) {
  std::vector<std::shared_ptr<exec::AggregateFunctionSignature>> signatures{
      exec::AggregateFunctionSignatureBuilder()
          .returnType("bigint")
          .intermediateType("bigint")
          .build(),
      exec::AggregateFunctionSignatureBuilder()
          .typeVariable("T")
          .returnType("bigint")
          .intermediateType("bigint")
          .argumentType("T")
          .build(),
  };

  const auto name = prefix + "count";
  exec::registerAggregateFunction(
      name,
      std::move(signatures),
      [name](
          core::AggregationNode::Step /*step*/,
          const std::vector<TypePtr>& argTypes,
          const TypePtr& resultType,
          const core::QueryConfig& /*config*/)
          -> std::unique_ptr<exec::Aggregate> {
        VELOX_CHECK_LE(
            argTypes.size(), 1, "{} takes at most one argument", name);
        VELOX_CHECK_EQ(
            resultType->kind(),
            TypeKind::BIGINT,
            "flinksql {} result type {} must be BIGINT",
            name,
            resultType->toString());
        return std::make_unique<CountAggregate>();
      },
      {false /*orderSensitive*/, false /*companionFunction*/},
      withCompanionFunctions,
      overwrite);
}

} // namespace facebook::velox::aggregate::flinksql
