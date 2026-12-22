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
#include "velox/exec/Aggregate.h"
#include "velox/experimental/stateful/WindowAggregator.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::stateful {

// Count star detection (Flink indexOfCountStar): the first zero-argument
// COUNT call that carries no filter (Flink AggregateUtil requires filterArg
// < 0). A filtered COUNT(*) is not a count star: the empty-window check
// stays disabled and zero-count windows emit.
int32_t findCountStarIndex(
    const std::vector<core::AggregationNode::Aggregate>& aggregates,
    bool requireCountStar) {
  int32_t index = -1;
  for (size_t i = 0; i < aggregates.size(); ++i) {
    const auto& aggregate = aggregates[i];
    if (aggregate.call->name() == "count" && aggregate.call->inputs().empty() &&
        aggregate.mask == nullptr && !aggregate.distinct &&
        aggregate.sortingKeys.empty()) {
      index = static_cast<int32_t>(i);
      break;
    }
  }
  if (requireCountStar) {
    VELOX_CHECK(
        index >= 0,
        "Hopping window requires a COUNT(*) in the aggregate functions.");
  }
  return index;
}

// Empty-window check (Flink WindowIsEmptySupplier): true when the count
// star reads 0. The value is read through the aggregate function, the same
// way emitWindowResult reads a result column, so the check does not depend
// on the accumulator row layout or on the state backend. Only reached for
// windows that carry a count star (the caller checks the index).
bool countStarIsZero(
    exec::Aggregate& countStar,
    char* row,
    memory::MemoryPool* pool) {
  // extractValues writes into a caller-allocated flat vector of the
  // aggregate's value type (SimpleNumericAggregate::doExtractValues).
  VectorPtr result = BaseVector::create(BIGINT(), 1, pool);
  countStar.extractValues(&row, 1, &result);
  return result->as<SimpleVector<int64_t>>()->valueAt(0) == 0;
}

} // namespace facebook::velox::stateful
