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
#pragma once

#include <cstdint>
#include <memory>
#include <vector>

#include "velox/experimental/stateful/rank/AbstractTopNRanker.h"
#include "velox/experimental/stateful/state/HeapValueState.h"

namespace facebook::velox::stateful {

class AppendOnlyFirstNRanker;

namespace test {
class AbstractTopNRankerTestBase;
class AppendOnlyFirstNRankerTest;
} // namespace test

/// The streaming FirstN rank operator - the mirror of Flink
/// AppendOnlyFirstNFunction over an insert-only stream, the third sibling
/// under AbstractTopNRanker next to FastTop1Ranker and
/// AppendOnlyTopNRanker: the first rankEnd rows of every key in arrival
/// order, with or without the row-number column, with or without an offset
/// window. The shape is the one Flink identifies ahead of Top1 (a single
/// proctime ascending sort key); the identification runs on the Flink
/// logical types at translation and reaches this side as the firstN plan
/// flag (AbstractTopNRanker::isFirstN), so the operator never reads a sort
/// key: the row number is the arrival count of the key.
///
/// The state is one counter per key in a ValueState under
/// "rank-first-n-counter" (the Flink counterState shape) - the only state
/// of the operator. No row is ever stored: an emitted row is a transient
/// container row, materialized into the batch's output and reclaimed at the
/// batch boundary. There is no cache (the Flink function has none).
///
/// A row under a key whose counter reached rankEnd is dropped with no state
/// write and no emission; every other row increments the counter and emits
/// +I - carrying its rank when the plan outputs the row number or the
/// window has an offset, so the base isInRankRange gate drops the rows
/// below rankStart. The FirstN semantics never emit -U, +U or -D.
class AppendOnlyFirstNRanker : public AbstractTopNRanker {
 public:
  /// The same four parameters as the base constructor; 'node' must be a
  /// StreamTopNNode of the FirstN shape (the firstN plan flag set, fail
  /// loud otherwise).
  AppendOnlyFirstNRanker(
      int32_t operatorId,
      exec::DriverCtx* driverCtx,
      const std::shared_ptr<const core::PlanNode>& node,
      std::vector<StatefulOperatorPtr> targets);

  void close() override;

  /// State introspection for the unit tests (the counter assertions); the
  /// shared rank fixture is a friend too.
  friend class test::AbstractTopNRankerTestBase;
  friend class test::AppendOnlyFirstNRankerTest;

 private:
  void registerState() override;

  void processRow(const RowContainerStateKey& key, vector_size_t inputRow)
      override;

  /// The FirstN state: the arrival count of each key (nullptr when the key
  /// has none yet - the Flink state.value() == null). A scalar, never a
  /// container row pointer, so it takes no part in the batch-boundary
  /// reclaim of the stored rows.
  std::shared_ptr<
      ValueState<RowContainerStateKey, VoidNamespace, std::shared_ptr<int64_t>>>
      counterState_;
};

} // namespace facebook::velox::stateful
