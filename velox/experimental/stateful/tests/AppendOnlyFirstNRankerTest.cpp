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
#include "velox/experimental/stateful/rank/AppendOnlyFirstNRanker.h"
#include "velox/experimental/stateful/rank/AppendOnlyTopNRanker.h"
#include "velox/experimental/stateful/rank/FastTop1Ranker.h"
#include "velox/experimental/stateful/tests/AbstractTopNRankerTestBase.h"

#include <folly/init/Init.h>
#include <gtest/gtest.h>

#include <optional>
#include <utility>
#include <vector>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/core/PlanFragment.h"
#include "velox/core/PlanNode.h"
#include "velox/exec/PartitionFunction.h"
#include "velox/experimental/stateful/RowKind.h"
#include "velox/experimental/stateful/StatefulPlanNode.h"
#include "velox/experimental/stateful/StatefulPlanner.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/type/Type.h"

namespace facebook::velox::stateful::test {

namespace {

// The input of the Flink AppendOnlyFirstNFunctionTest, mapped onto the
// (k, v) fixture: book -> k=2 (v 12, 19, 11), fruit -> k=1 (v 33, 44, 22),
// in the Flink order.
std::vector<std::pair<int64_t, int64_t>> flinkInput() {
  return {{2, 12}, {2, 19}, {2, 11}, {1, 33}, {1, 44}, {1, 22}};
}

} // namespace

// The FirstN target's fixture: the shared rank fixture plus the FirstN-only
// state introspection (the counter handle). The feed helpers of the shared
// fixture read R::cache_ and do not instantiate for the FirstN class (it
// has no cache), so the FirstN target feeds its operator directly.
class AppendOnlyFirstNRankerTest : public AbstractTopNRankerTestBase {
 protected:
  RankChain<AppendOnlyFirstNRanker> makeChain(
      const RankTestSpec& spec,
      bool keyedTarget = false) {
    return makeChainFor<AppendOnlyFirstNRanker>(
        spec, 0, kMaxParallelism, keyedTarget);
  }

  RankChain<AppendOnlyFirstNRanker> makeChainWithoutStateBackend(
      const RankTestSpec& spec) {
    return makeChainForWithoutStateBackend<AppendOnlyFirstNRanker>(spec);
  }

  // Whether the FirstN operator's facilities are all released (friend
  // access): its counter handle on top of the base facilities.
  static bool facilitiesReleased(const AppendOnlyFirstNRanker& rank) {
    return rank.counterState_ == nullptr && baseFacilitiesReleased(rank);
  }

  // Feeds one append-only batch (no row-kind column: every row is an
  // INSERT).
  void feedFirstN(AppendOnlyFirstNRanker& rank, const RowVectorPtr& input) {
    rank.addInput(std::make_shared<StreamRecord>("rank", input));
  }

  // Feeds one batch with explicit row kinds.
  void feedFirstNWithKinds(
      AppendOnlyFirstNRanker& rank,
      const RowVectorPtr& input,
      const std::vector<int8_t>& kindValues) {
    rank.addInput(
        std::make_shared<StreamRecord>("rank", input, kinds(kindValues)));
  }

  // The counter of 'key' (friend access, one fresh probe) - nullopt when
  // the key has no counter yet (the Flink state.value() == null).
  std::optional<int64_t> counterOf(AppendOnlyFirstNRanker& rank, int64_t key) {
    return counterOf(rank, batch({{key, 0}}));
  }

  // The counter of the key of the one-row probe batch 'probeRow' (friend
  // access, one fresh probe) - the key may carry null columns.
  std::optional<int64_t> counterOf(
      AppendOnlyFirstNRanker& rank,
      const RowVectorPtr& probeRow) {
    rank.keySelector_->probe(probeRow);
    const auto counter =
        rank.counterState_->value(rank.keySelector_->keys()[0], rank.ns_);
    if (!counter.has_value()) {
      return std::nullopt;
    }
    return **counter;
  }

  // Whether the FirstN operator holds no row storage (friend access):
  // its emissions are the input rows themselves, so it stores no row
  // value and never builds the batch's row encoder.
  bool holdsNoRowStorage(const AppendOnlyFirstNRanker& rank) {
    return rank.encoder_ == nullptr;
  }

  bool hasCounterState(const AppendOnlyFirstNRanker& rank) {
    return rank.counterState_ != nullptr;
  }

  // A FirstN spec of the given range and row-number setting.
  static RankTestSpec
  firstNSpec(int64_t rankStart, int64_t rankEnd, bool outputRankNumber) {
    RankTestSpec spec;
    spec.rankStart = rankStart;
    spec.rankEnd = rankEnd;
    spec.outputRankNumber = outputRankNumber;
    spec.firstN = true;
    return spec;
  }
};

// The FirstN rank range (ConstantRankRange(1,2) and every other range) is
// its own operator class (the Flink AppendOnlyFirstNFunction semantics):
// AppendOnlyFirstNRanker constructs with or without the row-number column,
// under the [1,1] overlap range and under an offset window, and registers
// exactly one state handle - the "rank-first-n-counter" ValueState. There
// is no cache by the type system: the class has no cache member.
TEST_F(AppendOnlyFirstNRankerTest, firstnRankRangeConstructs) {
  auto withRowNumber = makeChain(firstNSpec(1, 2, true));
  EXPECT_TRUE(hasCounterState(*withRowNumber.rank));

  auto withoutRowNumber = makeChain(firstNSpec(1, 2, false));
  EXPECT_TRUE(hasCounterState(*withoutRowNumber.rank));

  // The overlap shape (a single proctime ascending sort key under rn <= 1
  // routes to FirstN in Flink ahead of Top1) and the offset window.
  auto overlap = makeChain(firstNSpec(1, 1, true));
  EXPECT_TRUE(hasCounterState(*overlap.rank));
  auto offset = makeChain(firstNSpec(2, 2, false));
  EXPECT_TRUE(hasCounterState(*offset.rank));
}

// testDisableGenerateUpdateBefore: (1,2) without the row number and with
// generateUpdateBefore off - the first two rows of every key emit +I, the
// third row of a key is dropped. The input is the Flink test input.
TEST_F(AppendOnlyFirstNRankerTest, firstnWithoutRowNumberKeepsFirstN) {
  RankTestSpec spec = firstNSpec(1, 2, false);
  spec.generateUpdateBefore = false;
  auto chain = makeChain(spec);
  feedFirstN(*chain.rank, batch(flinkInput()));
  OutRows expected{
      {0, 2, 12, false, std::nullopt},
      {0, 2, 19, false, std::nullopt},
      {0, 1, 33, false, std::nullopt},
      {0, 1, 44, false, std::nullopt}};
  expectOutRows(drain(*chain.collector, false), expected, "without row number");
  EXPECT_EQ(2, counterOf(*chain.rank, 2));
  EXPECT_EQ(2, counterOf(*chain.rank, 1));
}

// testDisableGenerateUpdateBeforeAndOutputRankNumber: (1,2) with the row
// number - the same four rows, each carrying its arrival rank 1 or 2.
TEST_F(AppendOnlyFirstNRankerTest, firstnWithRowNumberKeepsFirstN) {
  RankTestSpec spec = firstNSpec(1, 2, true);
  spec.generateUpdateBefore = false;
  auto chain = makeChain(spec);
  feedFirstN(*chain.rank, batch(flinkInput()));
  OutRows expected{
      {0, 2, 12, false, 1},
      {0, 2, 19, false, 2},
      {0, 1, 33, false, 1},
      {0, 1, 44, false, 2}};
  expectOutRows(drain(*chain.collector, true), expected, "with row number");
}

// testOutputRankNumberWithConstantRankRange: generateUpdateBefore on
// changes nothing of the FirstN output (the Flink processElement never
// reads it) - the same four +I rows as with the flag off, never a -U.
TEST_F(AppendOnlyFirstNRankerTest, firstnGenerateUpdateBeforeIrrelevant) {
  auto chain = makeChain(firstNSpec(1, 2, true));
  feedFirstN(*chain.rank, batch(flinkInput()));
  OutRows expected{
      {0, 2, 12, false, 1},
      {0, 2, 19, false, 2},
      {0, 1, 33, false, 1},
      {0, 1, 44, false, 2}};
  const auto rows = drain(*chain.collector, true);
  expectOutRows(rows, expected, "generateUpdateBefore on");
  for (const auto& row : rows) {
    EXPECT_EQ(0, row.kind) << "the FirstN path only emits +I";
  }
}

// testConstantRankRangeWithOffset: (2,2) without the row number - only the
// second row of every key emits +I; the first row is counted but stays
// below rankStart, the third row is dropped past rankEnd.
TEST_F(AppendOnlyFirstNRankerTest, firstnOffsetWindowEmitsKthRow) {
  auto chain = makeChain(firstNSpec(2, 2, false));
  feedFirstN(*chain.rank, batch(flinkInput()));
  OutRows expected{
      {0, 2, 19, false, std::nullopt}, {0, 1, 44, false, std::nullopt}};
  expectOutRows(drain(*chain.collector, false), expected, "offset window");
  EXPECT_EQ(2, counterOf(*chain.rank, 2));
  EXPECT_EQ(2, counterOf(*chain.rank, 1));
  // The rows the range gate dropped were never stored: the operator holds
  // no row storage at all.
  EXPECT_TRUE(holdsNoRowStorage(*chain.rank));
}

// The offset window with the row number (the third Flink shape, rn = K..N):
// the ranks below rankStart are swallowed by the range gate, the emitted
// rows carry their arrival rank, and the counter stops at rankEnd.
TEST_F(AppendOnlyFirstNRankerTest, firstnOffsetWindowWithRowNumber) {
  auto chain = makeChain(firstNSpec(2, 3, true));
  feedFirstN(*chain.rank, batch({{2, 12}, {2, 19}, {2, 11}, {2, 30}}));
  OutRows expected{{0, 2, 19, false, 2}, {0, 2, 11, false, 3}};
  expectOutRows(drain(*chain.collector, true), expected, "offset with number");
  EXPECT_EQ(3, counterOf(*chain.rank, 2));
  // The gated-away first row (rank 1, below rankStart) leaves nothing
  // behind either: no row of this operator is ever stored.
  EXPECT_TRUE(holdsNoRowStorage(*chain.rank));
}

// testConstantRankRangeWithoutOffset: (1,2) without the row number and
// generateUpdateBefore on - row for row the same output as with the flag
// off.
TEST_F(
    AppendOnlyFirstNRankerTest,
    firstnWithoutRowNumberGenerateUpdateBeforeIrrelevant) {
  auto chain = makeChain(firstNSpec(1, 2, false));
  feedFirstN(*chain.rank, batch(flinkInput()));
  OutRows expected{
      {0, 2, 12, false, std::nullopt},
      {0, 2, 19, false, std::nullopt},
      {0, 1, 33, false, std::nullopt},
      {0, 1, 44, false, std::nullopt}};
  expectOutRows(
      drain(*chain.collector, false), expected, "generateUpdateBefore on");
}

// The explicit INSERT row kinds run the FirstN path exactly like the
// append-only batches: the same input produces the same changelog under
// either feeding form.
TEST_F(AppendOnlyFirstNRankerTest, firstnExplicitInsertKindsEquivalent) {
  auto appendOnly = makeChain(firstNSpec(1, 2, true));
  feedFirstN(*appendOnly.rank, batch(flinkInput()));
  auto explicitInsert = makeChain(firstNSpec(1, 2, true));
  feedFirstNWithKinds(
      *explicitInsert.rank,
      batch(flinkInput()),
      std::vector<int8_t>(flinkInput().size(), 0));
  expectOutRows(
      drain(*explicitInsert.collector, true),
      drain(*appendOnly.collector, true),
      "explicit INSERT kinds");
  EXPECT_EQ(2, counterOf(*explicitInsert.rank, 2));
  EXPECT_EQ(2, counterOf(*explicitInsert.rank, 1));
}

// An empty batch produces nothing and touches no state.
TEST_F(AppendOnlyFirstNRankerTest, firstnEmptyBatchProducesNoOutput) {
  auto chain = makeChain(firstNSpec(1, 2, true));
  feedFirstN(*chain.rank, batch({}));
  EXPECT_TRUE(chain.collector->collected().empty());
  EXPECT_EQ(std::nullopt, counterOf(*chain.rank, 1));
}

// The counter stops at rankEnd: the rows past the first rankEnd rows of a
// key are dropped without a state write, across batches - the counter
// stays at rankEnd and exactly rankEnd rows were emitted.
TEST_F(AppendOnlyFirstNRankerTest, firstnCounterSaturatesAtRankEnd) {
  const int64_t rankEnd = 3;
  auto chain = makeChain(firstNSpec(1, rankEnd, true));
  feedFirstN(*chain.rank, batch({{1, 30}, {1, 20}}));
  EXPECT_EQ(2, counterOf(*chain.rank, 1));
  feedFirstN(*chain.rank, batch({{1, 10}, {1, 40}, {1, 50}, {1, 60}}));
  EXPECT_EQ(rankEnd, counterOf(*chain.rank, 1));
  // One record per batch that emitted; the second batch emitted one row.
  ASSERT_EQ(2, chain.collector->collected().size());
  OutRows expected{
      {0, 1, 30, false, 1}, {0, 1, 20, false, 2}, {0, 1, 10, false, 3}};
  expectOutRows(drain(*chain.collector, true), expected, "saturated");
  // A further batch of the key changes nothing.
  feedFirstN(*chain.rank, batch({{1, 0}}));
  EXPECT_EQ(rankEnd, counterOf(*chain.rank, 1));
  EXPECT_EQ(2, chain.collector->collected().size());
  // The counter is per key: a new key starts from zero.
  feedFirstN(*chain.rank, batch({{2, 5}}));
  EXPECT_EQ(1, counterOf(*chain.rank, 2));
  EXPECT_EQ(rankEnd, counterOf(*chain.rank, 1));
}

// The FirstN state stores no rows: the operator holds no row storage at
// all (its emissions are the input rows) and every key holds exactly one
// counter.
TEST_F(AppendOnlyFirstNRankerTest, firstnStateStoresNoRows) {
  auto chain = makeChain(firstNSpec(1, 2, true));
  feedFirstN(*chain.rank, batch({{1, 30}, {2, 50}, {1, 20}}));
  EXPECT_TRUE(holdsNoRowStorage(*chain.rank));
  feedFirstN(*chain.rank, batch({{3, 7}, {2, 40}, {1, 99}, {3, 8}}));
  EXPECT_TRUE(holdsNoRowStorage(*chain.rank));
  EXPECT_EQ(2, counterOf(*chain.rank, 1));
  EXPECT_EQ(2, counterOf(*chain.rank, 2));
  EXPECT_EQ(2, counterOf(*chain.rank, 3));
}

// One batch carrying several keys out of order: every key keeps its own
// counter - the first rankEnd rows of each key emit +I in the batch's row
// order, the rest is dropped; the partition isolates the state.
TEST_F(AppendOnlyFirstNRankerTest, firstnMultiKeyInterleavedBatch) {
  auto chain = makeChain(firstNSpec(1, 2, true));
  feedFirstN(
      *chain.rank,
      batch({{1, 30}, {2, 50}, {1, 20}, {2, 40}, {1, 10}, {3, 7}}));
  OutRows expected{
      {0, 1, 30, false, 1},
      {0, 2, 50, false, 1},
      {0, 1, 20, false, 2},
      {0, 2, 40, false, 2},
      {0, 3, 7, false, 1}};
  expectOutRows(drain(*chain.collector, true), expected, "interleaved");
  ASSERT_EQ(1, chain.collector->collected().size());
  EXPECT_EQ(5, chain.collector->collected()[0]->record()->size());
  EXPECT_EQ(2, counterOf(*chain.rank, 1));
  EXPECT_EQ(2, counterOf(*chain.rank, 2));
  EXPECT_EQ(1, counterOf(*chain.rank, 3));
}

// FirstN never reads the sort keys: the row number is the arrival count,
// not a sort-key position - a batch whose sort-key values arrive in
// descending order, with a null sort key in between, emits in arrival
// order and the null sort key needs no special handling.
TEST_F(AppendOnlyFirstNRankerTest, firstnIgnoresSortKeyValues) {
  auto chain = makeChain(firstNSpec(1, 3, true));
  feedFirstN(*chain.rank, batchWithNullV({30, std::nullopt, 10}));
  OutRows expected{
      {0, 1, 30, false, 1}, {0, 1, 0, true, 2}, {0, 1, 10, false, 3}};
  expectOutRows(drain(*chain.collector, true), expected, "arrival order");
}

// The FirstN shape keeps the insert-only gate of the base skeleton and
// groups null partition keys the way Flink's keyBy does: a non-INSERT row
// kind rejects the whole batch before any state work (no counter is
// written), the rows (NULL, 30) and (NULL, 20) share one FirstN group -
// with rankEnd 2 they are its first two rows, rank 1 and rank 2 - a row of
// key 2 is another group counting from one, a third null-key row is past
// the window of its group, and the chain keeps running after the rejected
// batch.
TEST_F(AppendOnlyFirstNRankerTest, firstnMixedKindsFailLoudAndNullKeyGroups) {
  auto chain = makeChain(firstNSpec(1, 2, true));
  VELOX_ASSERT_UNSUPPORTED_THROW(
      feedFirstNWithKinds(*chain.rank, batch({{1, 30}, {1, 20}}), {0, 2}),
      "only supports insert-only input");
  EXPECT_EQ(std::nullopt, counterOf(*chain.rank, 1))
      << "the rejected batch left no state behind";
  EXPECT_TRUE(chain.collector->collected().empty());

  feedFirstN(
      *chain.rank,
      nullableKeyBatch({{std::nullopt, 30}, {2, 40}, {std::nullopt, 20}}));
  EXPECT_EQ(
      (std::vector<std::string>{
          "[0] {null, 30, 1}", "[0] {2, 40, 1}", "[0] {null, 20, 2}"}),
      recordRows(*chain.collector))
      << "the two null-key rows are the first two rows of one group";
  EXPECT_EQ(2, counterOf(*chain.rank, nullableKeyBatch({{std::nullopt, 0}})));
  EXPECT_EQ(1, counterOf(*chain.rank, 2));

  // A third null-key row is past the rank window: ignored, no emission.
  feedFirstN(*chain.rank, nullableKeyBatch({{std::nullopt, 10}}));
  EXPECT_EQ(1, chain.collector->collected().size());
  EXPECT_EQ(2, counterOf(*chain.rank, nullableKeyBatch({{std::nullopt, 0}})));

  // An untouched key counts from zero and emits as usual.
  feedFirstN(*chain.rank, batch({{1, 30}, {1, 20}, {1, 10}}));
  OutRows expected{{0, 1, 30, false, 1}, {0, 1, 20, false, 2}};
  expectOutRows(drain(*chain.collector, true, 1), expected, "another group");
  EXPECT_EQ(2, counterOf(*chain.rank, 1));
}

// The FirstN chain walks the checkpoint plane as empty too: snapshotting
// returns zero records (the counter handle is never walked) and the chain
// keeps counting afterwards.
TEST_F(AppendOnlyFirstNRankerTest, firstnEmptySnapshotWalkNoCrash) {
  auto chain = makeChain(firstNSpec(1, 3, true));
  feedFirstN(*chain.rank, batch({{1, 30}, {1, 20}}));
  auto records = chain.rank->snapshotState(1);
  EXPECT_TRUE(records.empty());
  feedFirstN(*chain.rank, batch({{1, 10}, {1, 0}}));
  OutRows expected{{0, 1, 10, false, 3}};
  expectOutRows(drain(*chain.collector, true, 1), expected, "after snapshot");
  EXPECT_EQ(3, counterOf(*chain.rank, 1));
}

// The rank state never enters a checkpoint: the rank backend stays
// outside the slot the checkpoint walk drives, so once the walk's
// restoring phase has passed, the snapshot of a fed rank chain carries
// zero records and does not throw, and the backend is left running.
TEST_F(AppendOnlyFirstNRankerTest, firstnSnapshotWalkCarriesNoRankState) {
  auto chain = makeChain(firstNSpec(1, 3, true));

  // The restoring phase of the walk, as the task drives every operator
  // chain (with a checkpoint or not): the rank backend follows it.
  EXPECT_EQ(BackendPhase::kRegistering, backendPhaseOf(*chain.rank));
  chain.rank->beginRestore();
  EXPECT_EQ(BackendPhase::kRestoring, backendPhaseOf(*chain.rank));
  chain.rank->completeRestore();
  EXPECT_EQ(BackendPhase::kRunning, backendPhaseOf(*chain.rank));

  feedFirstN(*chain.rank, batch({{1, 30}, {1, 20}}));
  EXPECT_TRUE(chain.rank->snapshotState(1).empty());
  EXPECT_EQ(BackendPhase::kRunning, backendPhaseOf(*chain.rank));

  // The two hooks forward the walk to the targets as well: a downstream
  // operator owning a keyed backend in the base class slot runs through
  // the same phases, driven from the rank operator's hooks.
  auto observed = makeChain(firstNSpec(1, 3, true), true);
  ASSERT_NE(nullptr, observed.keyedTarget);
  EXPECT_EQ(BackendPhase::kRegistering, observed.keyedTarget->backendPhase());
  observed.rank->beginRestore();
  EXPECT_EQ(BackendPhase::kRestoring, observed.keyedTarget->backendPhase());
  observed.rank->completeRestore();
  EXPECT_EQ(BackendPhase::kRunning, observed.keyedTarget->backendPhase());
}

// A restore walk carrying another node's framed keyed-state stream and a
// record of another leg passes the rank operator without a throw - both
// are foreign to it (its own backend is not in the walk) - and the rank
// state is empty afterwards: the first row of a key still opens its rank.
// The chain's target owns a keyed backend in the base class slot: the
// rank operator's two hooks take it through the restoring phase into
// running, and the foreign records stay foreign to it too.
TEST_F(AppendOnlyFirstNRankerTest, firstnRestoreWalkSkipsForeignRecords) {
  auto chain = makeChain(firstNSpec(1, 3, true), true);
  ASSERT_NE(nullptr, chain.keyedTarget);

  EXPECT_EQ(BackendPhase::kRegistering, chain.keyedTarget->backendPhase());
  chain.rank->beginRestore();
  EXPECT_EQ(BackendPhase::kRestoring, backendPhaseOf(*chain.rank));
  EXPECT_EQ(BackendPhase::kRestoring, chain.keyedTarget->backendPhase());
  EXPECT_NO_THROW(chain.rank->restoreState(
      {"other-leg-record",
       framedCheckpointRecord("other-node", "other-node-stream")}));
  chain.rank->completeRestore();
  EXPECT_EQ(BackendPhase::kRunning, backendPhaseOf(*chain.rank));
  EXPECT_EQ(BackendPhase::kRunning, chain.keyedTarget->backendPhase());

  feedFirstN(*chain.rank, batch({{1, 30}}));
  OutRows expected{{0, 1, 30, false, 1}};
  expectOutRows(
      drain(*chain.collector, true), expected, "first row after the walk");
  EXPECT_EQ(1, counterOf(*chain.rank, 1));
}

// The operator-level close() is idempotent - the task closes the operator
// chain again when it is destroyed, after finish() closed it once: the
// second call finds every facility already released and neither
// dereferences nor throws.
TEST_F(AppendOnlyFirstNRankerTest, firstnCloseIsIdempotent) {
  auto chain = makeChain(firstNSpec(1, 3, true));
  feedFirstN(*chain.rank, batch({{1, 30}, {1, 20}}));

  chain.rank->close();
  EXPECT_TRUE(facilitiesReleased(*chain.rank));

  EXPECT_NO_THROW(chain.rank->close());
  EXPECT_TRUE(facilitiesReleased(*chain.rank));
}

// close() before initializeStateBackend() built the backend (a failed
// state backend initialization closes the chain) neither dereferences the
// missing backend nor throws. Nothing is left to release beforehand: the
// operator owns no facility until the backend exists (it never owns a row
// storage).
TEST_F(AppendOnlyFirstNRankerTest, firstnCloseBeforeStateBackendIsNoOp) {
  auto chain = makeChainWithoutStateBackend(firstNSpec(1, 3, true));
  EXPECT_FALSE(holdsBackend(*chain.rank));
  EXPECT_TRUE(facilitiesReleased(*chain.rank));

  EXPECT_NO_THROW(chain.rank->close());
  EXPECT_TRUE(facilitiesReleased(*chain.rank));

  // Repeated on the unbuilt backend: still nothing to close.
  EXPECT_NO_THROW(chain.rank->close());
}

// The planner routes a firstN node to AppendOnlyFirstNRanker through the
// one identification AbstractTopNRanker::isFirstN, whatever its rank range
// and child shape: the (1,1) overlap range with and without the row
// number, the (1,2) range and an offset window all build the FirstN class
// and neither sibling - the FirstN identification takes precedence over
// the Top1 identification of the [1,1] range. The controls are the same
// ranges with the flag off: the Top1 and TopN classes as before.
TEST_F(AppendOnlyFirstNRankerTest, plannerRoutesFirstNToFirstNRanker) {
  const auto planRank = [&](const RankTestSpec& spec,
                            const std::string& planNodeId) {
    auto topNNode = makeNode(spec, planNodeId);
    auto rankNode = std::make_shared<StreamRankNode>(
        core::PlanNodeId{planNodeId + "-rank"},
        topNNode,
        topNNode->sortKeySelectorSpec(),
        topNNode->outputType());
    core::PlanFragment planFragment;
    planFragment.planNode = std::make_shared<StatefulPlanNode>(
        rankNode, std::vector<core::PlanNodePtr>{});
    return StatefulPlanner::plan(planFragment, driverCtx_.get(), nullptr);
  };
  const auto expectFirstN = [&](const StatefulOperatorPtr& op) {
    EXPECT_NE(nullptr, dynamic_cast<AppendOnlyFirstNRanker*>(op.get()));
    EXPECT_EQ(nullptr, dynamic_cast<FastTop1Ranker*>(op.get()));
    EXPECT_EQ(nullptr, dynamic_cast<AppendOnlyTopNRanker*>(op.get()));
  };

  expectFirstN(planRank(firstNSpec(1, 1, true), "route-firstn-1-1-with-rn"));
  expectFirstN(
      planRank(firstNSpec(1, 1, false), "route-firstn-1-1-without-rn"));
  expectFirstN(planRank(firstNSpec(1, 2, true), "route-firstn-1-2"));
  expectFirstN(planRank(firstNSpec(2, 3, true), "route-firstn-2-3"));

  // The controls: the flag off keeps the Top1 and TopN routing.
  RankTestSpec top1;
  top1.rankStart = 1;
  top1.rankEnd = 1;
  auto top1Op = planRank(top1, "route-control-top1");
  EXPECT_NE(nullptr, dynamic_cast<FastTop1Ranker*>(top1Op.get()));
  EXPECT_EQ(nullptr, dynamic_cast<AppendOnlyFirstNRanker*>(top1Op.get()));
  RankTestSpec topN;
  topN.rankStart = 1;
  topN.rankEnd = 2;
  auto topNOp = planRank(topN, "route-control-topn");
  EXPECT_NE(nullptr, dynamic_cast<AppendOnlyTopNRanker*>(topNOp.get()));
  EXPECT_EQ(nullptr, dynamic_cast<AppendOnlyFirstNRanker*>(topNOp.get()));
}

// The shape contract of the three classes is pinned at construction,
// symmetric on all sides and read through the same isFirstN / isTop1 the
// planner routes by: the FirstN class fails loud without the flag and
// constructs with it under every range, the Top1 class and the TopN class
// fail loud with the flag set - each with its own CHECK as the reason.
TEST_F(AppendOnlyFirstNRankerTest, firstNClassChecksAtConstruction) {
  // A unique plan node id per operator: the operator constructor names a
  // memory pool after its plan node inside the shared task, and a
  // construction that throws has consumed its id all the same.
  const auto makeFirstN = [&](const RankTestSpec& spec) {
    return std::make_unique<AppendOnlyFirstNRanker>(
        0,
        driverCtx_.get(),
        makeNode(spec, fmt::format("rank-shape-firstn-{}", nextChainId())),
        std::vector<StatefulOperatorPtr>());
  };
  const auto makeFastTop1 = [&](const RankTestSpec& spec) {
    return std::make_unique<FastTop1Ranker>(
        0,
        driverCtx_.get(),
        makeNode(spec, fmt::format("rank-shape-top1-{}", nextChainId())),
        std::vector<StatefulOperatorPtr>());
  };
  const auto makeTopN = [&](const RankTestSpec& spec) {
    return std::make_unique<AppendOnlyTopNRanker>(
        0,
        driverCtx_.get(),
        makeNode(spec, fmt::format("rank-shape-topn-{}", nextChainId())),
        std::vector<StatefulOperatorPtr>());
  };

  // The FirstN class: the flag is required under every range.
  RankTestSpec topN;
  topN.rankStart = 1;
  topN.rankEnd = 2;
  VELOX_ASSERT_RUNTIME_THROW(
      makeFirstN(topN), "AppendOnlyFirstNRanker requires the FirstN shape");
  RankTestSpec top1;
  top1.rankStart = 1;
  top1.rankEnd = 1;
  VELOX_ASSERT_RUNTIME_THROW(
      makeFirstN(top1), "AppendOnlyFirstNRanker requires the FirstN shape");
  RankTestSpec offset;
  offset.rankStart = 2;
  offset.rankEnd = 2;
  VELOX_ASSERT_RUNTIME_THROW(
      makeFirstN(offset), "AppendOnlyFirstNRanker requires the FirstN shape");
  EXPECT_NO_THROW(makeFirstN(firstNSpec(1, 2, true)));
  EXPECT_NO_THROW(makeFirstN(firstNSpec(1, 2, false)));
  EXPECT_NO_THROW(makeFirstN(firstNSpec(2, 2, false)));
  EXPECT_NO_THROW(makeFirstN(firstNSpec(1, 1, true)));

  // The symmetric side: the Top1 class and the TopN class reject the flag.
  RankTestSpec firstNTop1 = top1;
  firstNTop1.firstN = true;
  VELOX_ASSERT_RUNTIME_THROW(
      makeFastTop1(firstNTop1), "FastTop1Ranker requires the [1,1] rank range");
  RankTestSpec firstNTopN = topN;
  firstNTopN.firstN = true;
  VELOX_ASSERT_RUNTIME_THROW(
      makeTopN(firstNTopN),
      "AppendOnlyTopNRanker requires a rank range beyond [1,1]");
  // The flag off keeps the two classes constructing as before.
  EXPECT_NO_THROW(makeFastTop1(top1));
  EXPECT_NO_THROW(makeTopN(topN));
}

// StreamTopNNode serde round trip of the FirstN flag: a firstN node and a
// plain node both restore with their flag, and the serialized plan carries
// the "firstN" key.
TEST_F(AppendOnlyFirstNRankerTest, streamTopNNodeSerdeFirstNRoundTrip) {
  StatefulPlanNode::registerSerDe();
  core::PlanNode::registerSerDe();
  core::ITypedExpr::registerSerDe();
  exec::registerPartitionFunctionSerDe();
  Type::registerSerDe();

  auto firstNNode = makeNode(firstNSpec(2, 3, true), "rank-serde-firstn");
  ASSERT_TRUE(firstNNode->firstN());
  auto restoredFirstN = std::dynamic_pointer_cast<const StreamTopNNode>(
      StreamTopNNode::create(firstNNode->serialize(), nullptr));
  ASSERT_NE(restoredFirstN, nullptr);
  EXPECT_TRUE(restoredFirstN->firstN());
  EXPECT_EQ(2, restoredFirstN->rankStart());
  auto firstNObj = firstNNode->serialize();
  ASSERT_TRUE(firstNObj.count("firstN"));
  EXPECT_TRUE(firstNObj["firstN"].asBool());

  RankTestSpec plain;
  plain.rankStart = 2;
  plain.rankEnd = 3;
  auto plainNode = makeNode(plain, "rank-serde-plain");
  ASSERT_FALSE(plainNode->firstN());
  auto restoredPlain = std::dynamic_pointer_cast<const StreamTopNNode>(
      StreamTopNNode::create(plainNode->serialize(), nullptr));
  ASSERT_NE(restoredPlain, nullptr);
  EXPECT_FALSE(restoredPlain->firstN());
  auto plainObj = plainNode->serialize();
  ASSERT_TRUE(plainObj.count("firstN"));
  EXPECT_FALSE(plainObj["firstN"].asBool());
}

// The firstN plan key is required: the plan JSON is regenerated per task
// over JNI and there is no persisted format, so a plan without the key is
// a real field mismatch between the Java mirror and this serde and fails
// loud instead of deserializing as the constructor default (a silent false
// would route a FirstN plan to the Top1 or TopN class).
TEST_F(AppendOnlyFirstNRankerTest, streamTopNNodeSerdeFirstNRequired) {
  StatefulPlanNode::registerSerDe();
  core::PlanNode::registerSerDe();
  core::ITypedExpr::registerSerDe();
  exec::registerPartitionFunctionSerDe();
  Type::registerSerDe();

  auto node = makeNode(firstNSpec(1, 2, true), "rank-serde-firstn-required");
  ASSERT_TRUE(node->firstN());

  // serialize() always writes the key; the read side is unconditional.
  auto obj = node->serialize();
  ASSERT_TRUE(obj.count("firstN"));
  obj.erase("firstN");
  EXPECT_ANY_THROW(StreamTopNNode::create(obj, nullptr));
}

} // namespace facebook::velox::stateful::test

int main(int argc, char* argv[]) {
  testing::InitGoogleTest(&argc, argv);
  folly::Init init(&argc, &argv, false);
  gflags::ParseCommandLineFlags(&argc, &argv, true);
  return RUN_ALL_TESTS();
}
