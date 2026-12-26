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
#include "velox/experimental/stateful/rank/FastTop1Ranker.h"
#include "velox/experimental/stateful/tests/AbstractTopNRankerTestBase.h"

#include <folly/init/Init.h>
#include <gtest/gtest.h>

#include <map>
#include <optional>

#include "velox/common/base/Exceptions.h"
#include "velox/experimental/stateful/RowKind.h"
#include "velox/type/Type.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::stateful::test {

// The Top1 target's fixture: the shared rank fixture plus the Top1-only
// state introspection (the value state and the Top1 cache).
class FastTop1RankerTest : public AbstractTopNRankerTestBase {
 protected:
  RankChain<FastTop1Ranker> makeChain(
      const RankTestSpec& spec,
      uint32_t startKeyGroup = 0,
      uint32_t numKeyGroups = kMaxParallelism,
      bool keyedTarget = false) {
    return makeChainFor<FastTop1Ranker>(
        spec, startKeyGroup, numKeyGroups, keyedTarget);
  }

  RankChain<FastTop1Ranker> makeChainWithoutStateBackend(
      const RankTestSpec& spec) {
    return makeChainForWithoutStateBackend<FastTop1Ranker>(spec);
  }

  // Whether the Top1 operator's facilities are all released (friend
  // access): its cache and state handle on top of the base facilities.
  static bool facilitiesReleased(const FastTop1Ranker& rank) {
    return rank.cache_ == nullptr && rank.valueState_ == nullptr &&
        baseFacilitiesReleased(rank);
  }

  // The rank-state handles a chain registered (friend access): the
  // row-number setting, and that the ValueState handle and the cache exist
  // (the "rank-top-n" list belongs to AppendOnlyTopNRanker, never this
  // class).
  struct HandleSnapshot {
    bool outputRankNumber;
    bool hasValueState;
    bool hasCache;
  };

  HandleSnapshot handlesOf(const FastTop1Ranker& rank) {
    return HandleSnapshot{
        rank.outputRankNumber_,
        rank.valueState_ != nullptr,
        rank.cache_ != nullptr};
  }

  // The Top1 state row of 'key' (one fresh probe) - nullptr when the key
  // has none. The state is the source of truth; the cache entries are
  // mirrors of it.
  const char* storedTop1RowOf(FastTop1Ranker& rank, int64_t key) {
    rank.keySelector_->probe(batch({{key, 0}}));
    // A key without a stored row reads as nullopt: a nullptr row.
    return rank.valueState_->value(rank.keySelector_->keys()[0], rank.ns_)
        .value_or(nullptr);
  }

  // The Top1 cache entry count (friend access): every entry occupies one
  // slot, so the cache's current size is its entry count.
  size_t cacheEntriesOf(FastTop1Ranker& rank) {
    return rank.cache_->stats().curSize;
  }

  // The cache statistics snapshot (friend access): the hit/lookup and
  // pin/release assertions of the cache cases.
  SimpleLRUCacheStats cacheStatsOf(const FastTop1Ranker& rank) {
    return rank.cache_->stats();
  }

  size_t cacheMaxSizeOf(const FastTop1Ranker& rank) {
    return rank.cache_->maxSize();
  }
};

// The Top1 rank range (ConstantRankRange(1,1)) is its own operator class
// (the Flink FastTop1Function semantics): FastTop1Ranker constructs with
// either TopN child shape and registers exactly one state handle - the
// "rank-top-1" ValueState - with the LRU cache above it.
TEST_F(FastTop1RankerTest, top1RankRangeConstructs) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  spec.outputRankNumber = true;
  auto withRowNumber = makeChain(spec);
  auto handles = handlesOf(*withRowNumber.rank);
  EXPECT_TRUE(handles.outputRankNumber);
  EXPECT_TRUE(handles.hasValueState);
  EXPECT_TRUE(handles.hasCache);

  spec.outputRankNumber = false;
  auto withoutRowNumber = makeChain(spec);
  handles = handlesOf(*withoutRowNumber.rank);
  EXPECT_FALSE(handles.outputRankNumber);
  EXPECT_TRUE(handles.hasValueState);
  EXPECT_TRUE(handles.hasCache);
}

// The first row of a key stores and emits +I - with the rank column
// carrying 1, or without any rank column.
TEST_F(FastTop1RankerTest, top1FirstRowInserts) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  spec.outputRankNumber = true;
  auto chain = makeChain(spec);
  // An empty batch produces nothing.
  feed(*chain.rank, batch({}));
  EXPECT_TRUE(chain.collector->collected().empty());

  feed(*chain.rank, batch({{1, 30}, {2, 50}}));
  OutRows expected{{0, 1, 30, false, 1}, {0, 2, 50, false, 1}};
  expectOutRows(drain(*chain.collector, true), expected, "with row number");
  EXPECT_EQ(30, storedRowValueOf(*chain.rank, storedTop1RowOf(*chain.rank, 1)));
  EXPECT_EQ(50, storedRowValueOf(*chain.rank, storedTop1RowOf(*chain.rank, 2)));

  spec.outputRankNumber = false;
  auto noRank = makeChain(spec);
  feed(*noRank.rank, batch({{1, 30}}));
  OutRows expectedNoRank{{0, 1, 30, false, std::nullopt}};
  expectOutRows(
      drain(*noRank.collector, false), expectedNoRank, "without row number");
}

// A strictly better row replaces the stored one: -U of the stored row and
// +U of the newcomer, both rank 1 (or without the rank column). A
// descending sort order flips which row is better the same way.
TEST_F(FastTop1RankerTest, top1BetterRowUpdates) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  spec.outputRankNumber = true;
  auto chain = makeChain(spec);
  feed(*chain.rank, batch({{1, 30}}));
  feed(*chain.rank, batch({{1, 20}}));
  OutRows expected{
      {0, 1, 30, false, 1}, {1, 1, 30, false, 1}, {2, 1, 20, false, 1}};
  expectOutRows(drain(*chain.collector, true), expected, "ascending");
  EXPECT_EQ(20, storedRowValueOf(*chain.rank, storedTop1RowOf(*chain.rank, 1)));

  spec.outputRankNumber = false;
  auto noRank = makeChain(spec);
  feed(*noRank.rank, batch({{1, 30}}));
  feed(*noRank.rank, batch({{1, 20}}));
  OutRows expectedNoRank{
      {0, 1, 30, false, std::nullopt},
      {1, 1, 30, false, std::nullopt},
      {2, 1, 20, false, std::nullopt}};
  expectOutRows(
      drain(*noRank.collector, false), expectedNoRank, "without row number");

  spec.outputRankNumber = true;
  spec.ascending = {false};
  auto descending = makeChain(spec);
  feed(*descending.rank, batch({{1, 30}}));
  feed(*descending.rank, batch({{1, 40}}));
  OutRows expectedDescending{
      {0, 1, 30, false, 1}, {1, 1, 30, false, 1}, {2, 1, 40, false, 1}};
  expectOutRows(
      drain(*descending.collector, true), expectedDescending, "descending");
}

// A worse row changes nothing: no emission and the stored row pointer is
// untouched (no state write).
TEST_F(FastTop1RankerTest, top1WorseRowDropped) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  auto chain = makeChain(spec);
  feed(*chain.rank, batch({{1, 20}}));
  const auto* stored = storedTop1RowOf(*chain.rank, 1);
  const auto recordsAfterFirst = chain.collector->collected().size();

  feed(*chain.rank, batch({{1, 30}}));
  feed(*chain.rank, batch({{1, 25}, {1, 100}}));
  EXPECT_EQ(recordsAfterFirst, chain.collector->collected().size())
      << "the worse rows emitted nothing";
  EXPECT_EQ(stored, storedTop1RowOf(*chain.rank, 1));
}

// Rows tying the stored row on every sort key keep the first arrival: the
// tie emits nothing and the stored row stays the first one, which the -U
// of a later better row makes visible. A single-column and a two-column
// sort key, with trailing payload columns telling the rows apart. The
// decoded rows are [kind, k, a, b, t, rn].
TEST_F(FastTop1RankerTest, top1TieKeepsFirstArrival) {
  const auto rowsOf = [&](const std::vector<std::vector<int64_t>>& rows) {
    std::vector<int64_t> k, a, b, t;
    for (const auto& row : rows) {
      k.push_back(row[0]);
      a.push_back(row[1]);
      b.push_back(row[2]);
      t.push_back(row[3]);
    }
    return makeRowVector(
        {makeFlatVector<int64_t>(k),
         makeFlatVector<int64_t>(a),
         makeFlatVector<int64_t>(b),
         makeFlatVector<int64_t>(t)});
  };
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  spec.outputRankNumber = true;
  spec.inputTypeOverride =
      ROW({"k", "a", "b", "t"}, {BIGINT(), BIGINT(), BIGINT(), BIGINT()});

  // (a) is the only sort key: the ties on a drop even when b differs.
  spec.sortChannels = {1};
  auto single = makeChain(spec);
  feed(*single.rank, rowsOf({{1, 30, 0, 1}}));
  feed(*single.rank, rowsOf({{1, 30, 0, 2}}));
  feed(*single.rank, rowsOf({{1, 30, 99, 3}}));
  feed(*single.rank, rowsOf({{1, 20, 0, 4}}));
  expectBigIntRows(
      drainBigIntRows(*single.collector, {0, 1, 2, 3, 4}),
      {{0, 1, 30, 0, 1, 1}, {1, 1, 30, 0, 1, 1}, {2, 1, 20, 0, 4, 1}},
      "single sort key");

  // (a, b) are the sort keys: a tie needs both equal; a row better on
  // either column replaces, a row worse on the leading column drops even
  // when better on the second.
  spec.sortChannels = {1, 2};
  spec.ascending = {true, true};
  spec.nullsFirst = {true, true};
  auto two = makeChain(spec);
  feed(*two.rank, rowsOf({{1, 5, 7, 100}}));
  feed(*two.rank, rowsOf({{1, 5, 7, 200}}));
  feed(*two.rank, rowsOf({{1, 5, 6, 300}}));
  feed(*two.rank, rowsOf({{1, 5, 8, 400}}));
  feed(*two.rank, rowsOf({{1, 4, 9, 500}}));
  feed(*two.rank, rowsOf({{1, 6, 1, 600}}));
  expectBigIntRows(
      drainBigIntRows(*two.collector, {0, 1, 2, 3, 4}),
      {{0, 1, 5, 7, 100, 1},
       {1, 1, 5, 7, 100, 1},
       {2, 1, 5, 6, 300, 1},
       {1, 1, 5, 6, 300, 1},
       {2, 1, 4, 9, 500, 1}},
      "two sort keys");
}

// -U is gated by generateUpdateBefore on the Top1 path too: false keeps
// the +I and the +U of every replacement and drops the -U, while the state
// still tracks the best row.
TEST_F(FastTop1RankerTest, top1UpdateBeforeGated) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  spec.outputRankNumber = true;
  spec.generateUpdateBefore = true;
  auto gated = makeChain(spec);
  feed(*gated.rank, batch({{1, 30}}));
  feed(*gated.rank, batch({{1, 20}}));
  OutRows expectedGated{
      {0, 1, 30, false, 1}, {1, 1, 30, false, 1}, {2, 1, 20, false, 1}};
  expectOutRows(drain(*gated.collector, true), expectedGated, "gated");

  spec.generateUpdateBefore = false;
  auto ungated = makeChain(spec);
  feed(*ungated.rank, batch({{1, 30}}));
  feed(*ungated.rank, batch({{1, 20}, {1, 10}}));
  OutRows expectedUngated{
      {0, 1, 30, false, 1}, {2, 1, 20, false, 1}, {2, 1, 10, false, 1}};
  expectOutRows(drain(*ungated.collector, true), expectedUngated, "ungated");
  EXPECT_EQ(
      10, storedRowValueOf(*ungated.rank, storedTop1RowOf(*ungated.rank, 1)));
}

// State bound: whatever the mix of better, worse and tying rows fed per
// key, every key holds exactly its best row - one state row per key - and
// the changelog carries +I per key and (-U, +U) per replacement, never a
// -D.
TEST_F(FastTop1RankerTest, top1StateUpperBoundOneRowPerKey) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  auto chain = makeChain(spec);
  feed(*chain.rank, batch({{1, 40}, {2, 5}, {3, 7}, {4, 9}}));
  feed(
      *chain.rank,
      batch(
          {{1, 30}, {1, 50}, {1, 30}, {2, 6}, {3, 8}, {4, 3}, {4, 3}, {5, 1}}));
  feed(*chain.rank, batch({{1, 20}, {1, 10}, {1, 11}, {2, 4}, {3, 2}, {5, 0}}));

  const std::map<int64_t, int64_t> best{
      {1, 10}, {2, 4}, {3, 2}, {4, 3}, {5, 0}};
  for (const auto& [key, value] : best) {
    const auto* stored = storedTop1RowOf(*chain.rank, key);
    ASSERT_NE(nullptr, stored) << "key " << key;
    EXPECT_EQ(value, storedRowValueOf(*chain.rank, stored)) << "key " << key;
  }

  // Key 1 replaces three times (40 -> 30 -> 20 -> 10), keys 2 to 5 once
  // each; the worse and tying rows emit nothing.
  size_t inserts = 0, updateBefores = 0, updateAfters = 0;
  for (const auto& row : drain(*chain.collector, true)) {
    EXPECT_NE(3, row.kind) << "the Top1 path never emits -D";
    if (row.kind == 0) {
      ++inserts;
    } else if (row.kind == 1) {
      ++updateBefores;
    } else if (row.kind == 2) {
      ++updateAfters;
    }
    ASSERT_TRUE(row.rank.has_value()) << "the fixture outputs the rank column";
    EXPECT_EQ(1, *row.rank) << "every Top1 emission carries rank 1";
  }
  EXPECT_EQ(5, inserts);
  EXPECT_EQ(7, updateBefores);
  EXPECT_EQ(7, updateAfters);
}

// The retired row of a replacement is reclaimed at the batch boundary and
// feeds the container's free list: the store of the next batch reuses that
// row pointer, while the -U emission of the same row was materialized
// before the erase.
TEST_F(FastTop1RankerTest, top1ReplacedRowReclaimedThroughFreeList) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  auto chain = makeChain(spec);

  feed(*chain.rank, batch({{1, 30}}));
  const auto* row30 = storedTop1RowOf(*chain.rank, 1);
  feed(*chain.rank, batch({{1, 20}}));
  const auto* row20 = storedTop1RowOf(*chain.rank, 1);
  ASSERT_NE(row30, row20);

  // (1,20) retired (1,30): the next store must reuse the (1,30) row.
  feed(*chain.rank, batch({{1, 10}}));
  const auto* row10 = storedTop1RowOf(*chain.rank, 1);
  EXPECT_EQ(row30, row10)
      << "the store of the third batch did not reuse the retired row";
  // (1,10) retired (1,20): the next store reuses the (1,20) row.
  feed(*chain.rank, batch({{1, 5}}));
  EXPECT_EQ(row20, storedTop1RowOf(*chain.rank, 1));

  OutRows expected{
      {0, 1, 30, false, 1},
      {1, 1, 30, false, 1},
      {2, 1, 20, false, 1},
      {1, 1, 20, false, 1},
      {2, 1, 10, false, 1},
      {1, 1, 10, false, 1},
      {2, 1, 5, false, 1}};
  expectOutRows(drain(*chain.collector, true), expected, "replace then reuse");
}

// Two replacements of one key inside a single batch: both retired rows are
// queued for the one batch-boundary erase, and both -U emissions read them
// before that erase - two (-U, +U) pairs, each rank 1, in one record.
TEST_F(FastTop1RankerTest, top1WithinBatchDoubleReplacement) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  auto chain = makeChain(spec);
  feed(*chain.rank, batch({{1, 30}, {1, 20}, {1, 10}}));
  OutRows expected{
      {0, 1, 30, false, 1},
      {1, 1, 30, false, 1},
      {2, 1, 20, false, 1},
      {1, 1, 20, false, 1},
      {2, 1, 10, false, 1}};
  expectOutRows(drain(*chain.collector, true, 0), expected, "one batch");
  ASSERT_EQ(1, chain.collector->collected().size());
  EXPECT_EQ(5, chain.collector->collected()[0]->record()->size());
  EXPECT_EQ(10, storedRowValueOf(*chain.rank, storedTop1RowOf(*chain.rank, 1)));

  // The chain keeps running after the two erases.
  feed(*chain.rank, batch({{1, 5}}));
  OutRows expectedNext{{1, 1, 10, false, 1}, {2, 1, 5, false, 1}};
  expectOutRows(drain(*chain.collector, true, 1), expectedNext, "next batch");
}

// Null sort keys follow the nullsFirst flag on the Top1 path: under
// nulls-first the null row is the best one and no later value replaces it;
// under nulls-last a null row never replaces a value.
TEST_F(FastTop1RankerTest, top1NullSortKey) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  spec.outputRankNumber = true;
  spec.nullsFirst = {true};
  auto nullsFirst = makeChain(spec);
  feed(*nullsFirst.rank, batchWithNullV({std::nullopt, 5, std::nullopt}));
  feed(*nullsFirst.rank, batchWithNullV({3}));
  OutRows expectedFirst{{0, 1, 0, true, 1}};
  expectOutRows(
      drain(*nullsFirst.collector, true), expectedFirst, "nulls first");

  spec.nullsFirst = {false};
  auto nullsLast = makeChain(spec);
  feed(*nullsLast.rank, batchWithNullV({5, std::nullopt, 3}));
  feed(*nullsLast.rank, batchWithNullV({std::nullopt}));
  OutRows expectedLast{
      {0, 1, 5, false, 1}, {1, 1, 5, false, 1}, {2, 1, 3, false, 1}};
  expectOutRows(drain(*nullsLast.collector, true), expectedLast, "nulls last");
}

// DECIMAL, DATE, TIMESTAMP and VARCHAR sort keys through the same
// comparator: the better row of each type replaces the stored one, a worse
// one drops.
TEST_F(FastTop1RankerTest, top1TypedSortKeys) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  spec.outputRankNumber = true;

  // DECIMAL(10,2): unscaled int64 values 10.50 -> 1050, 20.25 -> 2025,
  // 5.75 -> 575.
  {
    auto decimalSpec = spec;
    decimalSpec.inputTypeOverride = ROW({"k", "d"}, {BIGINT(), DECIMAL(10, 2)});
    auto chain = makeChain(decimalSpec);
    feed(*chain.rank, batch({{1, 1050}, {1, 2025}}));
    feed(*chain.rank, batch({{1, 575}}));
    OutRows expected{
        {0, 1, 1050, false, 1}, {1, 1, 1050, false, 1}, {2, 1, 575, false, 1}};
    expectOutRows(drain(*chain.collector, true), expected, "decimal");
  }

  // DATE: epoch days.
  {
    auto dateSpec = spec;
    dateSpec.inputTypeOverride = ROW({"k", "dt"}, {BIGINT(), DATE()});
    auto chain = makeChain(dateSpec);
    const auto row = [&](int32_t days) {
      return makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeNullableFlatVector<int32_t>(
               std::vector<std::optional<int32_t>>{days}, DATE())});
    };
    feed(*chain.rank, row(19450));
    feed(*chain.rank, row(20000));
    feed(*chain.rank, row(19000));
    TypedOutRows<int32_t> expected{
        {0, 1, 19450, false, 1},
        {1, 1, 19450, false, 1},
        {2, 1, 19000, false, 1}};
    expectTypedRows<int32_t>(
        drainTyped<int32_t>(*chain.collector, true), expected, "date");
  }

  // TIMESTAMP: the (seconds, nanos) pairs.
  {
    auto tsSpec = spec;
    tsSpec.inputTypeOverride = ROW({"k", "ts"}, {BIGINT(), TIMESTAMP()});
    auto chain = makeChain(tsSpec);
    const auto row = [&](Timestamp ts) {
      return makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<Timestamp>(std::vector<Timestamp>{ts})});
    };
    feed(*chain.rank, row(Timestamp(1765000000, 500)));
    feed(*chain.rank, row(Timestamp(1765000001, 0)));
    feed(*chain.rank, row(Timestamp(1765000000, 250)));
    const auto& collected = chain.collector->collected();
    ASSERT_EQ(2, collected.size());
    const std::vector<int8_t> expectedKinds{0, 1, 2};
    const std::vector<Timestamp> expectedTs{
        Timestamp(1765000000, 500),
        Timestamp(1765000000, 500),
        Timestamp(1765000000, 250)};
    std::vector<int8_t> kinds;
    std::vector<Timestamp> tsValues;
    std::vector<int64_t> ranks;
    for (const auto& record : collected) {
      auto tsVector =
          record->record()->childAt(1)->as<SimpleVector<Timestamp>>();
      auto rankVector =
          record->record()->childAt(2)->as<SimpleVector<int64_t>>();
      for (auto i = 0; i < record->record()->size(); ++i) {
        kinds.push_back(record->rowKind()->valueAt(i));
        tsValues.push_back(tsVector->valueAt(i));
        ranks.push_back(rankVector->valueAt(i));
      }
    }
    EXPECT_EQ(expectedKinds, kinds) << "timestamp";
    EXPECT_EQ(expectedTs, tsValues) << "timestamp";
    EXPECT_EQ((std::vector<int64_t>{1, 1, 1}), ranks) << "timestamp";
  }

  // VARCHAR: inline, empty and heap-allocated strings compare through
  // the same channel.
  {
    auto varcharSpec = spec;
    varcharSpec.inputTypeOverride = ROW({"k", "s"}, {BIGINT(), VARCHAR()});
    auto chain = makeChain(varcharSpec);
    const std::string heapString =
        "a-72-byte-string-that-escapes-the-inline-window-"
        "and-lands-in-the-heap-buffer-of-the-vector";
    const auto row = [&](const std::string& s) {
      return makeRowVector(
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<std::string>(std::vector<std::string>{s})});
    };
    feed(*chain.rank, row("m"));
    feed(*chain.rank, row("z"));
    feed(*chain.rank, row(heapString));
    feed(*chain.rank, row("a"));
    feed(*chain.rank, row(""));
    const std::vector<std::pair<int8_t, std::string>> expected{
        {0, "m"},
        {1, "m"},
        {2, heapString},
        {1, heapString},
        {2, "a"},
        {1, "a"},
        {2, ""}};
    const auto& collected = chain.collector->collected();
    std::vector<std::pair<int8_t, std::string>> emitted;
    for (const auto& record : collected) {
      auto sVector =
          record->record()->childAt(1)->as<SimpleVector<StringView>>();
      for (auto i = 0; i < record->record()->size(); ++i) {
        emitted.emplace_back(
            record->rowKind()->valueAt(i), sVector->valueAt(i).str());
      }
    }
    ASSERT_EQ(expected.size(), emitted.size()) << "varchar";
    for (size_t i = 0; i < expected.size(); ++i) {
      EXPECT_EQ(expected[i].first, emitted[i].first) << "varchar row " << i;
      EXPECT_EQ(expected[i].second, emitted[i].second) << "varchar row " << i;
    }
  }
}

// One batch carrying several keys out of order: every key keeps its own
// Top1 row and its own +I / (-U, +U) sequence - the partition isolates the
// state.
TEST_F(FastTop1RankerTest, top1MultiKeyInterleavedBatch) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  auto chain = makeChain(spec);
  feed(*chain.rank, batch({{1, 30}, {2, 50}, {1, 20}, {2, 40}, {1, 10}}));
  OutRows expected{
      {0, 1, 30, false, 1},
      {0, 2, 50, false, 1},
      {1, 1, 30, false, 1},
      {2, 1, 20, false, 1},
      {1, 2, 50, false, 1},
      {2, 2, 40, false, 1},
      {1, 1, 20, false, 1},
      {2, 1, 10, false, 1}};
  expectOutRows(drain(*chain.collector, true), expected, "interleaved");
  EXPECT_EQ(10, storedRowValueOf(*chain.rank, storedTop1RowOf(*chain.rank, 1)));
  EXPECT_EQ(40, storedRowValueOf(*chain.rank, storedTop1RowOf(*chain.rank, 2)));
}

// The seven rows of the e2e 004 data shape fold back to the best row of
// each key - the same result and the same per-key kind sequences as the
// native Flink Top1 (FastTop1Function) baseline: key 1
// +I -U +U -U +U, key 2 +I -U +U, key 3 +I.
TEST_F(FastTop1RankerTest, top1ChangelogFoldsToBestRowPerKey) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  spec.outputRankNumber = false;
  auto chain = makeChain(spec);
  feed(*chain.rank, batch({{1, 30}, {2, 50}, {1, 20}, {2, 40}, {1, 10}}));
  feed(*chain.rank, batch({{2, 60}, {3, 7}}));
  OutRows expected{
      {0, 1, 30, false, std::nullopt},
      {0, 2, 50, false, std::nullopt},
      {1, 1, 30, false, std::nullopt},
      {2, 1, 20, false, std::nullopt},
      {1, 2, 50, false, std::nullopt},
      {2, 2, 40, false, std::nullopt},
      {1, 1, 20, false, std::nullopt},
      {2, 1, 10, false, std::nullopt},
      {0, 3, 7, false, std::nullopt}};
  const auto rows = drain(*chain.collector, false);
  expectOutRows(rows, expected, "004 shape");

  std::map<int64_t, std::optional<int64_t>> folded;
  std::map<int64_t, std::vector<int8_t>> kindsPerKey;
  for (const auto& row : rows) {
    kindsPerKey[row.k].push_back(row.kind);
    if (row.kind == 0 || row.kind == 2) {
      folded[row.k] = row.v;
    } else {
      EXPECT_NE(folded[row.k], std::nullopt) << "a retract before its insert";
      folded[row.k].reset();
    }
  }
  const std::map<int64_t, std::optional<int64_t>> best{
      {1, 10}, {2, 40}, {3, 7}};
  EXPECT_EQ(best, folded);
  EXPECT_EQ((std::vector<int8_t>{0, 1, 2, 1, 2}), kindsPerKey.at(1));
  EXPECT_EQ((std::vector<int8_t>{0, 1, 2}), kindsPerKey.at(2));
  EXPECT_EQ((std::vector<int8_t>{0}), kindsPerKey.at(3));
}

// The Top1 shape keeps the insert-only and the non-null-key gates: a
// non-INSERT row kind and a null partition key fail loud, explicit INSERT
// kinds run the Top1 path like append-only, and the failed inputs leave
// the chain usable.
TEST_F(FastTop1RankerTest, top1MixedKindsAndNullKeyFailLoud) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  auto chain = makeChain(spec);
  auto mixed = batch({{1, 30}, {1, 20}});
  EXPECT_THROW(feedWithKinds(*chain.rank, mixed, {0, 2}), VeloxUserError);

  auto nullKeyBatch = makeRowVector(
      {makeNullableFlatVector<int64_t>(
           std::vector<std::optional<int64_t>>{std::nullopt}),
       makeFlatVector<int64_t>(std::vector<int64_t>{30})});
  EXPECT_THROW(feed(*chain.rank, nullKeyBatch), VeloxUserError);

  feedWithKinds(*chain.rank, batch({{1, 30}, {1, 20}}), {0, 0});
  OutRows expected{
      {0, 1, 30, false, 1}, {1, 1, 30, false, 1}, {2, 1, 20, false, 1}};
  expectOutRows(drain(*chain.collector, true), expected, "after fail loud");
}

// The Top1 chain walks the checkpoint plane as empty too: snapshotting
// returns zero records (the ValueState handle is never walked) and the
// chain keeps running afterwards.
TEST_F(FastTop1RankerTest, top1EmptySnapshotWalkNoCrash) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  auto chain = makeChain(spec);

  feed(*chain.rank, batch({{1, 30}, {1, 20}}));
  auto records = chain.rank->snapshotState(1);
  EXPECT_TRUE(records.empty());
  // The chain keeps running after the walk.
  feed(*chain.rank, batch({{1, 10}}));
  OutRows expected{{1, 1, 20, false, 1}, {2, 1, 10, false, 1}};
  expectOutRows(drain(*chain.collector, true, 1), expected, "after snapshot");
}

// Cache protocol, hit/miss accounting (FastTop1Function requestCount /
// hitCount): capacity 2, three keys over three batches. Every processed row
// is one lookup; a resident key is a hit; the key the third key evicted
// misses on its next touch and replays the live state row - the -U of that
// batch carries the replayed value.
TEST_F(FastTop1RankerTest, top1CacheHitMissAccounting) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  spec.cacheSize = 2;
  auto chain = makeChain(spec);
  EXPECT_EQ(2, cacheMaxSizeOf(*chain.rank));

  // Batch 1: three misses, the first key evicted by the third.
  feed(*chain.rank, batch({{1, 10}, {2, 20}, {3, 30}}));
  EXPECT_EQ(0, cacheStatsOf(*chain.rank).numHits);
  EXPECT_EQ(3, cacheStatsOf(*chain.rank).numLookups);
  EXPECT_LE(cacheEntriesOf(*chain.rank), 2);

  // Batch 2: the two resident keys hit.
  feed(*chain.rank, batch({{3, 25}, {2, 15}}));
  EXPECT_EQ(2, cacheStatsOf(*chain.rank).numHits);
  EXPECT_EQ(5, cacheStatsOf(*chain.rank).numLookups);

  // Batch 3: the evicted key misses, replays 10 from the value state, and
  // the better row replaces it - the -U payload is the replayed row.
  feed(*chain.rank, batch({{1, 5}}));
  EXPECT_EQ(2, cacheStatsOf(*chain.rank).numHits);
  EXPECT_EQ(6, cacheStatsOf(*chain.rank).numLookups);
  OutRows expected{
      {0, 1, 10, false, 1},
      {0, 2, 20, false, 1},
      {0, 3, 30, false, 1},
      {1, 3, 30, false, 1},
      {2, 3, 25, false, 1},
      {1, 2, 20, false, 1},
      {2, 2, 15, false, 1},
      {1, 1, 10, false, 1},
      {2, 1, 5, false, 1}};
  expectOutRows(drain(*chain.collector, true), expected, "hit/miss accounting");
  EXPECT_EQ(5, storedRowValueOf(*chain.rank, storedTop1RowOf(*chain.rank, 1)));
  EXPECT_EQ(15, storedRowValueOf(*chain.rank, storedTop1RowOf(*chain.rank, 2)));
  EXPECT_EQ(25, storedRowValueOf(*chain.rank, storedTop1RowOf(*chain.rank, 3)));
}

// The eviction replay equivalence of the TopN target
// (lruEvictionReplayEquivalence): a chain whose cache evicts on every batch
// (cacheSize 2, capacity 2, eight keys) and a chain that never evicts emit
// the same changelog for the same input - eviction only drops the entry,
// the replay rebuilds it from the value state. The changelog is pinned
// explicitly as well: +I per key on the first batch, then (-U, +U) for every
// strictly better row and nothing for a worse one (keys 4 and 8 keep their
// first row through all four batches).
TEST_F(FastTop1RankerTest, top1CacheEvictionReplayEquivalence) {
  const std::vector<std::vector<std::pair<int64_t, int64_t>>> batches = {
      {{1, 40}, {2, 31}, {3, 22}, {4, 13}, {5, 44}, {6, 35}, {7, 26}, {8, 17}},
      {{1, 30}, {2, 21}, {3, 12}, {4, 43}, {5, 34}, {6, 25}, {7, 16}, {8, 47}},
      {{1, 20}, {2, 11}, {3, 42}, {4, 33}, {5, 24}, {6, 15}, {7, 46}, {8, 37}},
      {{1, 10}, {2, 51}, {3, 32}, {4, 23}, {5, 14}, {6, 45}, {7, 36}, {8, 27}},
  };
  RankTestSpec evictingSpec;
  evictingSpec.rankStart = 1;
  evictingSpec.rankEnd = 1;
  evictingSpec.cacheSize = 2;
  auto evicting = makeChain(evictingSpec);
  RankTestSpec residentSpec = evictingSpec;
  residentSpec.cacheSize = 100000;
  auto resident = makeChain(residentSpec);
  for (const auto& rows : batches) {
    feed(*evicting.rank, batch(rows));
    feed(*resident.rank, batch(rows));
  }
  const auto evictingOut = drain(*evicting.collector, true);
  const auto residentOut = drain(*resident.collector, true);
  expectOutRows(evictingOut, residentOut, "eviction replay equivalence");
  OutRows expected{
      {0, 1, 40, false, 1}, {0, 2, 31, false, 1}, {0, 3, 22, false, 1},
      {0, 4, 13, false, 1}, {0, 5, 44, false, 1}, {0, 6, 35, false, 1},
      {0, 7, 26, false, 1}, {0, 8, 17, false, 1}, {1, 1, 40, false, 1},
      {2, 1, 30, false, 1}, {1, 2, 31, false, 1}, {2, 2, 21, false, 1},
      {1, 3, 22, false, 1}, {2, 3, 12, false, 1}, {1, 5, 44, false, 1},
      {2, 5, 34, false, 1}, {1, 6, 35, false, 1}, {2, 6, 25, false, 1},
      {1, 7, 26, false, 1}, {2, 7, 16, false, 1}, {1, 1, 30, false, 1},
      {2, 1, 20, false, 1}, {1, 2, 21, false, 1}, {2, 2, 11, false, 1},
      {1, 5, 34, false, 1}, {2, 5, 24, false, 1}, {1, 6, 25, false, 1},
      {2, 6, 15, false, 1}, {1, 1, 20, false, 1}, {2, 1, 10, false, 1},
      {1, 5, 24, false, 1}, {2, 5, 14, false, 1}};
  expectOutRows(evictingOut, expected, "pinned changelog");
  // Every processed row is one lookup on either chain: the evicting chain
  // misses on every row of the eight-key batches (capacity 2), the resident
  // chain misses only on the first batch.
  EXPECT_EQ(32, cacheStatsOf(*evicting.rank).numLookups);
  EXPECT_EQ(0, cacheStatsOf(*evicting.rank).numHits);
  EXPECT_EQ(32, cacheStatsOf(*resident.rank).numLookups);
  EXPECT_EQ(24, cacheStatsOf(*resident.rank).numHits);
  ASSERT_FALSE(evictingOut.empty());
  EXPECT_LE(cacheEntriesOf(*evicting.rank), 2);
}

// After eviction pressure the value state holds exactly the best row of
// every key, the same rows the never-evicting chain holds: eviction drops a
// derived entry only, the state is the source of truth.
TEST_F(FastTop1RankerTest, top1CacheEvictionKeepsStateComplete) {
  RankTestSpec evictingSpec;
  evictingSpec.rankStart = 1;
  evictingSpec.rankEnd = 1;
  evictingSpec.cacheSize = 2; // capacity 2 for 8 keys
  auto evicting = makeChain(evictingSpec);
  RankTestSpec residentSpec = evictingSpec;
  residentSpec.cacheSize = 100000;
  auto resident = makeChain(residentSpec);
  for (int round = 0; round < 3; ++round) {
    std::vector<std::pair<int64_t, int64_t>> rows;
    for (int64_t key = 1; key <= 8; ++key) {
      rows.push_back({key, 100 - 10 * round - key});
    }
    feed(*evicting.rank, batch(rows));
    feed(*resident.rank, batch(rows));
  }
  for (int64_t key = 1; key <= 8; ++key) {
    const auto* evicted = storedTop1RowOf(*evicting.rank, key);
    ASSERT_NE(nullptr, evicted) << "key " << key;
    EXPECT_EQ(100 - 20 - key, storedRowValueOf(*evicting.rank, evicted))
        << "key " << key;
    EXPECT_EQ(
        storedRowValueOf(*resident.rank, storedTop1RowOf(*resident.rank, key)),
        storedRowValueOf(*evicting.rank, evicted))
        << "key " << key;
  }
}

// Cache protocol: hits go through get() and releases, misses through the
// state replay and addPinned - after every batch the cache holds zero pins,
// its residency stays within the key bound, and close() (the cache
// destructor's zero-pin CHECK) runs clean. A batch that fails loud mid-way
// (a valid row followed by a null partition key) leaves no pin behind
// either: the valid row's pin was released by its scope, the null row never
// reaches the cache.
TEST_F(FastTop1RankerTest, top1CachePinReleaseBalanced) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  // capacity 2 for 3 keys: the third key evicts the LRU tail on its miss.
  spec.cacheSize = 2;
  auto chain = makeChain(spec);
  EXPECT_EQ(2, cacheMaxSizeOf(*chain.rank));

  // Batch 1: three misses (one addPinned each), the first key evicted.
  feed(*chain.rank, batch({{1, 10}, {2, 20}, {3, 30}}));
  EXPECT_EQ(0, cacheStatsOf(*chain.rank).numHits);
  EXPECT_EQ(3, cacheStatsOf(*chain.rank).numLookups);
  EXPECT_EQ(0, cacheStatsOf(*chain.rank).pinnedSize);
  EXPECT_LE(cacheEntriesOf(*chain.rank), 2);

  // Batch 2: the two resident keys hit (get + release), nothing evicted.
  feed(*chain.rank, batch({{3, 25}, {2, 15}}));
  EXPECT_EQ(2, cacheStatsOf(*chain.rank).numHits);
  EXPECT_EQ(5, cacheStatsOf(*chain.rank).numLookups);
  EXPECT_EQ(0, cacheStatsOf(*chain.rank).pinnedSize);

  // Batch 3: the evicted key misses again and replays from the value state.
  feed(*chain.rank, batch({{1, 11}}));
  EXPECT_EQ(2, cacheStatsOf(*chain.rank).numHits);
  EXPECT_EQ(6, cacheStatsOf(*chain.rank).numLookups);
  EXPECT_EQ(0, cacheStatsOf(*chain.rank).pinnedSize);
  OutRows expected{
      {0, 1, 10, false, 1},
      {0, 2, 20, false, 1},
      {0, 3, 30, false, 1},
      {1, 3, 30, false, 1},
      {2, 3, 25, false, 1},
      {1, 2, 20, false, 1},
      {2, 2, 15, false, 1}};
  expectOutRows(drain(*chain.collector, true), expected, "balanced");
  // Every batch left zero pins and stayed within the key bound.
  EXPECT_EQ(0, cacheStatsOf(*chain.rank).pinnedSize);
  EXPECT_EQ(2, cacheEntriesOf(*chain.rank));

  // A batch that fails loud mid-way (a valid row then a null partition key)
  // leaves zero pins behind either.
  auto nullKeyBatch = makeRowVector(
      {makeNullableFlatVector<int64_t>(
           std::vector<std::optional<int64_t>>{1, std::nullopt}),
       makeFlatVector<int64_t>(std::vector<int64_t>{11, 30})});
  EXPECT_THROW(
      chain.rank->addInput(
          std::make_shared<StreamRecord>("rank", nullKeyBatch)),
      VeloxUserError);
  EXPECT_EQ(0, cacheStatsOf(*chain.rank).pinnedSize);

  // close() destroys the cache: the zero-pin CHECK of the destructor must
  // not trip.
  chain.rank->close();
}

// The LRU residency is a hard key bound under the [1,1] range: cacheSize 4
// folds to capacity 4 (max(1, cacheSize / rankEnd)), eight keys over three
// rounds keep the cache at or under 4 entries while the state keeps all
// eight keys.
TEST_F(FastTop1RankerTest, top1CacheBoundHoldsUnderKeyPressure) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  spec.cacheSize = 4;
  auto chain = makeChain(spec);
  EXPECT_EQ(4, cacheMaxSizeOf(*chain.rank));
  for (int round = 0; round < 3; ++round) {
    std::vector<std::pair<int64_t, int64_t>> rows;
    for (int64_t key = 1; key <= 8; ++key) {
      rows.push_back({key, 100 - 10 * round - key});
    }
    feed(*chain.rank, batch(rows));
    EXPECT_LE(cacheEntriesOf(*chain.rank), 4) << "round " << round;
  }
  for (int64_t key = 1; key <= 8; ++key) {
    const auto* stored = storedTop1RowOf(*chain.rank, key);
    ASSERT_NE(nullptr, stored) << "key " << key;
    EXPECT_EQ(100 - 20 - key, storedRowValueOf(*chain.rank, stored))
        << "key " << key;
  }
}

// The capacity fold of FastTop1Function#open under the [1,1] range:
// max(1, cacheSize / rankEnd) equals cacheSize, and a cacheSize below one
// key still folds to one slot.
TEST_F(FastTop1RankerTest, top1CacheCapacityEqualsCacheSize) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  spec.cacheSize = 20;
  auto twenty = makeChain(spec);
  EXPECT_EQ(20, cacheMaxSizeOf(*twenty.rank));

  spec.cacheSize = 0;
  auto one = makeChain(spec);
  EXPECT_EQ(1, cacheMaxSizeOf(*one.rank));
  // One slot still runs the protocol: every row of a second key misses,
  // replays and evicts the other key.
  feed(*one.rank, batch({{1, 30}, {2, 40}, {1, 20}}));
  OutRows expected{
      {0, 1, 30, false, 1},
      {0, 2, 40, false, 1},
      {1, 1, 30, false, 1},
      {2, 1, 20, false, 1}};
  expectOutRows(drain(*one.collector, true), expected, "capacity one");
  EXPECT_EQ(0, cacheStatsOf(*one.rank).numHits);
  EXPECT_EQ(1, cacheEntriesOf(*one.rank));
}

// An evicted key replays its live state row, not a stale one: key 1 is
// evicted when key 3 arrives, and the next touch of key 1 reads the row the
// state still holds (30) - the -U of the replacement carries it - while the
// entry only ever held a pointer into the container.
TEST_F(FastTop1RankerTest, top1CacheEvictedKeyReplaysLiveRow) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  spec.cacheSize = 2;
  auto chain = makeChain(spec);
  feed(*chain.rank, batch({{1, 30}}));
  feed(*chain.rank, batch({{2, 1}, {3, 1}}));
  EXPECT_EQ(2, cacheEntriesOf(*chain.rank));
  feed(*chain.rank, batch({{1, 20}}));
  EXPECT_EQ(0, cacheStatsOf(*chain.rank).numHits);
  EXPECT_EQ(4, cacheStatsOf(*chain.rank).numLookups);
  OutRows expected{
      {0, 1, 30, false, 1},
      {0, 2, 1, false, 1},
      {0, 3, 1, false, 1},
      {1, 1, 30, false, 1},
      {2, 1, 20, false, 1}};
  expectOutRows(drain(*chain.collector, true), expected, "replayed live row");
  EXPECT_EQ(20, storedRowValueOf(*chain.rank, storedTop1RowOf(*chain.rank, 1)));
}

// The rank state never enters a checkpoint: the rank backend stays
// outside the slot the checkpoint walk drives, so once the walk's
// restoring phase has passed, the snapshot of a fed rank chain carries
// zero records and does not throw, and the backend is left running.
TEST_F(FastTop1RankerTest, top1SnapshotWalkCarriesNoRankState) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  spec.outputRankNumber = true;
  auto chain = makeChain(spec);

  // The restoring phase of the walk, as the task drives every operator
  // chain (with a checkpoint or not): the rank backend follows it.
  EXPECT_EQ(BackendPhase::kRegistering, backendPhaseOf(*chain.rank));
  chain.rank->beginRestore();
  EXPECT_EQ(BackendPhase::kRestoring, backendPhaseOf(*chain.rank));
  chain.rank->completeRestore();
  EXPECT_EQ(BackendPhase::kRunning, backendPhaseOf(*chain.rank));

  feed(*chain.rank, batch({{1, 30}, {2, 50}}));
  EXPECT_TRUE(chain.rank->snapshotState(1).empty());
  EXPECT_EQ(BackendPhase::kRunning, backendPhaseOf(*chain.rank));

  // The two hooks forward the walk to the targets as well: a downstream
  // operator owning a keyed backend in the base class slot runs through
  // the same phases, driven from the rank operator's hooks.
  auto observed = makeChain(spec, 0, kMaxParallelism, true);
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
TEST_F(FastTop1RankerTest, top1RestoreWalkSkipsForeignRecords) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  spec.outputRankNumber = true;
  auto chain = makeChain(spec, 0, kMaxParallelism, true);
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

  feed(*chain.rank, batch({{1, 30}}));
  OutRows expected{{0, 1, 30, false, 1}};
  expectOutRows(
      drain(*chain.collector, true), expected, "first row after the walk");
}

// The operator-level close() is idempotent - the task closes the operator
// chain again when it is destroyed, after finish() closed it once: the
// second call finds every facility already released and neither
// dereferences nor throws.
TEST_F(FastTop1RankerTest, top1CloseIsIdempotent) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  auto chain = makeChain(spec);
  feed(*chain.rank, batch({{1, 30}, {2, 50}}));

  chain.rank->close();
  EXPECT_TRUE(facilitiesReleased(*chain.rank));

  EXPECT_NO_THROW(chain.rank->close());
  EXPECT_TRUE(facilitiesReleased(*chain.rank));
}

// close() before initializeStateBackend() built the backend (a failed
// state backend initialization closes the chain) releases the facilities
// that do exist and neither dereferences the missing backend nor throws.
TEST_F(FastTop1RankerTest, top1CloseBeforeStateBackendIsNoOp) {
  RankTestSpec spec;
  spec.rankStart = 1;
  spec.rankEnd = 1;
  auto chain = makeChainWithoutStateBackend(spec);
  EXPECT_FALSE(holdsBackend(*chain.rank));
  EXPECT_FALSE(facilitiesReleased(*chain.rank));

  EXPECT_NO_THROW(chain.rank->close());
  EXPECT_TRUE(facilitiesReleased(*chain.rank));

  // Repeated on the unbuilt backend: still nothing to close.
  EXPECT_NO_THROW(chain.rank->close());
}
} // namespace facebook::velox::stateful::test

int main(int argc, char* argv[]) {
  testing::InitGoogleTest(&argc, argv);
  folly::Init init(&argc, &argv, false);
  gflags::ParseCommandLineFlags(&argc, &argv, true);
  return RUN_ALL_TESTS();
}
