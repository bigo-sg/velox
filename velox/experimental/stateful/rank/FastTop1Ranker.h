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
#include <string>
#include <vector>

#include "velox/common/caching/SimpleLRUCache.h"
#include "velox/experimental/stateful/rank/AbstractTopNRanker.h"
#include "velox/experimental/stateful/rank/CompactRowValue.h"
#include "velox/experimental/stateful/state/TypedState.h"

namespace facebook::velox::stateful {

class FastTop1Ranker;

namespace test {
class AbstractTopNRankerTestBase;
class FastTop1RankerTest;
} // namespace test

/// A more concise implementation for the rank operators when only Top-1 is
/// desired - the mirror of Flink FastTop1Function over an insert-only
/// stream, the sibling of AppendOnlyTopNRanker under AbstractTopNRanker.
/// The rank range is exactly [1,1] (AbstractTopNRanker::isTop1), with or
/// without the row-number column: every emission carries rank 1.
///
/// The state is one stored row per key under "rank-top-1" (the Flink
/// dataState shape): a TypedValueState of row values - every admitted row
/// is encoded once into an immutable CompactRowValue (the upstream
/// CompactRow bytes of the row) and an update over an existing entry
/// replaces the value - the source of truth. Above it sits a bounded
/// SimpleLRUCache (the Flink kvCache): one entry per key, keyed by the
/// serialized key value, holding the state's row value and a copy of its
/// sort key (a comparison never decodes a row). Unlike the Flink
/// write-behind cache this one is write-through - the state write and the
/// entry update run next to each other, so an entry is always a mirror of
/// the state - and eviction only drops the entry: the next touch of the
/// key replays the state into a fresh entry, decoding the row once for its
/// sort key. A row value is shared by the state entry, the cache entry and
/// the emissions, and is released by its last reference (the replaced row
/// with the batch's emissions, once they are materialized).
///
/// A first row of a key stores and emits +I; a strictly better row
/// replaces the stored row and emits (-U, +U) with -U gated by
/// generateUpdateBefore; a worse or tying row emits nothing (only
/// compare < 0 replaces, so the first arrival of a tie keeps the rank).
/// The Top1 semantics never emit -D.
class FastTop1Ranker : public AbstractTopNRanker {
 public:
  /// The same four parameters as the base constructor; 'node' must be a
  /// StreamTopNNode of the [1,1] rank range that is not the FirstN shape
  /// (AbstractTopNRanker::isTop1 and not isFirstN - fail loud otherwise:
  /// the proctime-ordered [1,1] window belongs to AppendOnlyFirstNRanker).
  FastTop1Ranker(
      int32_t operatorId,
      exec::DriverCtx* driverCtx,
      const std::shared_ptr<const core::PlanNode>& node,
      std::vector<StatefulOperatorPtr> targets);

  void close() override;

  /// State introspection for the unit tests (handle, replay, capacity and
  /// pin/release assertions); the shared rank fixture is a friend too.
  friend class test::AbstractTopNRankerTestBase;
  friend class test::FastTop1RankerTest;

 private:
  /// One cache entry (the Flink cached inputRowSer.copy of the key): the
  /// current Top1 row value of the key and its sort key - a null row right
  /// after a replay of a key that has no state row yet. The state is the
  /// source of truth (the entry shares its value), so eviction only
  /// deletes the entry.
  struct Top1Entry {
    CompactRowValuePtr row;
    SortKey sortKey;
  };

  /// The bounded LRU of the per-key entries (FastTop1Function kvCache):
  /// one slot per key, the key is the serialized key value.
  using Cache = SimpleLRUCache<std::string, Top1Entry>;

  /// RAII pin of one cache entry - the only pin/release pairing form of
  /// this operator, the same protocol as AppendOnlyTopNRanker::CachePin:
  /// the constructor takes the pin (a hit through get(), a miss through
  /// the state replay and addPinned()), the destructor releases it with
  /// the very same key. A scope exit, normal or by exception, leaves zero
  /// pins behind, so the cache destructor's zero-pin CHECK never turns a
  /// failed task into a task-manager abort (release() on a key that is
  /// not present would dereference null).
  class CachePin {
   public:
    CachePin(FastTop1Ranker& ranker, const StateKeyHandle& key);

    ~CachePin();

    CachePin(const CachePin&) = delete;
    CachePin& operator=(const CachePin&) = delete;

    Top1Entry& entry() const {
      return *entry_;
    }

   private:
    Cache& cache_;
    std::string keyBytes_;
    Top1Entry* entry_ = nullptr;
  };

  void registerState() override;

  void processRow(const StateKeyHandle& key, vector_size_t inputRow) override;

  bool storesRows() const override {
    return true;
  }

  /// The Top1 state: the single stored row value of each key (no entry
  /// when the key has none) - the source of truth, held by the backend.
  std::shared_ptr<TypedValueState<VoidNamespace, CompactRowValuePtr>>
      valueState_;

  /// Bounded LRU of the per-key entries, write-through over the value
  /// state: an evicted entry is only a derived mirror (the state still
  /// holds the row value), and the next touch of the key replays the
  /// state.
  std::unique_ptr<Cache> cache_;
};

} // namespace facebook::velox::stateful
