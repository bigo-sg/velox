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
#include <iterator>
#include <memory>
#include <set>
#include <utility>
#include <vector>

#include "velox/common/base/CompareFlags.h"
#include "velox/experimental/stateful/rank/CompactRowValue.h"
#include "velox/type/Type.h"

namespace facebook::velox::stateful {

/// Tree buffer of the stored rank rows - the mirror of Flink TopNBuffer
/// (TreeMap: sort key -> row list), flattened to one multiset of entries
/// ordered by a sort-key comparator. Flink keeps one tree entry per
/// distinct sort key with the rows of the key in an arrival-ordered list;
/// the flat multiset with an upper_bound insert hint is the equivalent:
/// every O(log n) insert lands a full sort-key tie after the rows already
/// stored (the list tail-insert of the Flink shape), so the row order
/// inside a tie is the arrival order and the rank walk is row granular on
/// both sides (Flink's rank fold over a group and the flat predecessor
/// count produce the same ranks).
class TopNBuffer {
 public:
  /// One node of the tree: a stored row value and its sort key. The row
  /// value is shared with the state entry (the state is the source of
  /// truth); the sort key is the copy the cache keeps of it, taken from
  /// the row value's own value when the entry was built, so a comparison
  /// never decodes the row.
  struct Entry {
    CompactRowValuePtr row;
    SortKey sortKey;
  };

  /// Sort-key comparator of two entries: compareSortKeys over the entries'
  /// sort keys with the plan's CompareFlags per channel (ascending,
  /// nullsFirst frozen by the node; the null terminal value is not flipped
  /// by descending order - the same null semantics as Flink's generated row
  /// comparator). Entries equal on every sort key are equivalent elements
  /// of the multiset. The comparator is Flink's, NaN semantics included (a
  /// NaN REAL/DOUBLE sort key equals every value), so over NaN keys it is
  /// not a strict weak ordering, exactly as Flink's TreeMap comparator is
  /// not. The buffer shapes still differ: this buffer keeps one element
  /// per row, while Flink's TopNBuffer is keyed by the sort key, appends a
  /// row whose sort key compares equal to an existing key to that key's
  /// row list, and evicts the last row of the worst key's list. So with a
  /// NaN and several ordinary values present the evicted row can differ
  /// from Flink's: for the input 2.0, NaN, 1.0 in that order, rankEnd = 2
  /// and no row number, Flink emits -D NaN and +I 1.0 (the worst key is
  /// still 2.0, 1.0 is admitted and evicts NaN), while here the worst
  /// entry is the NaN, 1.0 ties with it and is rejected by the range
  /// check - only +I 2.0 and +I NaN are emitted.
  class SortKeyLess {
   public:
    SortKeyLess(std::vector<TypePtr> types, std::vector<CompareFlags> flags)
        : types_(std::move(types)), flags_(std::move(flags)) {
      VELOX_CHECK_EQ(
          types_.size(),
          flags_.size(),
          "A sort key needs one flag set per channel");
    }

    bool operator()(
        const std::shared_ptr<const Entry>& lhs,
        const std::shared_ptr<const Entry>& rhs) const {
      return compareSortKeys(lhs->sortKey, rhs->sortKey, types_, flags_) < 0;
    }

   private:
    std::vector<TypePtr> types_;
    std::vector<CompareFlags> flags_;
  };

  /// The tree: one red-black node per stored row.
  using Buffer = std::multiset<std::shared_ptr<const Entry>, SortKeyLess>;

  /// O(log n) insert keeping ties in arrival order: the upper_bound hint
  /// places the new row after every equivalent element already stored
  /// (Flink TopNBuffer.put's list tail-append of the hit key).
  static Buffer::iterator insert(
      Buffer& buffer,
      std::shared_ptr<const Entry> entry) {
    const auto hint = buffer.upper_bound(entry);
    return buffer.insert(hint, std::move(entry));
  }

  TopNBuffer() = delete;
};

} // namespace facebook::velox::stateful
