/*
 *  Copyright (c) Facebook, Inc. and its affiliates.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */
#pragma once

#include <cstdint>
#include <iterator>
#include <set>
#include <utility>
#include <vector>

#include "velox/common/base/CompareFlags.h"
#include "velox/exec/RowContainer.h"
#include "velox/type/Type.h"

namespace facebook::velox::stateful {

/// Tree buffer of the stored rank rows - the mirror of Flink TopNBuffer
/// (TreeMap: sort key -> row list), flattened to one multiset of row
/// pointers ordered by a sort-key comparator. Flink keeps one tree entry
/// per distinct sort key with the rows of the key in an arrival-ordered
/// list; the flat multiset with an upper_bound insert hint is the
/// equivalent: every O(log n) insert lands a full sort-key tie after the
/// rows already stored (the list tail-insert of the Flink shape), so the
/// row order inside a tie is the arrival order and the rank walk is row
/// granular on both sides (Flink's rank fold over a group and the flat
/// predecessor count produce the same ranks).
class TopNBuffer {
 public:
  /// Sort-key comparator of two stored rows: per sort key channel one
  /// RowContainer::compare(left, right, channel, flags) with the plan's
  /// CompareFlags (ascending, nullsFirst frozen by the node; the null
  /// terminal value is not flipped by descending order - the same null
  /// semantics as Flink's generated row comparator). Rows equal on every
  /// sort key are equivalent elements of the multiset.
  class SortKeyLess {
   public:
    SortKeyLess(
        const exec::RowContainer* container,
        std::vector<column_index_t> channels,
        std::vector<CompareFlags> flags)
        : container_(container),
          channels_(std::move(channels)),
          flags_(std::move(flags)) {}

    bool operator()(const char* lhs, const char* rhs) const {
      for (size_t i = 0; i < channels_.size(); ++i) {
        const int32_t result =
            container_->compare(lhs, rhs, channels_[i], flags_[i]);
        if (result != 0) {
          return result < 0;
        }
      }
      return false;
    }

   private:
    const exec::RowContainer* container_;
    std::vector<column_index_t> channels_;
    std::vector<CompareFlags> flags_;
  };

  /// The tree: one red-black node per stored row.
  using Buffer = std::multiset<const char*, SortKeyLess>;

  /// O(log n) insert keeping ties in arrival order: the upper_bound hint
  /// places the new row after every equivalent element already stored
  /// (Flink TopNBuffer.put's list tail-append of the hit key).
  static Buffer::iterator insert(Buffer& buffer, const char* row) {
    return buffer.insert(buffer.upper_bound(row), row);
  }

  TopNBuffer() = delete;
};

} // namespace facebook::velox::stateful
