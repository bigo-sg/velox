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
#include <vector>

#include "velox/common/base/Exceptions.h"
#include "velox/experimental/stateful/state/heap/StateMap.h"

namespace facebook::velox::stateful {

/// Two-layer (key, namespace) -> state storage for one state name. Layer 1
/// buckets by key group: bucket count is the backend's key-group sub-range
/// and the bucket index is key.keyGroup() - startKeyGroup, so the bucket
/// index is the key group and snapshotting can stream bucket by bucket
/// without recomputing hashes. Layer 2 is a StateMap keyed by the composite
/// (key, namespace), with the namespace erased to the Namespace contract. All
/// StateMaps are created eagerly at construction, as in Flink
/// org.apache.flink.runtime.state.heap.StateTable. Keys are StateKeyHandles of
/// the backend's key space; the bucket index comes from the key's cached
/// key group.
/// @param <S> type of state, a nullable pointer type (miss is nullptr)
template <typename S>
class StateTable {
 public:
  /// 'observer', when set, is notified of every entry existence change in
  /// every key group (see KeyRowLifecycleObserver); it must outlive this
  /// table. Null means no bookkeeping.
  StateTable(
      uint32_t startKeyGroup,
      uint32_t numKeyGroups,
      KeyRowLifecycleObserver* observer = nullptr)
      : startKeyGroup_(startKeyGroup), buckets_(numKeyGroups) {
    VELOX_CHECK(numKeyGroups > 0, "numKeyGroups must be greater than 0");
    for (auto& bucket : buckets_) {
      bucket.setObserver(observer);
    }
  }

  /// Returns the state for (key, ns) or nullptr on a miss.
  S get(const StateKeyHandle& key, const Namespace& ns) {
    return bucket(key).get(key, ns);
  }

  void put(const StateKeyHandle& key, const Namespace& ns, S state) {
    bucket(key).put(key, ns, state);
  }

  /// Same, with the caller's clone of the namespace: the new entry stores
  /// it instead of cloning (see StateMap::put).
  void put(
      const StateKeyHandle& key,
      std::shared_ptr<const Namespace> nsPtr,
      S state) {
    bucket(key).put(key, std::move(nsPtr), std::move(state));
  }

  void remove(const StateKeyHandle& key, const Namespace& ns) {
    bucket(key).remove(key, ns);
  }

  /// Number of entries across all key groups.
  size_t size() const {
    size_t total = 0;
    for (const auto& bucket : buckets_) {
      total += bucket.size();
    }
    return total;
  }

  /// Drops the entries of all key groups; each dropped entry is reported
  /// to the observer (when one is set), as a per-entry removal would be.
  void clear() {
    for (auto& bucket : buckets_) {
      bucket.clear();
    }
  }

  uint32_t startKeyGroup() const {
    return startKeyGroup_;
  }

  uint32_t numKeyGroups() const {
    return buckets_.size();
  }

  /// Returns the StateMap of one key group; the snapshot path streams
  /// bucket by bucket. 'keyGroup' must be inside the sub-range.
  StateMap<S>& stateMapForKeyGroup(uint32_t keyGroup) {
    VELOX_CHECK(
        keyGroup >= startKeyGroup_ &&
            keyGroup < startKeyGroup_ + buckets_.size(),
        "Key group {} is outside the state table range [{}, {})",
        keyGroup,
        startKeyGroup_,
        startKeyGroup_ + buckets_.size());
    return buckets_[keyGroup - startKeyGroup_];
  }

 private:
  StateMap<S>& bucket(const StateKeyHandle& key) {
    return stateMapForKeyGroup(static_cast<uint32_t>(key.keyGroup()));
  }

  const uint32_t startKeyGroup_;
  std::vector<StateMap<S>> buckets_;
};
} // namespace facebook::velox::stateful
