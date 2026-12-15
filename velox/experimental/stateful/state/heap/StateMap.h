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

#include <utility>
#include "velox/common/base/BitUtil.h"
#include "velox/common/base/Exceptions.h"
#include "velox/experimental/stateful/state/Namespace.h"
#include "velox/experimental/stateful/state/StateKeyHandle.h"
#include "velox/experimental/stateful/state/heap/KeyRowLifecycleObserver.h"

#include <algorithm>
#include <climits>
#include <cstdint>
#include <functional>
#include <memory>
#include <set>
#include <vector>

namespace facebook::velox::stateful {

namespace {
int32_t roundUpToPowerOfTwo(int32_t x) {
  x = x - 1;
  x |= x >> 1;
  x |= x >> 2;
  x |= x >> 4;
  x |= x >> 8;
  x |= x >> 16;
  return x + 1;
}
} // namespace

/// One entry of the (key, namespace) -> state map. The key is a StateKeyHandle
/// held by value (a cheap handle: the backend's physical key behind the key
/// space's ops, pinned by the key space while the entry exists); the
/// namespace is stored as an erased immutable clone, so the entry never
/// depends on a concrete namespace type. Both are compared and hashed
/// through the interface contracts.
template <typename S>
struct StateMapEntry {
  StateKeyHandle key_;
  std::shared_ptr<const Namespace> namespace_;
  S state_;
  uint64_t hash_;
  std::shared_ptr<StateMapEntry<S>> next_;
  int32_t entryVersion_;
  int32_t stateVersion_;

  StateMapEntry(
      const StateKeyHandle& key,
      std::shared_ptr<const Namespace> ns,
      S state,
      uint64_t hash,
      const std::shared_ptr<StateMapEntry<S>>& next,
      int32_t entryVersion,
      int32_t stateVersion)
      : key_(key),
        namespace_(std::move(ns)),
        state_(state),
        hash_(hash),
        next_(next),
        entryVersion_(entryVersion),
        stateVersion_(stateVersion) {}

  /// Copy-on-write copy: a fresh entry with the bumped version, taken when a
  /// snapshot still references the old entry. The namespace clone is shared:
  /// entries treat it as immutable.
  StateMapEntry(const StateMapEntry<S>& other, int entryVersion)
      : StateMapEntry(
            other.key_,
            other.namespace_,
            other.state_,
            other.hash_,
            other.next_,
            entryVersion,
            other.stateVersion_) {}

  bool operator==(const StateMapEntry<S>& entry) const {
    return key_.equals(entry.key_) && namespace_->equals(*entry.namespace_) &&
        state_ == entry.state_;
  }

  uint64_t hashCode() const {
    return bits::hashMix(
        bits::hashMix(key_.hash(), namespace_->hash()),
        static_cast<uint64_t>(std::hash<S>{}(state_)));
  }
};

/**
 * This class is relevant to Flink
 * org.apache.flink.runtime.state.heap.CopyOnWriteStateMap: single-level map
 * keyed by the composite (key, namespace), with entry copy-on-write under
 * snapshot versions, incremental rehash and doubling. Keys go through the
 * StateKeyHandle contract and namespaces through the Namespace contract
 * (equals / hash), so the map never depends on a concrete key or namespace
 * type.
 * @param <S> type of state, a nullable pointer type (miss is nullptr)
 */
template <typename S>
class StateMap {
#define MIN_TRANSFERRED_PER_INCREMENTAL_REHASH 4
#define MINIMUM_CAPACITY 4
#define MAXIMUM_CAPACITY 1 << 30
#define DEFAULT_CAPACITY 128
#define MAX_ARRAY_SIZE std::numeric_limits<int32_t>::max() - 8

 public:
  StateMap() : StateMap(DEFAULT_CAPACITY) {}
  StateMap(int32_t capacity) {
    primaryTable_ = empty_;
    incrementalRehashTable_ = empty_;
    highestRequiredSnapshotVersion_ = 0;
    stateMapVersion_ = 0;
    rehashIndex_ = 0;
    primaryTableSize_ = 0;
    incrementalRehashTableSize_ = 0;
    modCount_ = 0;

    if (capacity < 0) {
      threshold_ = -1;
      return;
    }

    if (capacity < MINIMUM_CAPACITY) {
      capacity = MINIMUM_CAPACITY;
    } else if (capacity > MAXIMUM_CAPACITY) {
      capacity = MAXIMUM_CAPACITY;
    } else {
      capacity = roundUpToPowerOfTwo(capacity);
    }

    primaryTable_ = makeTable(capacity);
  }

  /// Sets the entry-existence observer; null (the default) means no
  /// bookkeeping. The observer must outlive this map.
  void setObserver(KeyRowLifecycleObserver* observer) {
    observer_ = observer;
  }

  /// Returns the state for (key, ns) or nullptr on a miss.
  S get(const StateKeyHandle& key, const Namespace& ns) {
    uint64_t hash = computeHashForOperationAndDoIncrementalRehash(key, ns);
    int32_t requiredVersion = highestRequiredSnapshotVersion_;
    std::vector<std::shared_ptr<StateMapEntry<S>>>& tab =
        selectActiveTable(hash);
    uint64_t index = hash & (tab.size() - 1);
    for (auto e = tab[index]; e != nullptr; e = e->next_) {
      if (e->hash_ == hash && e->key_.equals(key) &&
          e->namespace_->equals(ns)) {
        if (e->stateVersion_ < requiredVersion) {
          if (e->entryVersion_ < requiredVersion) {
            e = handleChainedEntryCopyOnWrite(tab, hash & (tab.size() - 1), e);
          }
          e->stateVersion_ = stateMapVersion_;
          // Values are not copied on write. All snapshots are synchronous:
          // each snapshot is fully serialized before any further mutation,
          // so this copy-on-write branch never observes a live snapshot.
          // Supporting asynchronous snapshots would require copying the
          // value here first.
          /// TODO: use type serializer to copy a state
          // e->state_ =
        }
        return e->state_;
      }
    }
    return nullptr;
  }

  void put(const StateKeyHandle& key, const Namespace& ns, S state) {
    std::shared_ptr<StateMapEntry<S>> e = putEntry(key, ns);
    e->state_ = state;
    e->stateVersion_ = stateMapVersion_;
  }

  /// Same, with the namespace already cloned by the caller: a new entry
  /// stores 'nsPtr' itself instead of cloning, so the entries of one call
  /// - every key of one window - share a single clone. The lookup compares
  /// through *nsPtr like the other overload.
  void put(
      const StateKeyHandle& key,
      std::shared_ptr<const Namespace> nsPtr,
      S state) {
    VELOX_CHECK_NOT_NULL(nsPtr, "The owning put needs a namespace");
    // The arguments of putEntry are evaluated in an unspecified order: the
    // reference is bound to the namespace before the owner is moved into
    // the call, so it can never be read from an already moved-from pointer.
    // The object stays alive through the whole call: 'owned' holds it.
    const Namespace& ns = *nsPtr;
    std::shared_ptr<StateMapEntry<S>> e = putEntry(key, ns, std::move(nsPtr));
    e->state_ = state;
    e->stateVersion_ = stateMapVersion_;
  }

  bool containsKey(const StateKeyHandle& key, const Namespace& ns) {
    uint64_t hash = computeHashForOperationAndDoIncrementalRehash(key, ns);
    std::vector<std::shared_ptr<StateMapEntry<S>>>& tab =
        selectActiveTable(hash);
    uint64_t index = hash & (tab.size() - 1);
    for (auto e = tab[index]; e != nullptr; e = e->next_) {
      if (e->hash_ == hash && e->namespace_->equals(ns) &&
          e->key_.equals(key)) {
        return true;
      }
    }
    return false;
  }

  void remove(const StateKeyHandle& key, const Namespace& ns) {
    if (auto removed = removeEntry(key, ns); removed != nullptr && observer_) {
      observer_->onEntryRemoved(removed->key_);
    }
  }

  size_t size() const {
    return primaryTableSize_ + incrementalRehashTableSize_;
  }

  /// Drops all entries at once. When an observer is set, every entry is
  /// reported removed, so the key-row bookkeeping stays exact through a
  /// table-level clear; open snapshots keep their captured chains, as with
  /// per-entry removals.
  void clear() {
    if (observer_) {
      for (const auto& head : primaryTable_) {
        for (auto entry = head; entry != nullptr; entry = entry->next_) {
          observer_->onEntryRemoved(entry->key_);
        }
      }
      for (const auto& head : incrementalRehashTable_) {
        for (auto entry = head; entry != nullptr; entry = entry->next_) {
          observer_->onEntryRemoved(entry->key_);
        }
      }
    }
    incrementalRehashTable_ = empty_;
    rehashIndex_ = 0;
    incrementalRehashTableSize_ = 0;
    primaryTableSize_ = 0;
    std::fill(primaryTable_.begin(), primaryTable_.end(), nullptr);
    ++modCount_;
  }

  /// Immutable view over the map for the snapshot path: the combined
  /// bucket-head array captured at a version, as in Flink
  /// CopyOnWriteStateMap.snapshotMapArrays(). Entries reachable from the
  /// captured heads are exactly the entries visible at 'version': later
  /// modifications prepend new entries to the live tables or copy-on-write
  /// modified entries, so the captured chains never change.
  struct StateMapSnapshot {
    StateMapSnapshot(
        std::vector<std::shared_ptr<StateMapEntry<S>>> snapshotHeads,
        int32_t snapshotVersion,
        StateMap& owner)
        : heads(std::move(snapshotHeads)),
          version(snapshotVersion),
          owner_(&owner) {}

    // Move-only: two owners would release the same version twice.
    StateMapSnapshot(const StateMapSnapshot&) = delete;
    StateMapSnapshot& operator=(const StateMapSnapshot&) = delete;
    StateMapSnapshot(StateMapSnapshot&& other) noexcept
        : heads(std::move(other.heads)),
          version(other.version),
          owner_(other.owner_) {
      other.owner_ = nullptr;
    }
    StateMapSnapshot& operator=(StateMapSnapshot&& other) noexcept {
      if (this != &other) {
        release();
        heads = std::move(other.heads);
        version = other.version;
        owner_ = other.owner_;
        other.owner_ = nullptr;
      }
      return *this;
    }

    /// Releases the version back to the map, also when the stack unwinds
    /// through a serializer that threw: an open version keeps the map
    /// copying on write until the backend dies.
    ~StateMapSnapshot() {
      release();
    }

    /// Releases the version now; a second release does nothing.
    void release() {
      if (owner_ != nullptr) {
        owner_->releaseSnapshot(version);
        owner_ = nullptr;
      }
    }

    std::vector<std::shared_ptr<StateMapEntry<S>>> heads;
    int32_t version;

   private:
    StateMap* owner_;
  };

  /// Must be called from the thread that modifies the map. Registers a new
  /// snapshot version (modifications copy-on-write the entries it
  /// references until the returned snapshot is released or destroyed) and
  /// captures the combined bucket
  /// head array: the whole primary table, or — while rehashing — the
  /// primary segment [rehashIndex, len), the transferred segment
  /// [0, rehashIndex) and the insertion segment [len, len + rehashIndex)
  /// of the incremental table (whose length is 2 * len).
  StateMapSnapshot createSnapshot() {
    VELOX_CHECK(++stateMapVersion_ > 0, "Version count overflow in StateMap");
    highestRequiredSnapshotVersion_ = stateMapVersion_;
    snapshotVersions_.insert(stateMapVersion_);

    std::vector<std::shared_ptr<StateMapEntry<S>>> heads;
    if (!isRehashing()) {
      heads = primaryTable_;
    } else {
      const int32_t rehashIndex = rehashIndex_;
      const size_t primaryLength = primaryTable_.size();
      const size_t incrementalLength = incrementalRehashTable_.size();
      heads.reserve(primaryLength + rehashIndex);
      heads.insert(
          heads.end(),
          primaryTable_.begin() + rehashIndex,
          primaryTable_.end());
      heads.insert(
          heads.end(),
          incrementalRehashTable_.begin(),
          incrementalRehashTable_.begin() + rehashIndex);
      heads.insert(
          heads.end(),
          incrementalRehashTable_.begin() + primaryLength,
          incrementalRehashTable_.begin() + primaryLength + rehashIndex);
    }
    return StateMapSnapshot(std::move(heads), stateMapVersion_, *this);
  }

  /// Drops the snapshot version; copy-on-write for the entries it
  /// referenced ends when the oldest open snapshot is released. Called by
  /// StateMapSnapshot's release and destructor; direct callers are tests.
  void releaseSnapshot(int32_t snapshotVersion) {
    VELOX_CHECK(
        snapshotVersions_.erase(snapshotVersion) > 0,
        "Attempt to release unknown snapshot version {}",
        snapshotVersion);
    highestRequiredSnapshotVersion_ =
        snapshotVersions_.empty() ? 0 : *snapshotVersions_.rbegin();
  }

 private:
  KeyRowLifecycleObserver* observer_{nullptr};
  std::vector<std::shared_ptr<StateMapEntry<S>>> primaryTable_;
  std::vector<std::shared_ptr<StateMapEntry<S>>> incrementalRehashTable_;
  std::vector<std::shared_ptr<StateMapEntry<S>>> empty_;
  int32_t highestRequiredSnapshotVersion_{0};
  int32_t stateMapVersion_{0};
  // selectActiveTable() routes lookups using rehashIndex_; garbage here sends
  // get()/put() to the empty incremental table and causes tab[index] OOB.
  int32_t rehashIndex_{0};
  uint64_t primaryTableSize_{0};
  uint64_t incrementalRehashTableSize_{0};
  uint64_t modCount_{0};
  uint64_t threshold_{0};
  std::set<int32_t> snapshotVersions_;

  // The entry for (key, ns), created when absent. 'owned' is the caller's
  // clone of 'ns' when it has one (the shared_ptr put above): a new entry
  // stores it instead of cloning; absent, the entry clones as before.
  std::shared_ptr<StateMapEntry<S>> putEntry(
      const StateKeyHandle& key,
      const Namespace& ns,
      std::shared_ptr<const Namespace> owned = nullptr) {
    VELOX_CHECK(
        !key.empty(),
        "An empty StateKeyHandle (no handle) cannot enter a state");
    uint64_t hash = computeHashForOperationAndDoIncrementalRehash(key, ns);
    std::vector<std::shared_ptr<StateMapEntry<S>>>& tab =
        selectActiveTable(hash);
    uint64_t index = hash & (tab.size() - 1);
    for (auto e = tab[index]; e != nullptr; e = e->next_) {
      if (e->hash_ == hash && e->key_.equals(key) &&
          e->namespace_->equals(ns)) {
        if (e->entryVersion_ < highestRequiredSnapshotVersion_) {
          e = handleChainedEntryCopyOnWrite(tab, index, e);
        }
        return e;
      }
    }
    ++modCount_;
    if (size() > threshold_) {
      doubleCapacity();
    }
    auto entry = addNewStateMapEntry(tab, key, ns, hash, std::move(owned));
    if (observer_) {
      observer_->onEntryAdded(key);
    }
    return entry;
  }

  std::shared_ptr<StateMapEntry<S>> removeEntry(
      const StateKeyHandle& key,
      const Namespace& ns) {
    uint64_t hash = computeHashForOperationAndDoIncrementalRehash(key, ns);
    std::vector<std::shared_ptr<StateMapEntry<S>>>& tab =
        selectActiveTable(hash);
    uint64_t index = hash & (tab.size() - 1);
    for (std::shared_ptr<StateMapEntry<S>> e = tab[index], prev = nullptr;
         e != nullptr;
         prev = e, e = e->next_) {
      if (e->hash_ == hash && e->key_.equals(key) &&
          e->namespace_->equals(ns)) {
        if (prev == nullptr) {
          tab[index] = e->next_;
        } else {
          if (prev->entryVersion_ < highestRequiredSnapshotVersion_) {
            prev = handleChainedEntryCopyOnWrite(tab, index, prev);
          }
          prev->next_ = e->next_;
        }
        ++modCount_;
        if (&tab == &primaryTable_) {
          --primaryTableSize_;
        } else {
          --incrementalRehashTableSize_;
        }
        return e;
      }
    }
    return nullptr;
  }

  std::shared_ptr<StateMapEntry<S>> addNewStateMapEntry(
      std::vector<std::shared_ptr<StateMapEntry<S>>>& table,
      const StateKeyHandle& key,
      const Namespace& ns,
      uint64_t hash,
      std::shared_ptr<const Namespace> owned) {
    uint64_t index = hash & (table.size() - 1);
    std::shared_ptr<StateMapEntry<S>> newEntry =
        std::make_shared<StateMapEntry<S>>(
            key,
            owned ? std::move(owned) : ns.clone(),
            nullptr,
            hash,
            table[index],
            stateMapVersion_,
            stateMapVersion_);
    table[index] = newEntry;
    if (&table == &primaryTable_) {
      ++primaryTableSize_;
    } else {
      ++incrementalRehashTableSize_;
    }
    return newEntry;
  }

  std::shared_ptr<StateMapEntry<S>> handleChainedEntryCopyOnWrite(
      std::vector<std::shared_ptr<StateMapEntry<S>>>& tab,
      uint64_t mapIdx,
      std::shared_ptr<StateMapEntry<S>>& untilEntry) {
    int32_t required = highestRequiredSnapshotVersion_;
    std::shared_ptr<StateMapEntry<S>> current = tab[mapIdx];
    std::shared_ptr<StateMapEntry<S>> copy = nullptr;
    if (current->entryVersion_ < required) {
      copy = std::make_shared<StateMapEntry<S>>(*current, stateMapVersion_);
      tab[mapIdx] = copy;
    } else {
      copy = current;
    }

    while (current != untilEntry) {
      current = current->next_;
      if (current->entryVersion_ < required) {
        copy->next_ =
            std::make_shared<StateMapEntry<S>>(*current, stateMapVersion_);
        copy = copy->next_;
      } else {
        copy = current;
      }
    }
    return copy;
  }

  std::vector<std::shared_ptr<StateMapEntry<S>>>& selectActiveTable(
      uint64_t hashCode) {
    return (hashCode & (primaryTable_.size() - 1)) >= rehashIndex_
        ? primaryTable_
        : incrementalRehashTable_;
  }

  uint64_t compositeHash(const StateKeyHandle& key, const Namespace& ns) const {
    return bits::hashMix(key.hash(), ns.hash());
  }

  void incrementalRehash() {
    std::vector<std::shared_ptr<StateMapEntry<S>>>& oldMap = primaryTable_;
    std::vector<std::shared_ptr<StateMapEntry<S>>>& newMap =
        incrementalRehashTable_;

    size_t oldCapacity = oldMap.size();
    size_t newMask = newMap.size() - 1;
    int32_t requiredVersion = highestRequiredSnapshotVersion_;
    int32_t rhIdx = rehashIndex_;
    int32_t transferred = 0;

    while (transferred < MIN_TRANSFERRED_PER_INCREMENTAL_REHASH) {
      std::shared_ptr<StateMapEntry<S>> e = oldMap[rhIdx];
      while (e != nullptr) {
        if (e->entryVersion_ < requiredVersion) {
          e = std::make_shared<StateMapEntry<S>>(*e, stateMapVersion_);
        }
        std::shared_ptr<StateMapEntry<S>> n = e->next_;
        uint64_t pos = e->hash_ & newMask;
        e->next_ = newMap[pos];
        newMap[pos] = e;
        e = n;
        ++transferred;
      }

      oldMap[rhIdx] = nullptr;
      if (++rhIdx == oldCapacity) {
        primaryTable_ = newMap;
        incrementalRehashTable_ = empty_;
        primaryTableSize_ += incrementalRehashTableSize_;
        incrementalRehashTableSize_ = 0;
        rehashIndex_ = 0;
        return;
      }
    }

    primaryTableSize_ -= transferred;
    incrementalRehashTableSize_ += transferred;
    rehashIndex_ = rhIdx;
  }

  bool isRehashing() {
    return empty_ != incrementalRehashTable_;
  }

  uint64_t computeHashForOperationAndDoIncrementalRehash(
      const StateKeyHandle& key,
      const Namespace& ns) {
    if (isRehashing()) {
      incrementalRehash();
    }
    return compositeHash(key, ns);
  }

  void doubleCapacity() {
    VELOX_CHECK(!isRehashing(), "There is already a rehash in progress.");
    std::vector<std::shared_ptr<StateMapEntry<S>>>& oldMap = primaryTable_;
    int oldCapacity = oldMap.size();
    if (oldCapacity == MAXIMUM_CAPACITY) {
      return;
    }
    rehashIndex_ = 0;
    incrementalRehashTable_ = makeTable(oldCapacity * 2);
  }

  std::vector<std::shared_ptr<StateMapEntry<S>>> makeTable(
      uint64_t newCapacity) {
    if (newCapacity < MAXIMUM_CAPACITY) {
      threshold_ = (newCapacity >> 1) + (newCapacity >> 2);
    } else {
      if (size() > MAX_ARRAY_SIZE) {
        VELOX_FAIL(
            "Maximum capacity of CopyOnWriteStateMap is reached and the job cannot continue.");
      } else {
        LOG(WARNING)
            << "Maximum capacity of 2^30 in StateMap reached. Cannot increase hash map size.";
        threshold_ = MAX_ARRAY_SIZE;
      }
    }
    std::vector<std::shared_ptr<StateMapEntry<S>>> newMap;
    newMap.resize(newCapacity);
    return newMap;
  }
};
} // namespace facebook::velox::stateful
