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

#include "velox/common/base/BitUtil.h"

#include <type_traits>

namespace facebook::velox::stateful {

// This class is relevant to Flink InternalTimerServiceImpl.
template <typename K, typename N>
class TimerHeapInternalTimer {
 public:
  TimerHeapInternalTimer(int64_t timestamp, const K& key, const N& ns)
      : timestamp_(timestamp), key_(key), ns_(ns), keyGroupIndex_(0) {}

  int64_t timestamp() const {
    return timestamp_;
  }

  const K& key() const {
    return key_;
  }

  const N& ns() const {
    return ns_;
  }

  int keyGroupIndex() const {
    return keyGroupIndex_;
  }

  bool operator==(const TimerHeapInternalTimer& other) const {
    return timestamp_ == other.timestamp_ && key_ == other.key_ &&
        ns_ == other.ns_;
  }

 private:
  int64_t timestamp_;
  K key_;
  N ns_;
  int keyGroupIndex_;
};

// Hash/Equal/Comparator/PriorityFn functors operate on TimerHeapInternalTimer
// values directly (no shared_ptr indirection), so they can be used with a
// HeapPriorityQueue whose element type is TimerHeapInternalTimer<K, N>.
/// True when the key type hashes through a hash() member (the backend's
/// LogicalKey); the legacy integer key types fall through to their value.
template <typename K, typename = void>
struct KeyHasHash : std::false_type {};
template <typename K>
struct KeyHasHash<K, std::void_t<decltype(std::declval<const K&>().hash())>>
    : std::true_type {};

template <typename K, typename N>
struct HeapTimerHasher {
  size_t operator()(const TimerHeapInternalTimer<K, N>& a) const {
    // Backend keys (LogicalKey) hash through hash(); the legacy integer
    // keys hash as themselves.
    if constexpr (KeyHasHash<K>::value) {
      return bits::hashMix(a.timestamp(), a.key().hash());
    } else {
      return bits::hashMix(a.timestamp(), a.key());
    }
  }
};

template <typename K, typename N>
struct HeapTimerEquals {
  bool operator()(
      const TimerHeapInternalTimer<K, N>& a,
      const TimerHeapInternalTimer<K, N>& b) const {
    return a == b;
  }
};

template <typename K, typename N>
struct HeapTimerComparator {
  bool operator()(
      const TimerHeapInternalTimer<K, N>& a,
      const TimerHeapInternalTimer<K, N>& b) const {
    return a.timestamp() < b.timestamp();
  }
};

// Priority extractor used with HeapPriorityQueue (which is layered on
// IndexedPriorityQueue). Returning timestamp as the priority yields a
// min-heap whose head is the earliest pending timer.
template <typename K, typename N>
struct HeapTimerPriorityFn {
  int64_t operator()(const TimerHeapInternalTimer<K, N>& timer) const {
    return timer.timestamp();
  }
};

} // namespace facebook::velox::stateful
