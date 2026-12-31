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

#include "velox/experimental/stateful/InternalPriorityQueue.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <vector>

namespace facebook::velox::stateful {
namespace {

using MinHeap = HeapPriorityQueue<int64_t, int64_t (*)(const int64_t&)>;
using MaxHeap =
    HeapPriorityQueue<int64_t, int64_t (*)(const int64_t&), true /*kMaxQueue*/>;

int64_t identity(const int64_t& value) {
  return value;
}

// remove() sinks the evicted entry with INT64_MIN. The real priorities cover
// both ends of the int64 range, so the sink passes entries whose distance
// from the sentinel does not fit in a subtraction.
TEST(InternalPriorityQueueTest, minHeapRemoveWithExtremePriorities) {
  MinHeap queue(identity);
  const int64_t kMax = std::numeric_limits<int64_t>::max();
  const int64_t kMin = std::numeric_limits<int64_t>::min();
  const std::vector<int64_t> priorities = {
      kMax, kMax - 1, 100, 1, 0, kMin + 1, kMin + 2, 42};
  for (auto priority : priorities) {
    ASSERT_TRUE(queue.add(priority));
  }
  ASSERT_EQ(queue.size(), priorities.size());
  EXPECT_EQ(queue.peek(), kMin + 1);

  EXPECT_TRUE(queue.remove(kMax));
  EXPECT_TRUE(queue.remove(100));
  EXPECT_TRUE(queue.remove(0));
  EXPECT_FALSE(queue.remove(7));
  EXPECT_EQ(queue.size(), 5);
  EXPECT_FALSE(queue.contains(kMax));
  EXPECT_FALSE(queue.contains(100));
  EXPECT_FALSE(queue.contains(0));

  std::vector<int64_t> drained;
  while (!queue.empty()) {
    drained.push_back(queue.poll());
  }
  EXPECT_EQ(
      drained, (std::vector<int64_t>{kMin + 1, kMin + 2, 1, 42, kMax - 1}));
}

// The max-heap counterpart: remove() sinks the evicted entry with INT64_MAX,
// which overflows the subtraction against every negative priority.
TEST(InternalPriorityQueueTest, maxHeapRemoveWithExtremePriorities) {
  MaxHeap queue(identity);
  const int64_t kMax = std::numeric_limits<int64_t>::max();
  const int64_t kMin = std::numeric_limits<int64_t>::min();
  const std::vector<int64_t> priorities = {
      kMin, kMin + 1, -100, -1, 0, kMax - 1, kMax - 2, -42};
  for (auto priority : priorities) {
    ASSERT_TRUE(queue.add(priority));
  }
  ASSERT_EQ(queue.size(), priorities.size());
  EXPECT_EQ(queue.peek(), kMax - 1);

  EXPECT_TRUE(queue.remove(kMin));
  EXPECT_TRUE(queue.remove(-100));
  EXPECT_TRUE(queue.remove(0));
  EXPECT_FALSE(queue.remove(7));
  EXPECT_EQ(queue.size(), 5);
  EXPECT_FALSE(queue.contains(kMin));
  EXPECT_FALSE(queue.contains(-100));
  EXPECT_FALSE(queue.contains(0));

  std::vector<int64_t> drained;
  while (!queue.empty()) {
    drained.push_back(queue.poll());
  }
  EXPECT_EQ(
      drained, (std::vector<int64_t>{kMax - 1, kMax - 2, -1, -42, kMin + 1}));
}

constexpr auto constantPriority = [](const int64_t&) { return int64_t(7); };

// Entries of equal priority leave in insertion order, also after a removal.
TEST(InternalPriorityQueueTest, equalPrioritiesKeepInsertionOrder) {
  HeapPriorityQueue<int64_t, decltype(constantPriority)> queue(
      constantPriority);
  for (int64_t value : {4, 2, 9, 1}) {
    ASSERT_TRUE(queue.add(value));
  }
  ASSERT_TRUE(queue.remove(2));

  std::vector<int64_t> drained;
  while (!queue.empty()) {
    drained.push_back(queue.poll());
  }
  EXPECT_EQ(drained, (std::vector<int64_t>{4, 9, 1}));
}

} // namespace
} // namespace facebook::velox::stateful
