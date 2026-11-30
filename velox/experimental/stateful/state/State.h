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

#include <folly/Range.h>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include "velox/common/base/Exceptions.h"
#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::exec {
class RowContainer;
} // namespace facebook::velox::exec

namespace facebook::velox::stateful {

// This class is relevant to Flink org.apache.flink.api.common.State.
class State {
 public:
  static const int VOID_NAMESPACE = 0;
  virtual ~State() = default;
  virtual void clear() = 0;

  /// Checkpoint plane of the heap storage: serializes this state's entries
  /// of one key group / deserializes one entry, and reports the schema ids
  /// the backend cross-checks against the checkpoint header. Implemented by
  /// the heap state handles; states that predate the typed API keep the
  /// defaults and never take part in heap checkpoints.
  virtual void snapshotKeyGroup(
      int32_t /* keyGroupId */,
      CheckpointWriter& /* writer */) {
    VELOX_NYI("This state does not support key-group snapshots");
  }

  /// Restores one entry of the key-group block labeled 'keyGroupId'; the
  /// implementation fails loud when the restored key does not belong to
  /// that key group.
  virtual void restoreEntry(
      int32_t /* keyGroupId */,
      CheckpointReader& /* reader */) {
    VELOX_NYI("This state does not support entry restore");
  }

  virtual std::string namespaceSchemaId() const {
    return "";
  }

  virtual std::string valueSchemaId() const {
    return "";
  }
};

using StatePtr = std::shared_ptr<State>;

/// Fails loud when a restored entry's key does not belong to the key-group
/// block it rides in: a mislabeled or reordered stream must not place
/// entries into the wrong key group's StateMap. Every heap state runs this
/// right after deserializing an entry's key.
template <typename K>
void checkEntryKeyGroup(const K& key, int32_t keyGroupId) {
  VELOX_CHECK_EQ(
      key.keyGroup(),
      static_cast<uint32_t>(keyGroupId),
      "Corrupt checkpoint: entry key belongs to key group {} but rides in the block of {}",
      key.keyGroup(),
      keyGroupId);
}

/// Velox-specialized aggregating state: the value is a row of a value
/// RowContainer whose layout the state derives once from the descriptor's
/// acc types. On a miss the state materializes a fresh row and initializes
/// it through the operator-registered callback (the operator wraps
/// Aggregate::initializeNewGroups over its own aggregates; a batch of misses
/// initializes through one callback); the state layer
/// has zero dependency on AggregateInfo. The operator drives addRawInput
/// itself with its own aggregate metadata; the state never orchestrates
/// accumulation. Relevant to Flink AggregatingState.
///
/// The API is batch and explicit: keys may repeat (per-row use, 1:1 with the
/// input rows fed to addRawInput) or be deduplicated (distinct use for join
/// build / rank / sorted aggregation). A single implementation covers both
/// granularities; repeated keys return the same row pointer.
template <typename K, typename N>
class AggregatingState : public State {
 public:
  /// Batch lookup of value row pointers under namespace 'ns'. outRows[i]
  /// receives the value row for keys[i]; a miss creates a new row in the
  /// value RowContainer, inserts it into the state table, and the batch's
  /// new rows are initialized together via one descriptor init callback.
  /// outRows is caller-owned (out
  /// parameter, reused across batches for zero allocation on the hot path).
  virtual void
  rows(folly::Range<const K*> keys, const N& ns, char** outRows) = 0;

  /// Single-key lookup, e.g. for timer callbacks. Same miss semantics as
  /// rows().
  virtual char* row(const K& key, const N& ns) = 0;

  /// [group-window-agg 代码标注] 存在性读取：有则返回值行指针，没有
  /// 则返回 nullptr，什么都不创建。
  ///
  /// 这里改了什么：在 AggregatingState 接口上新增了这个纯虚方法。上游原
  /// 来只有 rows() 和 row() 两种读法，它们在"没有这个 (key, 窗口) 的条目"
  /// 时会直接创建一行新的累加器并跑一遍初始化回调。
  ///
  /// 为什么要改：窗口算子发射窗口结果之前需要先判断"这个窗口到底有没有
  /// 数据"（Flink 的语义是：一个事件都没攒下的空窗口不发射任何行，等价于
  /// Flink 里对 accumulator 做 acc == null 判断的那条路径）。如果用上游
  /// 的 row() 去探测，探测这个动作本身就会创建出一行空的 COUNT=0 累加器
  /// ——空窗口就变成了"发射一行 COUNT=0"而不是"什么都不发射"，语义直接
  /// 错了。Flink 官方算子也是先判空再决定发射的，这是它的核心行为之一。
  ///
  /// 与"框架不改"约束的关系：往框架基类加纯虚方法会要求已有的实现类补
  /// 这个方法。不改的代价：空窗口抑制这个语义做不出来——要么误发射
  /// COUNT=0 的行，要么算子自己另维护一份"哪些窗口是活的"的影子状态
  /// （内存翻倍，而且和真实状态可能不一致）。上游框架没有这个能力是因
  /// 为窗口算子在上游从来就没有被实现过。曾同时新增的
  /// visitKeys/visitEntries（枚举能力）已按边界裁决删除（只服务于快照/
  /// 恢复，待框架演进后再适配）。
  virtual char* get(const K& key, const N& ns) = 0;

  /// Drops the entry of (key, ns) and returns its accumulator row to the
  /// value container; a miss is a no-op.
  virtual void remove(const K& key, const N& ns) = 0;

  /// The value RowContainer holding the accumulator rows. Created by the
  /// state from the descriptor's acc types, not by the operator.
  virtual exec::RowContainer* valueRows() = 0;
};

// This class is relevant to Flink org.apache.flink.api.common.MapState.
// get() returns std::nullopt on a miss: MapState has no per-type default
// value to fabricate (Flink throws on a miss for non-nullable types), and
// a silent UV() would turn misses into wrong data - e.g. a false 0 count.
template <typename K, typename N, typename UK, typename UV>
class MapState : public State {
 public:
  virtual std::optional<UV>
  get(const K& key, const N& ns, const UK& userKey) = 0;

  virtual void
  put(const K& key, const N& ns, const UK& userKey, const UV& value) = 0;

  virtual std::map<UK, UV> entries(const K& key, const N& ns) = 0;

  virtual void remove(const K& key, const N& ns, const UK& userKey) = 0;

  virtual MapVectorPtr vectorGet(const K& key, const N& ns) {
    return nullptr;
  }

  virtual void vectorPut(const K& key, const N& ns, const MapVectorPtr& vec) {}
};

// This class is relevant to Flink org.apache.flink.api.common.ListState.
template <typename K, typename N, typename T>
class ListState : public State {
 public:
  virtual std::vector<T> get(const K& key, const N& ns) = 0;

  virtual void add(const K& key, const N& ns, const T& value) = 0;

  virtual void remove(const K& key, const N& ns) = 0;

  virtual ArrayVectorPtr vectorGet(const K& key, const N& ns) {
    return nullptr;
  }

  virtual void
  vectorUpdate(const K& key, const N& ns, const ArrayVectorPtr& vec) {}

  virtual void vectorAdd(const K& key, const N& ns, const ArrayVectorPtr& vec) {
  }
};

// This class is relevant to Flink org.apache.flink.api.common.ValueState.
template <typename K, typename N, typename V>
class ValueState : public State {
 public:
  virtual V value(const K& key, const N& ns) = 0;

  virtual void update(const K& key, const N& ns, const V& value) = 0;

  virtual void remove(const K& key, const N& ns) = 0;
};

} // namespace facebook::velox::stateful
