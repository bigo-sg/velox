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

#include <climits>
#include <cstdint>
#include <map>
#include <memory>
#include <utility>
#include <vector>

#include <folly/Range.h>

#include "velox/common/memory/MemoryPool.h"
#include "velox/experimental/stateful/StatefulPlanNode.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/StateKeySpace.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/SelectivityVector.h"

namespace facebook::velox::stateful {

/// A client of a backend-owned key space: contributes the key channels of
/// the probe input and its own result object, and nothing else - the key
/// storage, the probe machinery and the per-client scratch live on the
/// index (the scratch in the result), so several selectors can bind to one
/// index without disturbing each other, and restore - which constructs
/// keys through the index's serializer - leaves every selector's cached
/// results alone.
///
/// Distinct keys never merge, not even under hash collisions - the same
/// grouping semantics as batch HashAggregation (the heap index hashes only
/// for bucketing and compares the exact key after a hash hit). The
/// deprecated partition() below used the hash-derived partition id as the
/// key identity and silently merged keys like BIGINT 391 and 32728.
///
/// Keys are StateKeyHandles of the bound index, opaque to the operator: it
/// passes keys to the state's rows() and to extractKeyColumn(), and reads
/// a key's values only through the latter. No template parameter: one
/// selector shape serves every backend's key space.
class KeySelector {
 public:
  /// Binds a selector to a backend-owned key space over the user key
  /// channels of the probe input. Empty 'keyChannels' binds to an index
  /// with an empty key set (global state): every input row maps to the one
  /// global key.
  KeySelector(StateKeySpace& keySpace, std::vector<column_index_t> keyChannels);

  /// Deprecated. Kept only until the stateful operators migrate to probe();
  /// see partition().
  KeySelector(
      std::unique_ptr<core::PartitionFunction> partitionFunction,
      memory::MemoryPool* pool,
      int numPartitions = INT_MAX);

  ~KeySelector();

  /// Probes 'input' through the bound index. Results are cached until the
  /// next probe of this selector. Null keys form their own group (null
  /// equals null).
  void probe(const RowVectorPtr& input);

  /// Usage 1 (per-row, the aggregation accumulate path): one key per input
  /// row of the last probe() input. Rows with equal user keys yield the
  /// same key.
  folly::Range<const StateKeyHandle*> keys() const;

  /// Usage 2 (distinct, e.g. join build / rank): the distinct keys of the
  /// last probe() input, in first-occurrence order. Same index domain as
  /// distinctOf(), repRow() and groupRows().
  folly::Range<const StateKeyHandle*> distinctKeys() const;

  /// For every input row of the last probe(), the index into
  /// distinctKeys() of its key.
  folly::Range<const vector_size_t*> distinctOf() const;

  /// For every distinct key, the input row of the last probe() that first
  /// carried it - the row whose key columns hold the key's values.
  folly::Range<const vector_size_t*> repRow() const;

  /// Input row membership of each distinct key: groupRows()[d] selects
  /// exactly the input rows whose key is distinctKeys()[d]. Derived from
  /// distinctOf() on first access and cached until the next probe.
  const std::vector<SelectivityVector>& groupRows() const;

  /// Copies one key column of 'keys' (keys() or distinctKeys() of the last
  /// probe) into 'result', in the shape of RowContainer::extractColumn: for
  /// every i, result[i + resultOffset] receives key column 'keyColumn' of
  /// keys[rowNumbers[i]]. This is how operators read key values back; the
  /// key storage stays behind the index.
  void extractKeyColumn(
      folly::Range<const StateKeyHandle*> keys,
      folly::Range<const vector_size_t*> rowNumbers,
      column_index_t keyColumn,
      vector_size_t resultOffset,
      const VectorPtr& result) const {
    keySpace_->extractKeyColumn(
        keys, rowNumbers, keyColumn, resultOffset, result);
  }

  /// The key column types of the bound index, available from construction.
  const std::vector<TypePtr> keyTypes() const {
    return keySpace_->keyTypes();
  }

  /// The key serializer over the bound index: serialize(key) encodes a key,
  /// deserialize(bytes) constructs one. Owned by the index (ultimately the
  /// state backend), which it must outlive; two calls return the same
  /// instance.
  std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer() {
    return keySpace_->keySerializer();
  }

  uint32_t maxParallelism() const {
    return keySpace_->maxParallelism();
  }

  /// Deprecated: partitions 'input' by hash-derived partition id. Distinct
  /// keys with colliding hashes are silently merged; kept only until the
  /// operators migrate to probe().
  std::map<int64_t, RowVectorPtr> partition(const RowVectorPtr& input);

 private:
  void ensureGroupRows() const;

  // Deprecated: partition()-only members, default-initialized when the
  // bound constructor is used.
  const std::unique_ptr<core::PartitionFunction> partitionFunction_;
  memory::MemoryPool* pool_;
  const int numPartitions_ = INT_MAX;

  // Fixed at construction: the bound index and this selector's key
  // channels into the probe input. Null in the deprecated partition()
  // form.
  StateKeySpace* const keySpace_ = nullptr;
  const std::vector<column_index_t> keyChannels_ = {};

  // This client's result and per-row keys, valid until this selector's
  // next probe. The result carries the index's scratch for this client.
  ProbeResult result_;
  std::vector<StateKeyHandle> keys_;
  mutable std::vector<SelectivityVector> groupRows_;
  mutable bool groupRowsValid_ = false;
  bool probed_ = false;

  // Deprecated: partition() helpers.
  void prepareForInput(const RowVectorPtr& input);

  void allocateIndexBuffers(
      const std::map<int64_t, vector_size_t>& numOfKeys,
      std::map<int64_t, BufferPtr>& keyToIndexBuffers,
      std::map<int64_t, vector_size_t*>& keyToRawIndices);

  RowVectorPtr wrapChildren(
      const RowVectorPtr& input,
      vector_size_t size,
      const BufferPtr& indices);
};

} // namespace facebook::velox::stateful
