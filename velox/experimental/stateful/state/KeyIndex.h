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
#include <vector>

#include <folly/Range.h>

#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/type/Type.h"
#include "velox/vector/BaseVector.h"

namespace facebook::velox::stateful {

/// The probe scratch a key index parks in a client's ProbeResult: allocated
/// by the index on the client's first probe and dying with the result, so
/// one client's probes never touch another's scratch and the index itself
/// holds no per-client state. Opaque to the client.
struct ProbeScratch {
  virtual ~ProbeScratch() = default;
};

/// One batch's key resolution, filled by KeyIndex<K>::probe for one client.
/// The keys are views owned by this object (the heap: the key rows the probe
/// touched; a byte-keyed index: the encoded buffer it fills) and stay valid
/// until the client's next probe.
template <typename K>
struct ProbeResult {
  /// The distinct keys of the batch, in first-occurrence order.
  std::vector<K> distinctKeys;
  /// For every input row, the index into distinctKeys of its key.
  std::vector<vector_size_t> distinctOf;
  /// For every distinct key, the input row that first carried it - the row
  /// whose key columns hold the key's values.
  std::vector<vector_size_t> repRow;
  vector_size_t numInput{0};
  /// The index's scratch for this client; set by the index, opaque here.
  std::shared_ptr<ProbeScratch> scratch;

  /// Empties the result, keeping the buffers' capacity for the next probe.
  void clear() {
    distinctKeys.clear();
    distinctOf.clear();
    repRow.clear();
    numInput = 0;
  }
};

/// A key index resolves the keys of a batch: the distinct keys, which input
/// row carries which, and the first row of each. K is the backend's key
/// representation and only the backend names it - the heap's is a row of
/// its key table (RowContainerStateKey), a byte-keyed backend's a view into
/// the key bytes it encodes per batch - so every parameter and return value
/// that carries a key is K, and nothing in the surface assumes key rows, a
/// hash table or a persistent key space. A KeySelector<K> binds to an index
/// and contributes its key channels and its result object only.
///
/// The index is pure with respect to the key space: it reports which keys a
/// batch carries, not whether their state entries are new. Whether an entry
/// was created is the state's answer (AggregatingState::rows), which is what
/// an operator needs to tell a first sight (+I) from a continuation
/// (-U/+U) - restored entries exist, and an entry removed earlier is created
/// again on its next rows().
template <typename K>
class KeyIndex {
 public:
  virtual ~KeyIndex() = default;

  /// Resolves one batch of key columns (one VectorPtr per key column, all
  /// of size 'numInput') into 'out'. 'numInput' is explicit because an
  /// empty key set (global state) has no key columns to take it from.
  /// Per-client: one result object per client; the index keeps its scratch
  /// in the result, so several clients can bind to one index without
  /// disturbing each other. Restore constructs keys through
  /// keySerializer() and never runs through a client's result.
  virtual void probe(
      vector_size_t numInput,
      std::vector<VectorPtr> keyColumns,
      ProbeResult<K>& out) = 0;

  /// Copies one key column of the given keys into 'result', in the shape
  /// of RowContainer::extractColumn: for every i, result[i + resultOffset]
  /// receives key column 'keyColumn' of keys[rowNumbers[i]]. Positions
  /// index into 'keys': they may repeat or arrive out of order, a negative
  /// position writes null, and a position at or past keys.size() fails the
  /// call. Pure with respect to the key: the heap reads the row a key
  /// points at, a byte-keyed index decodes the column from the key's bytes
  /// or reads it through the batch's input columns. An index with an empty
  /// key set has nothing to read back and leaves 'result' alone.
  virtual void extractKeyColumn(
      folly::Range<const K*> keys,
      folly::Range<const vector_size_t*> rowNumbers,
      column_index_t keyColumn,
      vector_size_t resultOffset,
      const VectorPtr& result) = 0;

  /// The key column types, available from construction. Empty for global
  /// state.
  virtual std::vector<TypePtr> keyTypes() const = 0;

  /// Defines the key-group space, hash % maxParallelism, and stays stable
  /// across rescale. The index is its single source: every place that
  /// derives key groups reads it from here.
  virtual uint32_t maxParallelism() const = 0;

  /// Serializer over this key space: serialize(key) encodes a key,
  /// deserialize(bytes) constructs one (the heap's interns the restored key
  /// through its table's probe door, so a restored key and a runtime-probed
  /// key of the same value are the same key). Owned by the index, so its
  /// lifetime is the index owner's (the state backend).
  virtual std::shared_ptr<TypeSerializer<K>> keySerializer() = 0;
};

} // namespace facebook::velox::stateful
