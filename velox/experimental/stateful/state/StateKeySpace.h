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
#include "velox/experimental/stateful/state/StateKeyHandle.h"
#include "velox/type/Type.h"
#include "velox/vector/BaseVector.h"

namespace facebook::velox::stateful {

/// The probe scratch a key space parks in a client's ProbeResult: allocated
/// by the key space on the client's first probe and dying with the result,
/// so one client's probes never touch another's scratch and the key space
/// itself holds no per-client state. Opaque to the client.
struct ProbeScratch {
  virtual ~ProbeScratch() = default;
};

/// One batch's key resolution, filled by StateKeySpace::probe for one client.
/// The keys are the key space's StateKeyHandles: the heap's handles are
/// heap key space rows that the state entries pin, a byte-keyed space's
/// handles are views into the encoded buffer this probe filled, which the
/// client's next probe may reuse. A handle is for the batch it was probed
/// in: a client must not cache it into the next batch or use it across the
/// backend's reclaim(), snapshot, restore or close (a snapshot commits and
/// reclaims first). Data that has to outlive the batch leaves through the
/// key's ops - serialize or extractKeyColumn - never as a handle. See
/// StateKeyHandle for the whole contract.
struct ProbeResult {
  /// The distinct keys of the batch, in first-occurrence order.
  std::vector<StateKeyHandle> distinctKeys;
  /// For every input row, the index into distinctKeys of its key.
  std::vector<vector_size_t> distinctOf;
  /// For every distinct key, the input row that first carried it - the row
  /// whose key columns hold the key's values.
  std::vector<vector_size_t> repRow;
  vector_size_t numInput{0};
  /// The key space's scratch for this client; set by it, opaque here.
  std::shared_ptr<ProbeScratch> scratch;

  /// Empties the result, keeping the buffers' capacity for the next probe.
  void clear() {
    distinctKeys.clear();
    distinctOf.clear();
    repRow.clear();
    numInput = 0;
  }
};

/// A key space resolves the keys of a batch: the distinct keys, which input
/// row carries which, and the first row of each. Every key it hands out is
/// a StateKeyHandle whose ops is the key space's own - the heap's wraps heap
/// key space rows, a byte-keyed one's wraps encoded bytes - so nothing in
/// this surface assumes key rows, a hash table or a persistent key space,
/// and nothing above it sees a physical key. A KeySelector binds to a key
/// space and contributes its key channels and its result object only.
///
/// A key space is pure: it reports which keys a batch carries, not whether
/// their state entries are new. Whether an entry was created is the state's
/// answer (AggregatingState::rows), which is what an operator needs to tell
/// a first sight (+I) from a continuation (-U/+U) - restored entries exist,
/// and an entry removed earlier is created again on its next rows().
class StateKeySpace {
 public:
  virtual ~StateKeySpace() = default;

  /// Resolves one batch of key columns (one VectorPtr per key column, all
  /// of size 'numInput') into 'out'. 'numInput' is explicit because an
  /// empty key set (global state) has no key columns to take it from.
  /// Per-client: one result object per client; the key space keeps its
  /// scratch in the result, so several clients can bind to one key space
  /// without disturbing each other. Restore constructs keys through
  /// keySerializer() and never runs through a client's result.
  virtual void probe(
      vector_size_t numInput,
      std::vector<VectorPtr> keyColumns,
      ProbeResult& out) = 0;

  /// Copies one key column of the given keys into 'result', in the shape
  /// of RowContainer::extractColumn: for every i, result[i + resultOffset]
  /// receives key column 'keyColumn' of keys[rowNumbers[i]]. Positions
  /// index into 'keys': they may repeat or arrive out of order, a negative
  /// position writes null, and a position at or past keys.size() fails the
  /// call. Batched: one call through the key space's ops per batch.
  virtual void extractKeyColumn(
      folly::Range<const StateKeyHandle*> keys,
      folly::Range<const vector_size_t*> rowNumbers,
      column_index_t keyColumn,
      vector_size_t resultOffset,
      const VectorPtr& result) = 0;

  /// The key column types, available from construction. Empty for global
  /// state.
  virtual std::vector<TypePtr> keyTypes() const = 0;

  /// Defines the key-group space, hash % maxParallelism, and stays stable
  /// across rescale. The key space is its single source: every place that
  /// derives key groups reads it from here.
  virtual uint32_t maxParallelism() const = 0;

  /// The ops behind this key space's keys: comparison, serde and column
  /// reads over the key space's physical key. Owned by the key space; every
  /// StateKeyHandle this key space produces carries it.
  virtual const StateKeyOps* ops() const = 0;

  /// Serializer over this key space: serialize(key) encodes a key,
  /// deserialize(bytes) constructs one (the heap's interns the restored key
  /// through its table's probe door, so a restored key and a runtime-probed
  /// key of the same value are the same key). Owned by the key space, so
  /// its lifetime is the key space owner's (the state backend).
  virtual std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer() = 0;
};

} // namespace facebook::velox::stateful
