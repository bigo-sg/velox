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
#include <string>
#include <string_view>
#include <utility>

#include <folly/Range.h>

#include "velox/common/base/Exceptions.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/vector/BaseVector.h"

namespace facebook::velox::stateful {

class StateKeyOps;

/// The one key handle every operator, backend, key space and state works
/// with. It carries no heap allocation and promises no physical layout:
/// the backend's physical key - a heap key space row, a run of encoded bytes -
/// stays behind 'handle', and the 'ops' object owned by the backend's key
/// space knows how to compare, serialize and read columns of that
/// representation. 'hash' and 'keyGroup' are computed once, by the key
/// space that produced the key, and cached here.
///
/// Lifetime: 'ops' lives as long as the key space / backend. A handle is
/// valid only inside the scope its producing key space promised it - the
/// heap's key space pins its rows by entry reference count, a byte-keyed
/// key space guarantees its encoded buffer for the current probe only - and
/// that scope never reaches past the current batch: an operator must not
/// keep a probed handle into the next batch, nor use it across the
/// backend's reclaim(), snapshot, restore or close. A snapshot is a
/// boundary too: it commits and reclaims before it writes anything.
///
/// A handle owns nothing. Data that has to leave the batch is saved
/// through StateKeyOps::serialize or read back as columns with
/// extractKeyColumn - never as a handle. The one exception lives inside the
/// framework: a heap StateMap entry pins its key row through the entry
/// reference count, and that exception is not open to operator code. The
/// scratch and views a byte-keyed space hands out may be reused by the
/// client's next probe. A key never outlives its backend.
///
/// Equality is only defined between keys of the same ops: two backends
/// have two physical key spaces, and comparing across them is a bug. The
/// check costs one pointer comparison on the hot path and fails loud
/// instead of comparing unrelated memory. Two empty keys carry no ops to
/// compare through, so they are equal to each other; an empty key against
/// a real one fails the check.
class StateKeyHandle {
 public:
  /// An empty key (no ops, no handle): a placeholder for container
  /// resizing. An empty key must never enter a state; StateMap refuses it.
  StateKeyHandle() = default;

  StateKeyHandle(
      const StateKeyOps* ops,
      const void* handle,
      uint64_t hash,
      uint32_t keyGroup)
      : ops_(ops), handle_(handle), hash_(hash), keyGroup_(keyGroup) {}

  uint64_t hash() const {
    return hash_;
  }

  /// hash() % maxParallelism, fixed by the producing key space.
  uint32_t keyGroup() const {
    return keyGroup_;
  }

  bool empty() const {
    return handle_ == nullptr;
  }

  /// Exact equality of the physical keys, through the producing ops
  /// (defined below StateKeyOps).
  bool equals(const StateKeyHandle& other) const;

  // Framework-only access: operators pass keys on and read key values
  // through StateKeySpace::extractKeyColumn; they never dereference a handle.
  const StateKeyOps* ops() const {
    return ops_;
  }

  const void* handle() const {
    return handle_;
  }

  friend bool operator==(const StateKeyHandle& a, const StateKeyHandle& b) {
    return a.equals(b);
  }

  friend bool operator!=(const StateKeyHandle& a, const StateKeyHandle& b) {
    return !a.equals(b);
  }

 private:
  const StateKeyOps* ops_{nullptr};
  const void* handle_{nullptr};
  uint64_t hash_{0};
  uint32_t keyGroup_{0};
};

/// What a backend's key space knows about its physical key: how to compare
/// two handles, encode one into this backend's checkpoint bytes, decode
/// such bytes back into a key of this key space, read a key column of a
/// batch of keys. One implementation per key space - the heap's over heap
/// key space rows, a byte-keyed backend's over encoded bytes - owned by the
/// key space and living as long as it.
class StateKeyOps {
 public:
  virtual ~StateKeyOps() = default;

  /// Exact equality of two handles of this ops (null equals null).
  virtual bool equalHandles(const void* lhs, const void* rhs) const = 0;

  /// Encodes one handle into this backend's key bytes. Only the
  /// snapshot / restore path serializes; the hot path compares handles.
  virtual std::string serialize(const void* handle) const = 0;

  /// Decodes this backend's key bytes into a key of this ops: the heap
  /// interns the decoded columns as a key space row, a byte-keyed key
  /// space keeps the bytes in storage it owns. Not a cross-backend
  /// reader: bytes of another ops are not defined here.
  virtual StateKeyHandle deserialize(std::string_view bytes) const = 0;

  /// Copies key column 'keyColumn' of keys[rowNumbers[i]] into
  /// 'result[i + resultOffset]', in the shape of
  /// RowContainer::extractColumn: one call per batch, not one virtual
  /// call per key.
  virtual void extractKeyColumn(
      folly::Range<const StateKeyHandle*> keys,
      folly::Range<const vector_size_t*> rowNumbers,
      column_index_t keyColumn,
      vector_size_t resultOffset,
      const VectorPtr& result) const = 0;
};

inline bool StateKeyHandle::equals(const StateKeyHandle& other) const {
  VELOX_CHECK(
      ops_ == other.ops_,
      "StateKeyHandle equality across different backend ops is not supported");
  // Both keys are empty here (the check above saw the same ops on both
  // sides): neither has an ops to compare through, so they are equal.
  if (ops_ == nullptr) {
    return true;
  }
  return ops_->equalHandles(handle_, other.handle_);
}

/// The key serializer of one backend's key space: encode through the
/// key's own ops, decode through the target key space's ops. Both are
/// the same ops within one backend; this is not a cross-backend reader,
/// and the schema id names this backend's key format so a stream of
/// another format is rejected at restore.
class StateKeySerializer : public TypeSerializer<StateKeyHandle> {
 public:
  StateKeySerializer(const StateKeyOps* targetOps, std::string schemaId)
      : targetOps_(targetOps), schemaId_(std::move(schemaId)) {
    VELOX_CHECK_NOT_NULL(targetOps_, "A key serializer needs its key ops");
  }

  std::string schemaId() const override {
    return schemaId_;
  }

  std::string serialize(const StateKeyHandle& key) override {
    VELOX_CHECK(
        key.ops() == targetOps_,
        "StateKeySerializer cannot serialize a key of another ops");
    return targetOps_->serialize(key.handle());
  }

  StateKeyHandle deserialize(std::string_view bytes) override {
    return targetOps_->deserialize(bytes);
  }

 private:
  const StateKeyOps* targetOps_;
  const std::string schemaId_;
};

} // namespace facebook::velox::stateful
