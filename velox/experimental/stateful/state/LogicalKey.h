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

class LogicalKeyOps;
class OwnedLogicalKey;

/// The one key handle every operator, backend, key index and state works
/// with. It carries no heap allocation and promises no physical layout:
/// the backend's physical key - a key table row, a run of encoded bytes -
/// stays behind 'handle', and the 'ops' object owned by the backend's key
/// index knows how to compare, serialize, read columns of and materialize
/// that representation. 'hash' and 'keyGroup' are computed once, by the
/// index that produced the key, and cached here.
///
/// Lifetime: 'ops' lives as long as the key index / backend. 'handle' is
/// valid as long as whatever the index promised for it - the heap's key
/// table pins its rows by entry reference count, a byte-keyed index
/// guarantees its encoded buffer for the current probe only, and a key
/// that must outlive that has to be materialized into an OwnedLogicalKey.
/// A key never outlives its backend.
///
/// Equality is only defined between keys of the same ops: two backends
/// have two physical key spaces, and comparing across them is a bug. The
/// check costs one pointer comparison on the hot path and fails loud
/// instead of comparing unrelated memory.
class LogicalKey {
 public:
  /// An empty key (no ops, no handle): a placeholder for container
  /// resizing. An empty key must never enter a state; StateMap refuses it.
  LogicalKey() = default;

  LogicalKey(
      const LogicalKeyOps* ops,
      const void* handle,
      uint64_t hash,
      uint32_t keyGroup)
      : ops_(ops), handle_(handle), hash_(hash), keyGroup_(keyGroup) {}

  uint64_t hash() const {
    return hash_;
  }

  /// hash() % maxParallelism, fixed by the producing index.
  uint32_t keyGroup() const {
    return keyGroup_;
  }

  bool empty() const {
    return handle_ == nullptr;
  }

  /// Exact equality of the physical keys, through the producing ops
  /// (defined below LogicalKeyOps).
  bool equals(const LogicalKey& other) const;

  // Framework-only access: operators pass keys on and read key values
  // through KeyIndex::extractKeyColumn; they never dereference a handle.
  const LogicalKeyOps* ops() const {
    return ops_;
  }

  const void* handle() const {
    return handle_;
  }

  friend bool operator==(const LogicalKey& a, const LogicalKey& b) {
    return a.equals(b);
  }

  friend bool operator!=(const LogicalKey& a, const LogicalKey& b) {
    return !a.equals(b);
  }

 private:
  const LogicalKeyOps* ops_{nullptr};
  const void* handle_{nullptr};
  uint64_t hash_{0};
  uint32_t keyGroup_{0};
};

/// What a backend's key index knows about its physical key: how to compare
/// two handles, encode one into this backend's checkpoint bytes, decode
/// such bytes back into a key of this index, read a key column of a batch
/// of keys, and turn a batch-scoped handle into one that outlives the
/// batch. One implementation per key space - the heap's over key table
/// rows, a byte-keyed backend's over encoded bytes - owned by the key
/// index and living as long as it.
class LogicalKeyOps {
 public:
  virtual ~LogicalKeyOps() = default;

  /// Exact equality of two handles of this ops (null equals null).
  virtual bool equalHandles(const void* lhs, const void* rhs) const = 0;

  /// Encodes one handle into this backend's key bytes. Only the
  /// snapshot / restore path serializes; the hot path compares handles.
  virtual std::string serialize(const void* handle) const = 0;

  /// Decodes this backend's key bytes into a key of this ops: the heap
  /// interns the decoded columns as a table row, a byte-keyed index
  /// materializes owned bytes. Not a cross-backend reader: bytes of
  /// another ops are not defined here.
  virtual LogicalKey deserialize(std::string_view bytes) const = 0;

  /// Copies key column 'keyColumn' of keys[rowNumbers[i]] into
  /// 'result[i + resultOffset]', in the shape of
  /// RowContainer::extractColumn: one call per batch, not one virtual
  /// call per key.
  virtual void extractKeyColumn(
      folly::Range<const LogicalKey*> keys,
      folly::Range<const vector_size_t*> rowNumbers,
      column_index_t keyColumn,
      vector_size_t resultOffset,
      const VectorPtr& result) const = 0;

  /// A copy of 'key' whose handle stays valid after the batch that
  /// produced it: no-op ownership-wise where the index already pins the
  /// handle (the heap), an owning buffer where it does not (bytes).
  virtual OwnedLogicalKey materialize(const LogicalKey& key) const = 0;
};

inline bool LogicalKey::equals(const LogicalKey& other) const {
  VELOX_CHECK(
      ops_ == other.ops_,
      "LogicalKey equality across different backend ops is not supported");
  return ops_->equalHandles(handle_, other.handle_);
}

/// A LogicalKey together with whatever keeps its handle valid across
/// batches. Move-only: a copy would leave the copy's handle pointing into
/// the original's owner.
class OwnedLogicalKey {
 public:
  OwnedLogicalKey() = default;

  OwnedLogicalKey(const OwnedLogicalKey&) = delete;
  OwnedLogicalKey& operator=(const OwnedLogicalKey&) = delete;
  OwnedLogicalKey(OwnedLogicalKey&& other) noexcept = default;
  OwnedLogicalKey& operator=(OwnedLogicalKey&& other) noexcept = default;

  /// 'owner' is empty where the handle is already stable (the heap's key
  /// table rows); otherwise it holds the storage the handle points into.
  OwnedLogicalKey(LogicalKey key, std::shared_ptr<const void> owner)
      : key_(key), owner_(std::move(owner)) {}

  const LogicalKey& key() const {
    return key_;
  }

  bool empty() const {
    return key_.empty();
  }

 private:
  LogicalKey key_;
  std::shared_ptr<const void> owner_;
};

/// The key serializer of one backend's key space: encode through the
/// key's own ops, decode through the target index's ops. Both are the
/// same ops within one backend; this is not a cross-backend reader, and
/// the schema id names this backend's key format so a stream of another
/// format is rejected at restore.
class LogicalKeySerializer : public TypeSerializer<LogicalKey> {
 public:
  LogicalKeySerializer(const LogicalKeyOps* targetOps, std::string schemaId)
      : targetOps_(targetOps), schemaId_(std::move(schemaId)) {
    VELOX_CHECK_NOT_NULL(targetOps_, "A key serializer needs its key ops");
  }

  std::string schemaId() const override {
    return schemaId_;
  }

  std::string serialize(const LogicalKey& key) override {
    VELOX_CHECK(
        key.ops() == targetOps_,
        "LogicalKeySerializer cannot serialize a key of another ops");
    return targetOps_->serialize(key.handle());
  }

  LogicalKey deserialize(std::string_view bytes) override {
    return targetOps_->deserialize(bytes);
  }

 private:
  const LogicalKeyOps* targetOps_;
  const std::string schemaId_;
};

} // namespace facebook::velox::stateful
