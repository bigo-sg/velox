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

#include <unordered_set>

#include "velox/experimental/stateful/state/KeyColumnCodec.h"
#include "velox/experimental/stateful/state/StateKeySpace.h"

namespace facebook::velox::stateful {

/// Encodes each batch into the key selector's scratch. State handles refer to
/// the distinct encoded keys of that probe. RocksDB entries own their bytes.
class RocksDBStateKeySpace final : public StateKeySpace, private StateKeyOps {
 public:
  RocksDBStateKeySpace(
      const std::vector<TypePtr>& keyTypes,
      uint32_t maxParallelism,
      memory::MemoryPool* pool);

  void probe(
      vector_size_t numInput,
      std::vector<VectorPtr> keyColumns,
      ProbeResult& out) override;

  void extractKeyColumn(
      folly::Range<const StateKeyHandle*> keys,
      folly::Range<const vector_size_t*> rowNumbers,
      column_index_t keyColumn,
      vector_size_t resultOffset,
      const VectorPtr& result) override;

  std::vector<TypePtr> keyTypes() const override;

  uint32_t maxParallelism() const override;

  const StateKeyOps* ops() const override;

  std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer() override;

  /// Borrows this probe's encoded key for a synchronous RocksDB operation.
  std::string_view keyBytes(const StateKeyHandle& key) const;

  /// Releases keys built by the serializer. Each selector owns its probe
  /// keys and releases them on its next probe or destruction.
  void reclaim();

 private:
  struct Scratch;

  bool equalHandles(const void* lhs, const void* rhs) const override;

  std::string serialize(const void* handle) const override;

  StateKeyHandle deserialize(std::string_view bytes) const override;

  void extractKeyColumn(
      folly::Range<const StateKeyHandle*> keys,
      folly::Range<const vector_size_t*> rowNumbers,
      column_index_t keyColumn,
      vector_size_t resultOffset,
      const VectorPtr& result) const override;

  StateKeyHandle makeKey(const std::string& bytes, uint64_t hash) const;

  memory::MemoryPool* const pool_;
  const uint32_t maxParallelism_;
  const KeyColumnCodec codec_;
  const std::shared_ptr<StateKeySerializer> serializer_;
  const std::string globalKey_;
  mutable std::unordered_set<std::string> deserializedKeys_;
};

} // namespace facebook::velox::stateful
