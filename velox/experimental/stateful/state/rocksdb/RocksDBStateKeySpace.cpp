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
#include "velox/experimental/stateful/state/rocksdb/RocksDBStateKeySpace.h"

#include <unordered_map>

#include "velox/exec/VectorHasher.h"
#include "velox/experimental/stateful/state/StateByteStream.h"

namespace facebook::velox::stateful {

struct RocksDBStateKeySpace::Scratch final : ProbeScratch {
  Scratch(const std::vector<TypePtr>& keyTypes, memory::MemoryPool* pool)
      : hashes(pool) {
    hashers.reserve(keyTypes.size());
    for (column_index_t i = 0; i < keyTypes.size(); ++i) {
      hashers.push_back(exec::VectorHasher::create(keyTypes[i], i));
    }
  }

  void decodeAndHash(
      const std::vector<VectorPtr>& columns,
      vector_size_t size) {
    const SelectivityVector rows(size);
    hashes.resize(size);
    // Match the per-column hash chain used by KeyGroupPartitionFunction.
    for (size_t i = 0; i < hashers.size(); ++i) {
      hashers[i]->decode(*columns[i], rows);
      hashers[i]->hash(rows, i > 0, hashes);
    }
  }

  std::string encodeRow(const KeyColumnCodec& codec, vector_size_t row) const {
    std::string bytes;
    StateByteWriter writer(bytes);
    for (size_t i = 0; i < hashers.size(); ++i) {
      writer.writeBytes(
          codec.encodeDecodedColumn(i, hashers[i]->decodedVector(), row));
    }
    return bytes;
  }

  std::vector<std::unique_ptr<exec::VectorHasher>> hashers;
  raw_vector<uint64_t> hashes;
  // The node addresses remain stable during rehash. Handles become invalid
  // when the next probe clears the map.
  std::unordered_map<std::string, vector_size_t> distinct;
};

RocksDBStateKeySpace::RocksDBStateKeySpace(
    const std::vector<TypePtr>& keyTypes,
    uint32_t maxParallelism,
    memory::MemoryPool* pool)
    : pool_(pool),
      maxParallelism_(maxParallelism),
      codec_(keyTypes, pool),
      serializer_(
          std::make_shared<StateKeySerializer>(
              ops(),
              "rocksdb-key" + codec_.logicalSchemaId())) {
  VELOX_CHECK_GT(maxParallelism_, 0, "maxParallelism must be positive");
  for (const auto& type : keyTypes) {
    VELOX_CHECK(
        !type->providesCustomComparison(),
        "RocksDB state key type {} requires a key encoding that preserves its custom equality",
        type->toString());
  }
}

void RocksDBStateKeySpace::probe(
    vector_size_t numInput,
    std::vector<VectorPtr> keyColumns,
    ProbeResult& out) {
  out.clear();
  out.numInput = numInput;
  out.distinctOf.resize(numInput);
  if (codec_.keyTypes().empty()) {
    if (numInput != 0) {
      out.distinctKeys.push_back(makeKey(globalKey_, 0));
      out.repRow.push_back(0);
    }
    return;
  }

  VELOX_CHECK_EQ(keyColumns.size(), codec_.keyTypes().size());
  if (!out.scratch) {
    out.scratch = std::make_shared<Scratch>(codec_.keyTypes(), pool_);
  }
  auto& scratch = static_cast<Scratch&>(*out.scratch);
  scratch.distinct.clear();
  if (numInput == 0) {
    return;
  }
  scratch.decodeAndHash(keyColumns, numInput);
  for (vector_size_t row = 0; row < numInput; ++row) {
    auto [it, inserted] = scratch.distinct.try_emplace(
        scratch.encodeRow(codec_, row), out.distinctKeys.size());
    if (inserted) {
      out.distinctKeys.push_back(makeKey(it->first, scratch.hashes[row]));
      out.repRow.push_back(row);
    }
    out.distinctOf[row] = it->second;
  }
}

void RocksDBStateKeySpace::extractKeyColumn(
    folly::Range<const StateKeyHandle*> keys,
    folly::Range<const vector_size_t*> rowNumbers,
    column_index_t keyColumn,
    vector_size_t resultOffset,
    const VectorPtr& result) {
  ops()->extractKeyColumn(keys, rowNumbers, keyColumn, resultOffset, result);
}

std::vector<TypePtr> RocksDBStateKeySpace::keyTypes() const {
  return codec_.keyTypes();
}

uint32_t RocksDBStateKeySpace::maxParallelism() const {
  return maxParallelism_;
}

const StateKeyOps* RocksDBStateKeySpace::ops() const {
  return this;
}

std::shared_ptr<TypeSerializer<StateKeyHandle>>
RocksDBStateKeySpace::keySerializer() {
  return serializer_;
}

std::string_view RocksDBStateKeySpace::keyBytes(
    const StateKeyHandle& key) const {
  VELOX_CHECK(
      key.ops() == ops() && !key.empty(),
      "Invalid key for this RocksDB key space");
  return *static_cast<const std::string*>(key.handle());
}

void RocksDBStateKeySpace::reclaim() {
  deserializedKeys_.clear();
}

bool RocksDBStateKeySpace::equalHandles(const void* lhs, const void* rhs)
    const {
  return lhs == rhs ||
      (lhs && rhs &&
       *static_cast<const std::string*>(lhs) ==
           *static_cast<const std::string*>(rhs));
}

std::string RocksDBStateKeySpace::serialize(const void* handle) const {
  VELOX_CHECK_NOT_NULL(handle);
  return *static_cast<const std::string*>(handle);
}

StateKeyHandle RocksDBStateKeySpace::deserialize(std::string_view bytes) const {
  const auto columns = codec_.decodeToColumns(bytes);
  if (columns.empty()) {
    return makeKey(globalKey_, 0);
  }
  Scratch scratch(codec_.keyTypes(), pool_);
  scratch.decodeAndHash(columns, 1);
  const auto& key =
      *deserializedKeys_.insert(scratch.encodeRow(codec_, 0)).first;
  return makeKey(key, scratch.hashes[0]);
}

void RocksDBStateKeySpace::extractKeyColumn(
    folly::Range<const StateKeyHandle*> keys,
    folly::Range<const vector_size_t*> rowNumbers,
    column_index_t keyColumn,
    vector_size_t resultOffset,
    const VectorPtr& result) const {
  if (codec_.keyTypes().empty()) {
    return;
  }
  VELOX_CHECK_LT(keyColumn, codec_.keyTypes().size());
  for (const auto row : rowNumbers) {
    VELOX_CHECK_LT(row, static_cast<vector_size_t>(keys.size()));
  }
  for (size_t i = 0; i < rowNumbers.size(); ++i) {
    const auto row = rowNumbers[i];
    if (row < 0) {
      result->setNull(resultOffset + i, true);
    } else {
      codec_.decodeColumnInto(
          keyBytes(keys[row]), keyColumn, resultOffset + i, result);
    }
  }
}

StateKeyHandle RocksDBStateKeySpace::makeKey(
    const std::string& bytes,
    uint64_t hash) const {
  return StateKeyHandle(
      ops(), &bytes, hash, static_cast<uint32_t>(hash % maxParallelism_));
}

} // namespace facebook::velox::stateful
