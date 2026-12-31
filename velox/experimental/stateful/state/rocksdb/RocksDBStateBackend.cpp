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
#include "velox/experimental/stateful/state/rocksdb/RocksDBStateBackend.h"

#include <folly/json/dynamic.h>
#include <rocksdb/db.h>
#include <rocksdb/options.h>
#include <cstdint>
#include <limits>
#include <memory>
#include <unordered_map>
#include "velox/common/base/Exceptions.h"
#include "velox/experimental/stateful/state/StateBackend.h"
#include "velox/experimental/stateful/state/rocksdb/RocksDBKeyedStateBackend.h"

namespace facebook::velox::stateful {

std::string RocksDBStateBackend::getName() const {
  return "rocksdb";
}

folly::dynamic RocksDBStateBackend::serialize() const {
  return parameters_->serialize();
}

std::unique_ptr<KeyedStateBackend>
RocksDBStateBackend::doCreateKeyedStateBackend(
    const StateKeySpec& spec,
    memory::MemoryPool* pool,
    std::string_view operatorId) const {
  const auto parameters =
      std::dynamic_pointer_cast<const RocksDBKeyedStateBackendParameters>(
          parameters_);
  VELOX_CHECK_NOT_NULL(
      parameters, "RocksDB backend requires RocksDB parameters");
  VELOX_CHECK_NOT_NULL(pool);
  const std::lock_guard<std::mutex> lock(operatorIds_->mutex);
  VELOX_CHECK(
      operatorIds_->ids.empty() ||
          (!operatorId.empty() && !operatorIds_->ids.count(std::string())),
      "Multiple RocksDB keyed backends in one task require stable operator IDs");
  VELOX_CHECK(
      !operatorIds_->ids.count(std::string(operatorId)),
      "A RocksDB keyed backend already owns operator '{}'",
      operatorId);
  const auto [reserved, inserted] = operatorIds_->ids.emplace(operatorId);
  VELOX_CHECK(inserted, "Failed to reserve operator '{}'", operatorId);
  try {
    return std::make_unique<RocksDBKeyedStateBackend>(
        spec.keyTypes(), *parameters, pool, operatorId, operatorIds_);
  } catch (...) {
    operatorIds_->ids.erase(reserved);
    throw;
  }
}

RocksDBKeyedStateBackendParameters::RocksDBKeyedStateBackendParameters(
    const StateBackendType backendType,
    const std::string jobId,
    const std::string operatorId,
    const int64_t dbHandle,
    const int64_t readOptionHandle,
    const int64_t writeOptionHandle,
    const std::unordered_map<std::string, int64_t>& columnFamilies,
    uint32_t maxParallelism,
    uint32_t startKeyGroup,
    uint32_t numKeyGroups)
    : KeyedStateBackendParameters(
          backendType,
          jobId,
          operatorId,
          maxParallelism,
          startKeyGroup,
          numKeyGroups),
      dbHandle_(dbHandle),
      readOptionHandle_(readOptionHandle),
      writeOptionHandle_(writeOptionHandle),
      columnFamilyHandles_(columnFamilies) {}

rocksdb::DB* RocksDBKeyedStateBackendParameters::getDB() const {
  rocksdb::DB* db = reinterpret_cast<rocksdb::DB*>(dbHandle_);
  VELOX_CHECK(
      db != nullptr, "Failed to convert rocksdb native handle: {}", dbHandle_);
  return db;
}

const rocksdb::ReadOptions* RocksDBKeyedStateBackendParameters::getReadOptions()
    const {
  rocksdb::ReadOptions* readOptions =
      reinterpret_cast<rocksdb::ReadOptions*>(readOptionHandle_);
  VELOX_CHECK(
      readOptions != nullptr,
      "Failed to convert rocksdb read options: {}",
      readOptionHandle_);
  return readOptions;
}

const rocksdb::WriteOptions*
RocksDBKeyedStateBackendParameters::getWriteOptions() const {
  rocksdb::WriteOptions* writeOptions =
      reinterpret_cast<rocksdb::WriteOptions*>(writeOptionHandle_);
  VELOX_CHECK(
      writeOptions != nullptr,
      "Failed to convert rocksdb write options: {}",
      writeOptionHandle_);
  return writeOptions;
}

std::unordered_map<std::string, rocksdb::ColumnFamilyHandle*>
RocksDBKeyedStateBackendParameters::getColumnFamilies() const {
  std::unordered_map<std::string, rocksdb::ColumnFamilyHandle*> cfs;
  for (const auto& [name, cf] : columnFamilyHandles_) {
    rocksdb::ColumnFamilyHandle* columnFamily =
        reinterpret_cast<rocksdb::ColumnFamilyHandle*>(cf);
    cfs[name] = columnFamily;
  }
  return cfs;
}

folly::dynamic RocksDBKeyedStateBackendParameters::serialize() const {
  auto obj = KeyedStateBackendParameters::serialize();
  obj["dbHandle"] = dbHandle_;
  obj["readOptionHandle"] = readOptionHandle_;
  obj["writeOptionHandle"] = writeOptionHandle_;
  folly::dynamic stateColumnFamilies = folly::dynamic::object;
  for (const auto& [state, cf] : columnFamilyHandles_) {
    stateColumnFamilies[state] = cf;
  }
  obj["columnFamilies"] = stateColumnFamilies;
  return obj;
}

std::shared_ptr<const RocksDBKeyedStateBackendParameters>
RocksDBKeyedStateBackendParameters::create(
    const folly::dynamic& obj,
    void* context) {
  const StateBackendType backendType =
      static_cast<StateBackendType>(obj["stateBackendType"].asInt());
  const std::string jobId = obj["jobId"].asString();
  const std::string operatorId = obj["operatorId"].asString();
  const int64_t dbHandle = obj["dbHandle"].asInt();
  const int64_t dbReadOptionHandle = obj["readOptionHandle"].asInt();
  const int64_t dbWriteOptionHandle = obj["writeOptionHandle"].asInt();
  std::unordered_map<std::string, int64_t> columnFamilies;
  for (const auto& stateCF : obj["columnFamilies"].items()) {
    columnFamilies[stateCF.first.asString()] = stateCF.second.asInt();
  }
  const auto readKeyGroupField = [&](const char* field) {
    VELOX_CHECK(
        obj.count(field),
        "Missing Flink RocksDB key-group parameter '{}'",
        field);
    const auto value = obj[field].asInt();
    VELOX_CHECK_GE(value, 0, "Invalid RocksDB parameter '{}'", field);
    VELOX_CHECK_LE(
        value,
        std::numeric_limits<uint32_t>::max(),
        "Invalid RocksDB parameter '{}'",
        field);
    return static_cast<uint32_t>(value);
  };
  return std::make_shared<const RocksDBKeyedStateBackendParameters>(
      backendType,
      jobId,
      operatorId,
      dbHandle,
      dbReadOptionHandle,
      dbWriteOptionHandle,
      columnFamilies,
      readKeyGroupField("maxParallelism"),
      readKeyGroupField("startKeyGroup"),
      readKeyGroupField("numKeyGroups"));
}

void RocksDBKeyedStateBackendParameters::registerSerDe() {
  auto& registry = DeserializationWithContextRegistryForSharedPtr();
  registry.Register("RocksDBKeyedStateBackendParameters", create);
}

} // namespace facebook::velox::stateful
