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

#include <rocksdb/db.h>
#include <rocksdb/options.h>
#include <memory>
#include <mutex>
#include <set>
#include <unordered_map>
#include "velox/experimental/stateful/state/StateBackend.h"

namespace facebook::velox::stateful {

class RocksDBKeyedStateBackendParameters;

struct RocksDBOperatorIdRegistry {
  std::mutex mutex;
  std::set<std::string> ids;
};

class RocksDBStateBackend : public StateBackend {
 public:
  RocksDBStateBackend(
      const std::shared_ptr<const RocksDBKeyedStateBackendParameters> params)
      : StateBackend(
            std::dynamic_pointer_cast<const KeyedStateBackendParameters>(
                params)) {}

  std::string getName() const override;

  folly::dynamic serialize() const override;

 protected:
  std::unique_ptr<KeyedStateBackend> doCreateKeyedStateBackend(
      const StateKeySpec& spec,
      memory::MemoryPool* pool,
      std::string_view operatorId) const override;

 private:
  std::shared_ptr<RocksDBOperatorIdRegistry> operatorIds_ =
      std::make_shared<RocksDBOperatorIdRegistry>();
};

class RocksDBKeyedStateBackendParameters : public KeyedStateBackendParameters {
 public:
  RocksDBKeyedStateBackendParameters(
      const StateBackendType backendType,
      const std::string jobId,
      const std::string operatorId,
      const int64_t dbHandle,
      const int64_t readOptionHandle,
      const int64_t writeOptionHandle,
      const std::unordered_map<std::string, int64_t>& columnFamilies,
      uint32_t maxParallelism = kDefaultMaxParallelism,
      uint32_t startKeyGroup = 0,
      uint32_t numKeyGroups = kDefaultMaxParallelism);

  rocksdb::DB* getDB() const;

  const rocksdb::ReadOptions* getReadOptions() const;

  const rocksdb::WriteOptions* getWriteOptions() const;

  std::unordered_map<std::string, rocksdb::ColumnFamilyHandle*>
  getColumnFamilies() const;

  folly::dynamic serialize() const override;

  static std::shared_ptr<const RocksDBKeyedStateBackendParameters> create(
      const folly::dynamic& obj,
      void* context);

  static void registerSerDe();

 private:
  int64_t dbHandle_;
  int64_t readOptionHandle_;
  int64_t writeOptionHandle_;
  std::unordered_map<std::string, int64_t> columnFamilyHandles_;
};

} // namespace facebook::velox::stateful
