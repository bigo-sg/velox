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

#include <unordered_map>
#include "velox/common/compression/Compression.h"
#include "velox/common/config/Config.h"
#include "velox/dwio/common/Options.h"

namespace facebook::velox::connector::filesystem {

using ConfigPtr = std::shared_ptr<const config::ConfigBase>;

class FileSystemWriteConfig {
 public:
  FileSystemWriteConfig(const ConfigPtr& config) : config_(config) {}

  static constexpr const char* kPath = "path";
  /// The config key fo format
  static constexpr const char* kFormat = "format";
  static constexpr const char* kFileRollingInterval =
      "sink.rolling-policy.rollover-interval";
  static constexpr const char* kFileRollingSize =
      "sink.rolling-policy.file-size";
  static constexpr const char* kPartitionCommitTrigger =
      "sink.partition-commit.trigger";
  /// Partition commit policy (e.g. "metastore", "success-file"). Passed through
  /// from Flink for configuration parity; Velox does not act on this value.
  /// Writing _SUCCESS markers and metastore updates are handled by Flink after
  /// it consumes commit() return values.
  static constexpr const char* kPartitionCommitPolicy =
      "sink.partition-commit.policy.kind";
  static constexpr const char* kPartitionCommitDelay =
      "sink.partition-commit.delay";
  /// The time zone in which a partition-time trigger interprets the
  /// timestamp extracted from the partition path (Flink's
  /// sink.partition-commit.watermark-time-zone). Independent of
  /// adjust_timestamp_to_session_timezone: the extracted wall clock must be
  /// resolved against a zone before it can be compared with the watermark.
  static constexpr const char* kPartitionCommitWatermarkTimeZone =
      "sink.partition-commit.watermark-time-zone";
  static constexpr const char* kPartitionTimeExtractPattern =
      "partition.time-extractor.timestamp-pattern";
  static constexpr const char* kFileCompression = "sink.file.compression";
  static constexpr const char* kFlushOnWrite = "sink.flush-on-write";
  static constexpr const char* kParquetCompressionCodec =
      "parquet.compression-codec";
  /// When true, write Parquet TIMESTAMP columns as legacy INT96 so Hive
  /// ParquetHiveSerDe can read them. When unset, defaults to true for
  /// format=parquet and connector=hive.
  static constexpr const char* kWriteInt96Timestamp =
      "parquet.write.int96.timestamp";
  /// Flink table option that selects INT64 instead of INT96 when true.
  static constexpr const char* kWriteInt64Timestamp =
      "parquet.write.int64.timestamp";
  /// Interpret INT96 input as wall time in this zone before encoding it in UTC.
  static constexpr const char* kWriteInt96TimestampTimezone =
      "parquet.write.int96.timestamp.time-zone";
  /// Hive catalog version passed by the Flink planner.
  static constexpr const char* kHiveVersion = "hive-version";
  /// Default JVM time zone passed by the Flink TaskManager.
  static constexpr const char* kJvmTimezone = "jvm_timezone";
  /// Write-table parameter (not the Velox connector id). Gluten-Flink sets
  /// ``filesystem`` on the offloaded filesystem sink.
  static constexpr const char* kConnector = "connector";
  static constexpr const char* kZstdCompressionLevel =
      "sink.zstd-compression-level";
  /// The default value of max partitions per writer.
  static constexpr const int32_t defaultMaxPartitionsPerWriter = 65535;
  static constexpr const int32_t defaultZstdCompressionLevel = 3;
  /// The supported file format to write
  const std::unordered_map<std::string, dwio::common::FileFormat>
      supportedFileFormats = {
          {"csv", dwio::common::FileFormat::TEXT},
          {"parquet", dwio::common::FileFormat::PARQUET},
          {"orc", dwio::common::FileFormat::ORC}};

  const std::string getPath();
  const dwio::common::FileFormat getFormat();
  const bool allowNullPartitionKeys() {
    return false;
  }
  const int32_t maxPartitionsPerWriter() {
    return defaultMaxPartitionsPerWriter;
  }
  const bool isPartitionPathAsLowerCase() {
    return true;
  }
  const int32_t getFileRollingIntervalMillis();
  const int64_t getFileRollingSize();
  const std::string getPartitionCommitTrigger();
  /// Returns sink.partition-commit.policy.kind for Flink-side use only.
  const std::string getPartitionCommitPolicy();
  const int32_t getPartitionCommitDelayMillis();
  /// Returns sink.partition-commit.watermark-time-zone; empty when unset.
  const std::string getPartitionCommitWatermarkTimeZone();
  const std::string getPartitionTimeExtractPattern();
  const common::CompressionKind getFileCompressionType();
  const int32_t getZstdCompressionLevel();
  const bool flushOnWrite();
  /// Whether Parquet timestamps should be written as INT96 for Hive
  /// compatibility.
  const bool writeInt96AsTimestamp();
  std::string parquetTimestampInputTimezone(
      const config::ConfigBase& sessionProperties,
      bool writeInt96) const;
  const bool exists(const std::string& configKey) {
    return config_ && config_->valueExists(configKey);
  }

  const ConfigPtr& config() {
    return config_;
  }

  template <typename T>
  const std::shared_ptr<T> updateAndGetAllConfigs(
      const std::unordered_map<std::string, std::string>& configs) const {
    std::unordered_map<std::string, std::string> rawConfigs =
        config_->rawConfigsCopy();
    // Both timestamp encoding keys represent the same setting.
    if (configs.count(kWriteInt96Timestamp) ||
        configs.count(kWriteInt64Timestamp)) {
      rawConfigs.erase(kWriteInt96Timestamp);
      rawConfigs.erase(kWriteInt64Timestamp);
    }
    rawConfigs.insert(configs.begin(), configs.end());
    // These table options select the writer format and timestamp convention.
    for (const auto* key :
         {kFormat, kConnector, kHiveVersion, kWriteInt96TimestampTimezone}) {
      if (auto it = configs.find(key); it != configs.end()) {
        rawConfigs.insert_or_assign(key, it->second);
      }
    }
    ConfigPtr newConfig =
        std::make_shared<const config::ConfigBase>(std::move(rawConfigs));
    return std::make_shared<T>(newConfig);
  }

 private:
  ConfigPtr config_;

  bool isHiveTable() const;

  template <typename T, bool throwException>
  const T checkAndGetConfigValue(
      const std::string& configKey,
      const T& defaultValue) const;
};
} // namespace facebook::velox::connector::filesystem
