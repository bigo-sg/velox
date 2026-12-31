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

#include <string>
#include <unordered_map>
#include <vector>

#include "velox/connectors/Connector.h"
#include "velox/core/PlanNode.h"
#include "velox/type/Type.h"

namespace facebook::velox::stateful {

/// A lookup-only connector over a bounded CSV file, the native counterpart of
/// a Flink lookup table: a temporal side input that every probe row queries
/// by key. The connector exposes no scan (the table is never a pipeline
/// source); it only serves `IndexLookupJoin` through `createIndexSource`.
/// The whole file is read once per index source and indexed by its key
/// column, so a lookup is an in-memory hash probe.
///
/// Column handle of the CSV lookup table: the table column name and type.
class LookupCsvColumnHandle : public connector::ColumnHandle {
 public:
  LookupCsvColumnHandle(std::string columnName, TypePtr columnType);

  const std::string& name() const override {
    return columnName_;
  }

  const TypePtr& columnType() const {
    return columnType_;
  }

  folly::dynamic serialize() const override;

  static void registerSerDe();

  static connector::ColumnHandlePtr create(
      const folly::dynamic& obj,
      void* context);

 private:
  const std::string columnName_;
  const TypePtr columnType_;
};

/// Table handle of the CSV lookup table: the file to read, the table schema
/// (column names and types in file order), the key column the lookup joins
/// on, and whether the file starts with a header line.
class LookupCsvTableHandle : public connector::ConnectorTableHandle {
 public:
  LookupCsvTableHandle(
      std::string connectorId,
      std::string filePath,
      RowTypePtr tableType,
      std::string keyColumn,
      bool hasHeader);

  const std::string& name() const override {
    static const std::string kName{"LookupCsvTableHandle"};
    return kName;
  }

  bool supportsIndexLookup() const override {
    return true;
  }

  std::string toString() const override;

  folly::dynamic serialize() const override;

  static void registerSerDe();

  static connector::ConnectorTableHandlePtr create(
      const folly::dynamic& obj,
      void* context);

  const std::string& filePath() const {
    return filePath_;
  }

  const RowTypePtr& tableType() const {
    return tableType_;
  }

  const std::string& keyColumn() const {
    return keyColumn_;
  }

  bool hasHeader() const {
    return hasHeader_;
  }

 private:
  const std::string filePath_;
  const RowTypePtr tableType_;
  const std::string keyColumn_;
  const bool hasHeader_;
};

/// The lookup-only connector. `createDataSource` is unsupported: the table is
/// reached only through the index source that `IndexLookupJoin` creates.
class LookupCsvConnector : public connector::Connector {
 public:
  static constexpr std::string_view kConnectorName{"lookup-csv"};

  LookupCsvConnector(
      const std::string& id,
      const std::shared_ptr<const config::ConfigBase>& config);

  bool supportsIndexLookup() const override {
    return true;
  }

  std::unique_ptr<connector::DataSource> createDataSource(
      const RowTypePtr& outputType,
      const std::shared_ptr<connector::ConnectorTableHandle>& tableHandle,
      const std::unordered_map<
          std::string,
          std::shared_ptr<connector::ColumnHandle>>& columnHandles,
      connector::ConnectorQueryCtx* connectorQueryCtx) override;

  std::unique_ptr<connector::DataSink> createDataSink(
      RowTypePtr inputType,
      std::shared_ptr<connector::ConnectorInsertTableHandle>
          connectorInsertTableHandle,
      connector::ConnectorQueryCtx* connectorQueryCtx,
      connector::CommitStrategy commitStrategy) override;

  std::shared_ptr<connector::IndexSource> createIndexSource(
      const RowTypePtr& inputType,
      size_t numJoinKeys,
      const std::vector<std::shared_ptr<core::IndexLookupCondition>>&
          joinConditions,
      const RowTypePtr& outputType,
      const std::shared_ptr<connector::ConnectorTableHandle>& tableHandle,
      const std::unordered_map<
          std::string,
          std::shared_ptr<connector::ColumnHandle>>& columnHandles,
      connector::ConnectorQueryCtx* connectorQueryCtx) override;
};

/// Registers the serde of both handles in the shared deserialization
/// registry. Call once at process start, before any plan is deserialized.
void registerLookupCsvSerDe();

} // namespace facebook::velox::stateful
