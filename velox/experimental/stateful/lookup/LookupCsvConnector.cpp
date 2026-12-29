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
#include "velox/experimental/stateful/lookup/LookupCsvConnector.h"

#include "velox/experimental/stateful/lookup/LookupCsvIndexSource.h"

namespace facebook::velox::stateful {

LookupCsvColumnHandle::LookupCsvColumnHandle(
    std::string columnName,
    TypePtr columnType)
    : columnName_(std::move(columnName)), columnType_(std::move(columnType)) {
  VELOX_USER_CHECK_NOT_NULL(columnType_, "LookupCsv column type is null");
}

folly::dynamic LookupCsvColumnHandle::serialize() const {
  auto obj = ColumnHandle::serializeBase("LookupCsvColumnHandle");
  obj["columnName"] = columnName_;
  obj["columnType"] = columnType_->serialize();
  return obj;
}

// static
connector::ColumnHandlePtr LookupCsvColumnHandle::create(
    const folly::dynamic& obj,
    void* /*context*/) {
  return std::make_shared<LookupCsvColumnHandle>(
      obj["columnName"].asString(),
      ISerializable::deserialize<Type>(obj["columnType"]));
}

// static
void LookupCsvColumnHandle::registerSerDe() {
  auto& registry = DeserializationWithContextRegistryForSharedPtr();
  registry.Register("LookupCsvColumnHandle", create);
}

LookupCsvTableHandle::LookupCsvTableHandle(
    std::string connectorId,
    std::string filePath,
    RowTypePtr tableType,
    std::string keyColumn,
    bool hasHeader)
    : connector::ConnectorTableHandle(std::move(connectorId)),
      filePath_(std::move(filePath)),
      tableType_(std::move(tableType)),
      keyColumn_(std::move(keyColumn)),
      hasHeader_(hasHeader) {
  VELOX_USER_CHECK_NOT_NULL(tableType_, "LookupCsv table type is null");
  VELOX_USER_CHECK(
      tableType_->containsChild(keyColumn_),
      "LookupCsv key column {} is not a column of the table {}",
      keyColumn_,
      tableType_->toString());
}

std::string LookupCsvTableHandle::toString() const {
  return fmt::format(
      "LookupCsvTableHandle::{{file: {}, columns: {}, key: {}, header: {}}}",
      filePath_,
      tableType_->toString(),
      keyColumn_,
      hasHeader_);
}

folly::dynamic LookupCsvTableHandle::serialize() const {
  auto obj =
      connector::ConnectorTableHandle::serializeBase("LookupCsvTableHandle");
  obj["filePath"] = filePath_;
  obj["tableType"] = tableType_->serialize();
  obj["keyColumn"] = keyColumn_;
  obj["hasHeader"] = hasHeader_;
  return obj;
}

// static
connector::ConnectorTableHandlePtr LookupCsvTableHandle::create(
    const folly::dynamic& obj,
    void* /*context*/) {
  return std::make_shared<LookupCsvTableHandle>(
      obj["connectorId"].asString(),
      obj["filePath"].asString(),
      ISerializable::deserialize<RowType>(obj["tableType"]),
      obj["keyColumn"].asString(),
      obj["hasHeader"].asBool());
}

// static
void LookupCsvTableHandle::registerSerDe() {
  auto& registry = DeserializationWithContextRegistryForSharedPtr();
  registry.Register("LookupCsvTableHandle", create);
}

LookupCsvConnector::LookupCsvConnector(
    const std::string& id,
    const std::shared_ptr<const config::ConfigBase>& config)
    : connector::Connector(id) {
  VELOX_USER_CHECK_NOT_NULL(config, "LookupCsv connector config is null");
}

std::unique_ptr<connector::DataSource> LookupCsvConnector::createDataSource(
    const RowTypePtr& /*outputType*/,
    const std::shared_ptr<connector::ConnectorTableHandle>& /*tableHandle*/,
    const std::unordered_map<
        std::string,
        std::shared_ptr<connector::ColumnHandle>>& /*columnHandles*/,
    connector::ConnectorQueryCtx* /*connectorQueryCtx*/) {
  // The lookup table is never a pipeline source: it is reached only through
  // the index source that IndexLookupJoin creates.
  VELOX_UNSUPPORTED(
      "The lookup-csv connector does not support scan; it serves lookups only");
}

std::unique_ptr<connector::DataSink> LookupCsvConnector::createDataSink(
    RowTypePtr /*inputType*/,
    std::shared_ptr<connector::ConnectorInsertTableHandle>
    /*connectorInsertTableHandle*/,
    connector::ConnectorQueryCtx* /*connectorQueryCtx*/,
    connector::CommitStrategy /*commitStrategy*/) {
  VELOX_UNSUPPORTED("The lookup-csv connector does not support writes");
}

std::shared_ptr<connector::IndexSource> LookupCsvConnector::createIndexSource(
    const RowTypePtr& inputType,
    size_t numJoinKeys,
    const std::vector<std::shared_ptr<core::IndexLookupCondition>>&
        joinConditions,
    const RowTypePtr& outputType,
    const std::shared_ptr<connector::ConnectorTableHandle>& tableHandle,
    const std::unordered_map<
        std::string,
        std::shared_ptr<connector::ColumnHandle>>& columnHandles,
    connector::ConnectorQueryCtx* connectorQueryCtx) {
  auto handle =
      std::dynamic_pointer_cast<const LookupCsvTableHandle>(tableHandle);
  VELOX_USER_CHECK_NOT_NULL(
      handle,
      "LookupCsvConnector expects a LookupCsvTableHandle, got {}",
      tableHandle->toString());
  return std::make_shared<LookupCsvIndexSource>(
      inputType,
      numJoinKeys,
      joinConditions,
      outputType,
      tableHandle,
      columnHandles,
      connectorQueryCtx);
}

void registerLookupCsvSerDe() {
  LookupCsvColumnHandle::registerSerDe();
  LookupCsvTableHandle::registerSerDe();
}

} // namespace facebook::velox::stateful
