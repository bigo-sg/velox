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
#include <folly/init/Init.h>
#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>

#include "velox/common/base/PrefixSortConfig.h"
#include "velox/common/base/SpillConfig.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/config/Config.h"
#include "velox/core/Expressions.h"
#include "velox/core/PlanFragment.h"
#include "velox/exec/Driver.h"
#include "velox/exec/IndexLookupJoin.h"
#include "velox/exec/Task.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/experimental/stateful/StatefulOperator.h"
#include "velox/experimental/stateful/StatefulPlanNode.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/experimental/stateful/lookup/LookupCsvConnector.h"
#include "velox/experimental/stateful/lookup/LookupCsvIndexSource.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::stateful::test {
namespace {

using namespace facebook::velox;

static constexpr const char* kConnectorId = "connector-lookup-csv-test";

// Writes 'content' to a fresh file under a per-run temp directory and
// returns the path.
std::string writeTempCsv(const std::string& name, const std::string& content) {
  static const auto dir = [] {
    const auto path = std::filesystem::temp_directory_path() /
        fmt::format("velox-lookup-csv-{}", getpid());
    std::filesystem::create_directories(path);
    return path;
  }();
  const auto path = dir / name;
  std::ofstream out(path, std::ios::binary | std::ios::trunc);
  out << content;
  out.close();
  return path.string();
}

// Drives the index source directly, without the join operator: one lookup
// per request, drained through the iterator like the operator does.
class LookupCsvTest : public exec::test::OperatorTestBase {
 protected:
  void SetUp() override {
    OperatorTestBase::SetUp();
    registerLookupCsvSerDe();
    Type::registerSerDe();
    connector_ = std::make_shared<LookupCsvConnector>(
        kConnectorId,
        std::make_shared<config::ConfigBase>(
            std::unordered_map<std::string, std::string>()));
  }

  static std::shared_ptr<connector::ColumnHandle> column(
      const std::string& name,
      const TypePtr& type) {
    return std::make_shared<LookupCsvColumnHandle>(name, type);
  }

  // A connector query ctx over the test pool. The index source only reads
  // the pool, so the rest of the context is left at defaults; the config
  // objects are kept alive by the fixture because the ctx holds raw pointers.
  connector::ConnectorQueryCtx* queryCtx() {
    if (!queryCtx_) {
      sessionConfig_ = std::make_shared<config::ConfigBase>(
          std::unordered_map<std::string, std::string>());
      spillConfig_ = std::make_shared<common::SpillConfig>();
      queryCtx_ = std::make_unique<connector::ConnectorQueryCtx>(
          pool(),
          pool(),
          sessionConfig_.get(),
          spillConfig_.get(),
          common::PrefixSortConfig{},
          /*expressionEvaluator=*/nullptr,
          /*cache=*/nullptr,
          /*queryId=*/"lookup_csv_test",
          /*taskId=*/"task",
          /*planNodeId=*/"lookup",
          /*driverId=*/0,
          /*sessionTimezone=*/"UTC");
    }
    return queryCtx_.get();
  }

  std::shared_ptr<LookupCsvIndexSource> makeSource(
      const RowTypePtr& inputType,
      size_t numJoinKeys,
      const std::vector<std::shared_ptr<core::IndexLookupCondition>>&
          joinConditions,
      const RowTypePtr& outputType,
      const std::shared_ptr<connector::ConnectorTableHandle>& handle,
      const std::unordered_map<
          std::string,
          std::shared_ptr<connector::ColumnHandle>>& assignments) {
    return std::static_pointer_cast<LookupCsvIndexSource>(
        connector_->createIndexSource(
            inputType,
            numJoinKeys,
            joinConditions,
            outputType,
            handle,
            assignments,
            queryCtx()));
  }

  // A lookup source over a BIGINT key column 'key' and a BIGINT value 'v',
  // probed through an input row of one BIGINT column named 'key'.
  std::shared_ptr<LookupCsvIndexSource> makeSource(
      const std::string& path,
      const RowTypePtr& outputType) {
    const auto tableType = ROW({"key", "v"}, {BIGINT(), BIGINT()});
    const auto handle = std::make_shared<LookupCsvTableHandle>(
        kConnectorId, path, tableType, "key", false);
    return makeSource(
        ROW({"key"}, {BIGINT()}),
        1,
        {},
        outputType,
        handle,
        {{"key", column("key", BIGINT())}, {"v", column("v", BIGINT())}});
  }

  std::shared_ptr<LookupCsvConnector> connector_;
  std::shared_ptr<config::ConfigBase> sessionConfig_;
  std::shared_ptr<common::SpillConfig> spillConfig_;
  std::unique_ptr<connector::ConnectorQueryCtx> queryCtx_;
};

TEST_F(LookupCsvTest, handleSerdeRoundTrip) {
  const auto tableType = ROW({"key", "v"}, {BIGINT(), VARCHAR()});
  const LookupCsvTableHandle handle(
      kConnectorId, "/tmp/side.csv", tableType, "key", true);
  const auto obj = handle.serialize();
  const auto restored = std::dynamic_pointer_cast<const LookupCsvTableHandle>(
      ISerializable::deserialize<connector::ConnectorTableHandle>(obj));
  ASSERT_NE(restored, nullptr);
  EXPECT_EQ(handle.connectorId(), restored->connectorId());
  EXPECT_EQ(handle.filePath(), restored->filePath());
  EXPECT_TRUE(handle.tableType()->equivalent(*restored->tableType()));
  EXPECT_EQ(handle.keyColumn(), restored->keyColumn());
  EXPECT_EQ(handle.hasHeader(), restored->hasHeader());
  EXPECT_TRUE(restored->supportsIndexLookup());

  const LookupCsvColumnHandle columnHandle("v", VARCHAR());
  const auto restoredColumn =
      std::dynamic_pointer_cast<const LookupCsvColumnHandle>(
          ISerializable::deserialize<connector::ColumnHandle>(
              columnHandle.serialize()));
  ASSERT_NE(restoredColumn, nullptr);
  EXPECT_EQ("v", restoredColumn->name());
  EXPECT_TRUE(restoredColumn->columnType()->equivalent(*VARCHAR()));
}

// Miss, multiple matches, a null key, and the probe order: the output follows
// the input row order, the matches of one key follow the file order, and a
// null key matches nothing. The iterator is drained in small batches to
// exercise the batching contract.
TEST_F(LookupCsvTest, indexSourceLookupOrderMissMultiAndNull) {
  const auto path =
      writeTempCsv("side_order.csv", "1,10\n2,20\n1,11\n3,30\n2,21\n");
  const auto outputType = ROW({"key", "v"}, {BIGINT(), BIGINT()});
  auto source = makeSource(path, outputType);
  ASSERT_EQ(5, source->numRows());

  auto input = makeRowVector(
      {"key"}, {makeNullableFlatVector<int64_t>({2, std::nullopt, 7, 1, 2})});
  connector::IndexSource::LookupRequest request(input);
  auto iter = source->lookup(request);
  ContinueFuture future = ContinueFuture::makeEmpty();

  std::vector<int64_t> keys;
  std::vector<int64_t> values;
  std::vector<vector_size_t> hits;
  int batches = 0;
  while (true) {
    auto result = iter->next(2, future);
    ASSERT_FALSE(future.valid()) << "the lookup is synchronous";
    if (!result.has_value() || result.value() == nullptr) {
      break;
    }
    ++batches;
    const auto& lookup = *result.value();
    ASSERT_LE(lookup.output->size(), 2);
    ASSERT_EQ(lookup.size(), lookup.output->size());
    const auto* rawHits = lookup.inputHits->as<vector_size_t>();
    const auto keyVector = lookup.output->childAt(0)->as<FlatVector<int64_t>>();
    const auto valueVector =
        lookup.output->childAt(1)->as<FlatVector<int64_t>>();
    for (auto i = 0; i < lookup.output->size(); ++i) {
      hits.push_back(rawHits[i]);
      keys.push_back(keyVector->valueAt(i));
      values.push_back(valueVector->valueAt(i));
    }
  }
  // input 0 (key=2): 20, 21 in file order; input 1 (null): nothing; input 2
  // (key=7): miss; input 3 (key=1): 10, 11; input 4 (key=2): 20, 21.
  EXPECT_EQ((std::vector<vector_size_t>{0, 0, 3, 3, 4, 4}), hits);
  EXPECT_EQ((std::vector<int64_t>{2, 2, 1, 1, 2, 2}), keys);
  EXPECT_EQ((std::vector<int64_t>{20, 21, 10, 11, 20, 21}), values);
  EXPECT_EQ(3, batches);
}

// A header line is skipped, and an INTEGER key column with a DOUBLE value is
// served as well.
TEST_F(LookupCsvTest, indexSourceHeaderAndIntegerKey) {
  const auto path = writeTempCsv("side_header.csv", "key,v\n5,50.5\n6,60.25\n");
  const auto tableType = ROW({"key", "v"}, {INTEGER(), DOUBLE()});
  const auto handle = std::make_shared<LookupCsvTableHandle>(
      kConnectorId, path, tableType, "key", true);
  const auto outputType = ROW({"key", "v"}, {INTEGER(), DOUBLE()});
  auto source = makeSource(
      ROW({"key"}, {INTEGER()}),
      1,
      {},
      outputType,
      handle,
      {{"key", column("key", INTEGER())}, {"v", column("v", DOUBLE())}});
  ASSERT_EQ(2, source->numRows());

  auto input = makeRowVector({"key"}, {makeFlatVector<int32_t>({6, 5, 9})});
  connector::IndexSource::LookupRequest request(input);
  auto iter = source->lookup(request);
  ContinueFuture future = ContinueFuture::makeEmpty();
  auto result = iter->next(10, future);
  ASSERT_TRUE(result.has_value());
  ASSERT_NE(result.value(), nullptr);
  ASSERT_EQ(2, result.value()->size());
  const auto* rawHits = result.value()->inputHits->as<vector_size_t>();
  EXPECT_EQ(0, rawHits[0]);
  EXPECT_EQ(1, rawHits[1]);
  const auto values =
      result.value()->output->childAt(1)->as<FlatVector<double>>();
  EXPECT_DOUBLE_EQ(60.25, values->valueAt(0));
  EXPECT_DOUBLE_EQ(50.5, values->valueAt(1));
  EXPECT_EQ(nullptr, iter->next(10, future).value().get());
}

// A VARCHAR value column round-trips through the row container, including an
// empty string and a quoted field with an escaped quote and a comma.
TEST_F(LookupCsvTest, indexSourceVarcharValues) {
  const auto path =
      writeTempCsv("side_varchar.csv", "1,\"a,b\"\n2,\n3,\"say \"\"hi\"\"\"\n");
  const auto tableType = ROW({"key", "v"}, {BIGINT(), VARCHAR()});
  const auto handle = std::make_shared<LookupCsvTableHandle>(
      kConnectorId, path, tableType, "key", false);
  const auto outputType = ROW({"key", "v"}, {BIGINT(), VARCHAR()});
  auto source = makeSource(
      ROW({"key"}, {BIGINT()}),
      1,
      {},
      outputType,
      handle,
      {{"key", column("key", BIGINT())}, {"v", column("v", VARCHAR())}});
  ASSERT_EQ(3, source->numRows());

  auto input = makeRowVector({"key"}, {makeFlatVector<int64_t>({3, 2, 1})});
  connector::IndexSource::LookupRequest request(input);
  auto iter = source->lookup(request);
  ContinueFuture future = ContinueFuture::makeEmpty();
  auto result = iter->next(10, future);
  ASSERT_TRUE(result.has_value() && result.value() != nullptr);
  const auto values =
      result.value()->output->childAt(1)->as<FlatVector<StringView>>();
  ASSERT_EQ(3, values->size());
  EXPECT_EQ("say \"hi\"", values->valueAt(0).getString());
  EXPECT_EQ("", values->valueAt(1).getString());
  EXPECT_EQ("a,b", values->valueAt(2).getString());
}

// The lookup scan may name its columns differently from the table when the
// planner has to keep the join output names unique: every scan column is
// resolved to its table column through the column handle, the key included.
TEST_F(LookupCsvTest, indexSourceResolvesScanColumnsThroughHandles) {
  const auto path = writeTempCsv("side_renamed.csv", "1,10\n2,20\n1,11\n");
  const auto tableType = ROW({"key", "v"}, {BIGINT(), BIGINT()});
  const auto handle = std::make_shared<LookupCsvTableHandle>(
      kConnectorId, path, tableType, "key", false);
  const auto outputType = ROW({"k0", "v0"}, {BIGINT(), BIGINT()});
  auto source = makeSource(
      ROW({"k0"}, {BIGINT()}),
      1,
      {},
      outputType,
      handle,
      {{"k0", column("key", BIGINT())}, {"v0", column("v", BIGINT())}});
  ASSERT_EQ(3, source->numRows());

  auto input = makeRowVector({"k0"}, {makeFlatVector<int64_t>({1, 2})});
  connector::IndexSource::LookupRequest request(input);
  auto iter = source->lookup(request);
  ContinueFuture future = ContinueFuture::makeEmpty();
  auto result = iter->next(10, future);
  ASSERT_TRUE(result.has_value() && result.value() != nullptr);
  ASSERT_EQ(3, result.value()->size());
  EXPECT_EQ(
      outputType->names(), asRowType(result.value()->output->type())->names());
  DecodedVector keys(*result.value()->output->childAt(0));
  DecodedVector values(*result.value()->output->childAt(1));
  EXPECT_EQ(1, keys.valueAt<int64_t>(0));
  EXPECT_EQ(10, values.valueAt<int64_t>(0));
  EXPECT_EQ(1, keys.valueAt<int64_t>(1));
  EXPECT_EQ(11, values.valueAt<int64_t>(1));
  EXPECT_EQ(2, keys.valueAt<int64_t>(2));
  EXPECT_EQ(20, values.valueAt<int64_t>(2));

  // A scan column whose handle names a non-key table column is not a key.
  VELOX_ASSERT_THROW(
      makeSource(
          ROW({"k0"}, {BIGINT()}),
          1,
          {},
          outputType,
          handle,
          {{"k0", column("v", BIGINT())}, {"v0", column("v", BIGINT())}}),
      "is keyed on column key but the lookup probes column v");
}

// A quoted VARCHAR field may span lines and may contain a doubled quote; the
// line breaks inside the quotes are part of the value, and the records after
// it are still split correctly.
TEST_F(LookupCsvTest, indexSourceQuotedVarcharWithLineBreaks) {
  const auto path = writeTempCsv(
      "side_multiline.csv",
      "1,\"line one\nline two\"\n2,\"say \"\"hi\"\", ok\"\n3,plain\n4,\"line one\nline two\"\n");
  const auto tableType = ROW({"key", "v"}, {BIGINT(), VARCHAR()});
  const auto handle = std::make_shared<LookupCsvTableHandle>(
      kConnectorId, path, tableType, "key", false);
  const auto outputType = ROW({"key", "v"}, {BIGINT(), VARCHAR()});
  auto source = makeSource(
      ROW({"key"}, {BIGINT()}),
      1,
      {},
      outputType,
      handle,
      {{"key", column("key", BIGINT())}, {"v", column("v", VARCHAR())}});
  ASSERT_EQ(4, source->numRows());

  auto input = makeRowVector({"key"}, {makeFlatVector<int64_t>({1, 2, 3, 4})});
  connector::IndexSource::LookupRequest request(input);
  auto iter = source->lookup(request);
  ContinueFuture future = ContinueFuture::makeEmpty();
  auto result = iter->next(10, future);
  ASSERT_TRUE(result.has_value() && result.value() != nullptr);
  ASSERT_EQ(4, result.value()->size());
  DecodedVector values(*result.value()->output->childAt(1));
  EXPECT_EQ("line one\nline two", values.valueAt<StringView>(0).getString());
  EXPECT_EQ("say \"hi\", ok", values.valueAt<StringView>(1).getString());
  EXPECT_EQ("plain", values.valueAt<StringView>(2).getString());
  EXPECT_EQ("line one\nline two", values.valueAt<StringView>(3).getString());
  EXPECT_EQ(nullptr, iter->next(10, future).value().get());
}

// CRLF line endings and a file that does not end with a line break: the last
// record ends with a carriage return that belongs to the line ending, not to
// the value; a numeric field in that position would not parse at all.
TEST_F(LookupCsvTest, indexSourceCrlfWithoutFinalLineBreak) {
  const auto path = writeTempCsv(
      "side_crlf.csv",
      "key,qty,price,name\r\n"
      "1,10,1.5,\"line one\nline two\"\r\n"
      "2,20,2.5,\"say \"\"hi\"\", ok\"\r\n"
      "3,30,3.5,last\r");
  const auto tableType =
      ROW({"key", "qty", "price", "name"},
          {BIGINT(), INTEGER(), DOUBLE(), VARCHAR()});
  const auto handle = std::make_shared<LookupCsvTableHandle>(
      kConnectorId, path, tableType, "key", true);
  const auto outputType =
      ROW({"key", "qty", "price", "name"},
          {BIGINT(), INTEGER(), DOUBLE(), VARCHAR()});
  auto source = makeSource(
      ROW({"key"}, {BIGINT()}),
      1,
      {},
      outputType,
      handle,
      {{"key", column("key", BIGINT())},
       {"qty", column("qty", INTEGER())},
       {"price", column("price", DOUBLE())},
       {"name", column("name", VARCHAR())}});
  ASSERT_EQ(3, source->numRows());

  auto input = makeRowVector({"key"}, {makeFlatVector<int64_t>({1, 2, 3})});
  connector::IndexSource::LookupRequest request(input);
  auto iter = source->lookup(request);
  ContinueFuture future = ContinueFuture::makeEmpty();
  auto result = iter->next(10, future);
  ASSERT_TRUE(result.has_value() && result.value() != nullptr);
  ASSERT_EQ(3, result.value()->size());
  DecodedVector names(*result.value()->output->childAt(3));
  EXPECT_EQ("line one\nline two", names.valueAt<StringView>(0).getString());
  EXPECT_EQ("say \"hi\", ok", names.valueAt<StringView>(1).getString());
  // The carriage return of the last record is dropped, not part of the value.
  EXPECT_EQ("last", names.valueAt<StringView>(2).getString());

  // A numeric field at the end of the last record is parsed without the
  // carriage return; keeping it would fail the whole-field check.
  const auto numericPath =
      writeTempCsv("side_crlf_numeric.csv", "1,10\r\n2,20\r");
  const auto numericOutputType = ROW({"key", "v"}, {BIGINT(), BIGINT()});
  auto numericSource = makeSource(numericPath, numericOutputType);
  ASSERT_EQ(2, numericSource->numRows());
  auto numericInput = makeRowVector(
      {"key"}, {makeFlatVector<int64_t>(std::vector<int64_t>{2})});
  connector::IndexSource::LookupRequest numericRequest(numericInput);
  auto numericIter = numericSource->lookup(numericRequest);
  auto numericResult = numericIter->next(10, future);
  ASSERT_TRUE(numericResult.has_value() && numericResult.value() != nullptr);
  ASSERT_EQ(1, numericResult.value()->size());
  DecodedVector values(*numericResult.value()->output->childAt(1));
  EXPECT_EQ(20, values.valueAt<int64_t>(0));
}

// A probe batch whose rows all hit a key with thousands of matches: the
// matches are produced batch by batch as the operator drains them, so the
// lookup never materializes probe rows times matches. Every batch is at most
// the requested size, the input hits repeat each probe row in order, and the
// matches of a probe row follow the file order.
TEST_F(LookupCsvTest, indexSourceProducesManyMatchesLazily) {
  std::string content;
  constexpr int kTableRows = 2000;
  for (int i = 0; i < kTableRows; ++i) {
    content += fmt::format("7,{}\n", i);
  }
  const auto path = writeTempCsv("side_many.csv", content);
  const auto tableType = ROW({"key", "v"}, {BIGINT(), BIGINT()});
  const auto handle = std::make_shared<LookupCsvTableHandle>(
      kConnectorId, path, tableType, "key", false);
  const auto outputType = ROW({"key", "v"}, {BIGINT(), BIGINT()});
  auto source = makeSource(
      ROW({"key"}, {BIGINT()}),
      1,
      {},
      outputType,
      handle,
      {{"key", column("key", BIGINT())}, {"v", column("v", BIGINT())}});
  ASSERT_EQ(kTableRows, source->numRows());

  constexpr vector_size_t kProbeRows = 1000;
  std::vector<int64_t> keys(kProbeRows, 7);
  auto input = makeRowVector({"key"}, {makeFlatVector<int64_t>(keys)});
  connector::IndexSource::LookupRequest request(input);
  auto iter = source->lookup(request);
  ContinueFuture future = ContinueFuture::makeEmpty();
  constexpr vector_size_t kBatch = 4096;
  int64_t served = 0;
  int batches = 0;
  while (true) {
    auto result = iter->next(kBatch, future);
    ASSERT_FALSE(future.valid()) << "the lookup is synchronous";
    if (!result.has_value() || result.value() == nullptr) {
      break;
    }
    ++batches;
    const auto& lookup = *result.value();
    ASSERT_LE(lookup.output->size(), kBatch);
    ASSERT_EQ(lookup.size(), lookup.output->size());
    const auto* rawHits = lookup.inputHits->as<vector_size_t>();
    DecodedVector values(*lookup.output->childAt(1));
    for (auto i = 0; i < lookup.output->size(); ++i) {
      const int64_t expectedRow = served / kTableRows;
      const int64_t expectedValue = served % kTableRows;
      EXPECT_EQ(expectedRow, rawHits[i]);
      EXPECT_EQ(
          7, DecodedVector(*lookup.output->childAt(0)).valueAt<int64_t>(i));
      EXPECT_EQ(expectedValue, values.valueAt<int64_t>(i));
      ++served;
    }
  }
  EXPECT_EQ(kProbeRows * kTableRows, served);
  EXPECT_EQ((kProbeRows * kTableRows + kBatch - 1) / kBatch, batches);
}

// A file that cannot be read to the end fails loud instead of serving the
// prefix read so far as the whole table: a directory opens but reads nothing.
TEST_F(LookupCsvTest, indexSourceRejectsUnreadableFile) {
  const auto dir = std::filesystem::temp_directory_path() /
      fmt::format("velox-lookup-csv-dir-{}", getpid());
  std::filesystem::create_directories(dir);
  const auto tableType = ROW({"key", "v"}, {BIGINT(), BIGINT()});
  const auto handle = std::make_shared<LookupCsvTableHandle>(
      kConnectorId, dir.string(), tableType, "key", false);
  const auto outputType = ROW({"key", "v"}, {BIGINT(), BIGINT()});
  VELOX_ASSERT_THROW(
      makeSource(
          ROW({"key"}, {BIGINT()}),
          1,
          {},
          outputType,
          handle,
          {{"key", column("key", BIGINT())}, {"v", column("v", BIGINT())}}),
      "CSV lookup table");
}

// Unsupported shapes fail loud at source creation, before any lookup: two
// equality keys, a VARCHAR key column, an extra IN lookup condition, and an
// output column that is not a column of the table.
TEST_F(LookupCsvTest, indexSourceRejectsUnsupportedShapes) {
  const auto path = writeTempCsv("side_unsupported.csv", "1,1.5\n");
  const auto tableType = ROW({"key", "v"}, {BIGINT(), DOUBLE()});
  const auto handle = std::make_shared<LookupCsvTableHandle>(
      kConnectorId, path, tableType, "key", false);
  const auto outputType = ROW({"key", "v"}, {BIGINT(), DOUBLE()});
  const auto assignments =
      std::unordered_map<std::string, std::shared_ptr<connector::ColumnHandle>>{
          {"key", column("key", BIGINT())}, {"v", column("v", DOUBLE())}};
  // Two join keys.
  VELOX_ASSERT_THROW(
      makeSource(
          ROW({"key", "key2"}, {BIGINT(), BIGINT()}),
          2,
          {},
          outputType,
          handle,
          assignments),
      "exactly one equality key");
  // A VARCHAR key column.
  const auto varcharKeyTable = ROW({"key", "v"}, {VARCHAR(), BIGINT()});
  const auto varcharKeyHandle = std::make_shared<LookupCsvTableHandle>(
      kConnectorId, path, varcharKeyTable, "key", false);
  VELOX_ASSERT_THROW(
      makeSource(
          ROW({"key"}, {VARCHAR()}),
          1,
          {},
          ROW({"key", "v"}, {VARCHAR(), BIGINT()}),
          varcharKeyHandle,
          {{"key", column("key", VARCHAR())}, {"v", column("v", BIGINT())}}),
      "does not support key column type");
  // An extra IN lookup condition.
  const auto inCondition = std::make_shared<core::InIndexLookupCondition>(
      std::make_shared<core::FieldAccessTypedExpr>(BIGINT(), "key"),
      std::make_shared<core::ConstantTypedExpr>(
          makeArrayVectorFromJson<int64_t>({"[1]"})));
  VELOX_ASSERT_THROW(
      makeSource(
          ROW({"key"}, {BIGINT()}),
          1,
          {inCondition},
          outputType,
          handle,
          assignments),
      "does not support extra IN/BETWEEN");
  // An output column the table does not have.
  VELOX_ASSERT_THROW(
      makeSource(
          ROW({"key"}, {BIGINT()}),
          1,
          {},
          ROW({"key", "missing"}, {BIGINT(), BIGINT()}),
          handle,
          assignments),
      "has no column missing");
}

// Captures every record the join emits.
class CaptureTarget : public StatefulOperator {
 public:
  explicit CaptureTarget(exec::DriverCtx* driverCtx)
      : StatefulOperator(std::make_unique<CaptureSpy>(driverCtx), {}) {}

  void addInput(StreamElementPtr input) override {
    inputs_.push_back(std::move(input));
  }

  void advance() override {}

  const std::vector<StreamElementPtr>& inputs() const {
    return inputs_;
  }

  // A sink operator that never produces output; the generic StatefulOperator
  // needs a wrapped exec::Operator.
  class CaptureSpy : public exec::Operator {
   public:
    explicit CaptureSpy(
        exec::DriverCtx* driverCtx,
        const std::string& id = "capture_spy")
        : Operator(driverCtx, ROW({"c"}, {BIGINT()}), 0, id, "Spy") {}

    bool needsInput() const override {
      return false;
    }

    void addInput(RowVectorPtr) override {}

    RowVectorPtr getOutput() override {
      return nullptr;
    }

    exec::BlockingReason isBlocked(ContinueFuture*) override {
      return exec::BlockingReason::kNotBlocked;
    }

    bool isFinished() override {
      return true;
    }
  };

 private:
  std::vector<StreamElementPtr> inputs_;
};

// Drives exec::IndexLookupJoin through the generic StatefulOperator shell
// (the path StatefulPlanner::transformGenericOperator takes) over the CSV
// lookup table.
class LookupJoinOperatorTest : public exec::test::OperatorTestBase {
 protected:
  void SetUp() override {
    OperatorTestBase::SetUp();
    registerLookupCsvSerDe();
    Type::registerSerDe();
    core::PlanNode::registerSerDe();
    core::ITypedExpr::registerSerDe();
    StatefulPlanNode::registerSerDe();
    connector::registerConnector(std::make_shared<LookupCsvConnector>(
        kConnectorId,
        std::make_shared<config::ConfigBase>(
            std::unordered_map<std::string, std::string>())));
    core::PlanFragment planFragment;
    planFragment.planNode = std::make_shared<core::ValuesNode>(
        core::PlanNodeId{"values"},
        std::vector<RowVectorPtr>{
            makeRowVector({"k"}, {makeFlatVector<int64_t>({1})})});
    executor_ = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    task_ = exec::Task::create(
        "LookupJoinOperatorTest_task",
        std::move(planFragment),
        0,
        core::QueryCtx::create(executor_.get()),
        exec::Task::ExecutionMode::kParallel);
    driver_ = exec::Driver::testingCreate();
    driverCtx_ = std::make_unique<exec::DriverCtx>(task_, 0, 0, 0, 0);
    driverCtx_->driver = driver_.get();
  }

  void TearDown() override {
    driverCtx_.reset();
    driver_.reset();
    task_.reset();
    executor_.reset();
    connector::unregisterConnector(kConnectorId);
    OperatorTestBase::TearDown();
  }

  // The lookup table scan node over the CSV file: the table columns in file
  // order, each assigned through a LookupCsvColumnHandle.
  std::shared_ptr<core::TableScanNode> lookupSource(
      const std::string& path,
      const RowTypePtr& lookupType) {
    const auto handle = std::make_shared<LookupCsvTableHandle>(
        kConnectorId, path, lookupType, "key", false);
    std::unordered_map<std::string, std::shared_ptr<connector::ColumnHandle>>
        assignments;
    for (const auto& name : lookupType->names()) {
      assignments.emplace(
          name,
          std::make_shared<LookupCsvColumnHandle>(
              name, lookupType->findChild(name)));
    }
    return std::make_shared<core::TableScanNode>(
        core::PlanNodeId{"lookup"}, lookupType, handle, assignments);
  }

  std::shared_ptr<core::IndexLookupJoinNode> joinNode(
      const std::string& path,
      const RowTypePtr& lookupType,
      const RowTypePtr& outputType) {
    return std::make_shared<core::IndexLookupJoinNode>(
        core::PlanNodeId{"join"},
        core::JoinType::kInner,
        std::vector<core::FieldAccessTypedExprPtr>{
            std::make_shared<core::FieldAccessTypedExpr>(BIGINT(), "k")},
        std::vector<core::FieldAccessTypedExprPtr>{
            std::make_shared<core::FieldAccessTypedExpr>(BIGINT(), "key")},
        std::vector<core::IndexLookupConditionPtr>{},
        std::make_shared<core::ValuesNode>(
            core::PlanNodeId{"values"},
            std::vector<RowVectorPtr>{makeRowVector(
                {"k", "name"},
                {makeFlatVector<int64_t>({1}),
                 makeFlatVector<StringView>({"one"})})}),
        lookupSource(path, lookupType),
        outputType);
  }

  static RowTypePtr probeType() {
    return ROW({"k", "name"}, {BIGINT(), VARCHAR()});
  }

  static RowTypePtr lookupType() {
    return ROW({"key", "v"}, {BIGINT(), BIGINT()});
  }

  static RowTypePtr outputType() {
    return ROW({"k", "name", "v"}, {BIGINT(), VARCHAR(), BIGINT()});
  }

  std::shared_ptr<exec::Driver> driver_;
  std::unique_ptr<exec::DriverCtx> driverCtx_;
  std::shared_ptr<exec::Task> task_;
  std::shared_ptr<folly::CPUThreadPoolExecutor> executor_;
};

// The inner join output through the generic shell: the probe columns and the
// lookup column in the declared output order, one output row per match, in
// input order, with the misses and the null key dropped. The record is
// append-only: a lookup join emits no retractions. The probe columns come out
// as dictionary vectors over the input batch, so the rows are read decoded.
TEST_F(LookupJoinOperatorTest, innerJoinThroughGenericStatefulOperator) {
  const auto path = writeTempCsv("side_join.csv", "1,10\n2,20\n1,11\n3,30\n");
  auto capture = std::make_unique<CaptureTarget>(driverCtx_.get());
  auto* capturePtr = capture.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(capture));
  StatefulOperator joinOp(
      std::make_unique<exec::IndexLookupJoin>(
          0, driverCtx_.get(), joinNode(path, lookupType(), outputType())),
      std::move(targets));
  joinOp.initialize();
  joinOp.addInput(std::make_shared<StreamRecord>(
      "values",
      makeRowVector(
          {"k", "name"},
          {makeNullableFlatVector<int64_t>({2, std::nullopt, 7, 1, 2}),
           makeNullableFlatVector<std::string>(
               {"two", std::nullopt, "seven", "one", "two-again"})})));
  joinOp.advance();
  joinOp.finish();

  const auto& inputs = capturePtr->inputs();
  ASSERT_EQ(1, inputs.size());
  ASSERT_TRUE(inputs[0]->isRecord());
  const auto record = std::static_pointer_cast<StreamRecord>(inputs[0]);
  EXPECT_TRUE(record->appendOnly());
  const auto& output = record->record();
  ASSERT_EQ(4, output->size());
  EXPECT_EQ(outputType()->names(), asRowType(output->type())->names());
  DecodedVector keys(*output->childAt(0));
  DecodedVector names(*output->childAt(1));
  DecodedVector values(*output->childAt(2));
  for (auto i = 0; i < output->size(); ++i) {
    ASSERT_FALSE(keys.isNullAt(i));
    ASSERT_FALSE(names.isNullAt(i));
    ASSERT_FALSE(values.isNullAt(i));
  }
  // input 0 (k=2): its one match; input 1 (null) and input 2 (k=7): dropped;
  // input 3 (k=1): its two matches in file order; input 4 (k=2 again): the
  // same match as input 0, paired with its own probe columns.
  EXPECT_EQ(2, keys.valueAt<int64_t>(0));
  EXPECT_EQ("two", names.valueAt<StringView>(0).getString());
  EXPECT_EQ(20, values.valueAt<int64_t>(0));
  EXPECT_EQ(1, keys.valueAt<int64_t>(1));
  EXPECT_EQ("one", names.valueAt<StringView>(1).getString());
  EXPECT_EQ(10, values.valueAt<int64_t>(1));
  EXPECT_EQ(1, keys.valueAt<int64_t>(2));
  EXPECT_EQ("one", names.valueAt<StringView>(2).getString());
  EXPECT_EQ(11, values.valueAt<int64_t>(2));
  EXPECT_EQ(2, keys.valueAt<int64_t>(3));
  EXPECT_EQ("two-again", names.valueAt<StringView>(3).getString());
  EXPECT_EQ(20, values.valueAt<int64_t>(3));
}

// The generic shell fed one probe row at a time, the way gluten-flink does
// (one Flink record per batch, the shell advanced after each): every batch is
// driven to completion before the next one is fed, so the operator never sees
// a new input while it still holds the previous batch.
TEST_F(LookupJoinOperatorTest, innerJoinSingleRowBatchesThroughGenericShell) {
  const auto path = writeTempCsv("side_batches.csv", "1,10\n2,20\n1,11\n");
  auto capture = std::make_unique<CaptureTarget>(driverCtx_.get());
  auto* capturePtr = capture.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(capture));
  StatefulOperator joinOp(
      std::make_unique<exec::IndexLookupJoin>(
          0, driverCtx_.get(), joinNode(path, lookupType(), outputType())),
      std::move(targets));
  joinOp.initialize();
  // Keys 1, 3, 2 and 1 again: two matches, a miss, one match, two matches.
  for (const auto key : {1, 3, 2, 1}) {
    joinOp.addInput(std::make_shared<StreamRecord>(
        "values",
        makeRowVector(
            {"k", "name"},
            {makeFlatVector<int64_t>(std::vector<int64_t>{key}),
             makeFlatVector<std::string>(
                 std::vector<std::string>{fmt::format("key-{}", key)})})));
    joinOp.advance();
  }
  joinOp.finish();

  const auto& inputs = capturePtr->inputs();
  std::vector<int64_t> keys;
  std::vector<int64_t> values;
  std::vector<vector_size_t> rowsPerRecord;
  for (const auto& input : inputs) {
    ASSERT_TRUE(input->isRecord());
    const auto& output =
        std::static_pointer_cast<StreamRecord>(input)->record();
    rowsPerRecord.push_back(output->size());
    DecodedVector keyVector(*output->childAt(0));
    DecodedVector valueVector(*output->childAt(2));
    for (auto i = 0; i < output->size(); ++i) {
      keys.push_back(keyVector.valueAt<int64_t>(i));
      values.push_back(valueVector.valueAt<int64_t>(i));
    }
  }
  // One record per batch with matches: two rows, one row, two rows; the miss
  // produces none.
  EXPECT_EQ((std::vector<vector_size_t>{2, 1, 2}), rowsPerRecord);
  EXPECT_EQ((std::vector<int64_t>{1, 1, 2, 1, 1}), keys);
  EXPECT_EQ((std::vector<int64_t>{10, 11, 20, 10, 11}), values);
}

TEST_F(LookupJoinOperatorTest, otherOperatorsAdvanceOneBatchAtATime) {
  class TwoBatches : public CaptureTarget::CaptureSpy {
   public:
    TwoBatches(exec::DriverCtx* ctx, RowVectorPtr row)
        : CaptureSpy(ctx, "two_batches"), row_(std::move(row)) {}

    RowVectorPtr getOutput() override {
      return remaining_-- > 0 ? row_ : nullptr;
    }

   private:
    RowVectorPtr row_;
    int remaining_{2};
  };
  auto capture = std::make_unique<CaptureTarget>(driverCtx_.get());
  auto* output = capture.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(capture));
  StatefulOperator op(
      std::make_unique<TwoBatches>(
          driverCtx_.get(), makeRowVector({makeFlatVector<int64_t>({1, 2})})),
      std::move(targets));
  op.initialize();
  op.advance();
  EXPECT_EQ(output->inputs().size(), 1);
  op.advance();
  EXPECT_EQ(output->inputs().size(), 2);
}

// The final probe has no successor to drive pending output. Check the
// complete fan-out before finish() can hide a missing advance().
TEST_F(LookupJoinOperatorTest, finalProbeEmitsEveryBatchBeforeFinish) {
  constexpr int64_t kMatches = 10001;
  std::string csv;
  for (int64_t i = 0; i < kMatches; ++i) {
    csv += fmt::format("1,{}\n", i);
  }
  const auto path = writeTempCsv("side_fanout.csv", csv);
  auto capture = std::make_unique<CaptureTarget>(driverCtx_.get());
  auto* capturePtr = capture.get();
  std::vector<StatefulOperatorPtr> targets;
  targets.push_back(std::move(capture));
  StatefulOperator joinOp(
      std::make_unique<exec::IndexLookupJoin>(
          0, driverCtx_.get(), joinNode(path, lookupType(), outputType())),
      std::move(targets));
  joinOp.initialize();
  joinOp.addInput(std::make_shared<StreamRecord>(
      "values",
      makeRowVector(
          {"k", "name"},
          {makeFlatVector<int64_t>(std::vector<int64_t>{1}),
           makeFlatVector<std::string>({"key"})})));
  joinOp.advance();

  const auto& inputs = capturePtr->inputs();
  EXPECT_GT(inputs.size(), 1);
  int64_t expected = 0;
  for (const auto& input : inputs) {
    const auto& output =
        std::static_pointer_cast<StreamRecord>(input)->record();
    DecodedVector values(*output->childAt(2));
    for (vector_size_t i = 0; i < output->size(); ++i) {
      ASSERT_EQ(values.valueAt<int64_t>(i), expected++);
    }
  }
  EXPECT_EQ(expected, kMatches);
  const auto batches = inputs.size();
  joinOp.finish();
  EXPECT_EQ(inputs.size(), batches);
}

// The plan-side serde of the lookup join: an IndexLookupJoinNode over a lookup
// TableScanNode round-trips through the plan registry, keeping the join type,
// the keys, the lookup handle and the output type; the StatefulPlanNode wrapper
// round-trips under its own registry name.
TEST_F(LookupJoinOperatorTest, planNodeSerdeRoundTrip) {
  const auto path = writeTempCsv("side_serde.csv", "1,10\n");
  StatefulPlanNode plan(joinNode(path, lookupType(), outputType()), {});

  const auto restored = std::static_pointer_cast<const StatefulPlanNode>(
      ISerializable::deserialize<core::PlanNode>(plan.serialize(), pool()));
  ASSERT_NE(restored, nullptr);
  const auto restoredJoin =
      std::static_pointer_cast<const core::IndexLookupJoinNode>(
          restored->node());
  ASSERT_NE(restoredJoin, nullptr);
  EXPECT_EQ(core::JoinType::kInner, restoredJoin->joinType());
  ASSERT_EQ(1, restoredJoin->leftKeys().size());
  EXPECT_EQ("k", restoredJoin->leftKeys()[0]->name());
  EXPECT_EQ("key", restoredJoin->rightKeys()[0]->name());
  EXPECT_TRUE(restoredJoin->outputType()->equivalent(*outputType()));
  EXPECT_TRUE(restoredJoin->joinConditions().empty());
  const auto restoredHandle =
      std::static_pointer_cast<const LookupCsvTableHandle>(
          restoredJoin->lookupSource()->tableHandle());
  ASSERT_NE(restoredHandle, nullptr);
  EXPECT_EQ(path, restoredHandle->filePath());
  EXPECT_EQ("key", restoredHandle->keyColumn());
  EXPECT_FALSE(restoredHandle->hasHeader());
  EXPECT_TRUE(restoredHandle->tableType()->equivalent(*lookupType()));
  EXPECT_TRUE(restoredHandle->supportsIndexLookup());
  const auto& assignments = restoredJoin->lookupSource()->assignments();
  ASSERT_EQ(2, assignments.size());
  EXPECT_EQ("v", assignments.at("v")->name());
}

} // namespace
} // namespace facebook::velox::stateful::test
