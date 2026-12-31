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
#include "velox/experimental/stateful/lookup/LookupCsvIndexSource.h"

#include <charconv>
#include <filesystem>
#include <fstream>

#include "velox/vector/DecodedVector.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::stateful {

namespace {

// Drops the carriage return of a CRLF line ending.
std::string_view withoutCarriageReturn(std::string_view record) {
  if (!record.empty() && record.back() == '\r') {
    record.remove_suffix(1);
  }
  return record;
}

// Splits the file content into records. A line break ends a record only
// outside quotes: a quoted field may span lines, and the line breaks inside
// it are part of the value. The trailing '\r' of a CRLF ending is dropped
// from every record, including the last one when the file does not end with
// a line break.
std::vector<std::string_view> splitRecords(std::string_view content) {
  std::vector<std::string_view> records;
  bool inQuotes = false;
  size_t start = 0;
  for (size_t i = 0; i < content.size(); ++i) {
    const char c = content[i];
    if (inQuotes) {
      if (c == '"') {
        if (i + 1 < content.size() && content[i + 1] == '"') {
          ++i;
        } else {
          inQuotes = false;
        }
      }
    } else if (c == '"') {
      inQuotes = true;
    } else if (c == '\n') {
      records.push_back(
          withoutCarriageReturn(content.substr(start, i - start)));
      start = i + 1;
    }
  }
  VELOX_USER_CHECK(!inQuotes, "Unterminated quoted field in CSV lookup table");
  if (start < content.size()) {
    records.push_back(withoutCarriageReturn(content.substr(start)));
  }
  return records;
}

// Splits one CSV record into fields. Fields may be quoted with double
// quotes; a doubled quote inside a quoted field is a literal quote, and a
// line break inside a quoted field is part of the value.
std::vector<std::string> parseCsvLine(std::string_view line) {
  std::vector<std::string> fields;
  std::string field;
  bool inQuotes = false;
  for (size_t i = 0; i < line.size(); ++i) {
    const char c = line[i];
    if (inQuotes) {
      if (c == '"') {
        if (i + 1 < line.size() && line[i + 1] == '"') {
          field.push_back('"');
          ++i;
        } else {
          inQuotes = false;
        }
      } else {
        field.push_back(c);
      }
    } else if (c == '"') {
      inQuotes = true;
    } else if (c == ',') {
      fields.push_back(std::move(field));
      field.clear();
    } else {
      field.push_back(c);
    }
  }
  VELOX_USER_CHECK(
      !inQuotes,
      "Unterminated quoted field in CSV lookup table line: {}",
      line);
  fields.push_back(std::move(field));
  return fields;
}

// Parses a non-VARCHAR CSV field; an empty field is a null, as in Flink's CSV
// format. VARCHAR is handled separately because an empty VARCHAR is an empty
// string, not a null.
template <typename T>
std::optional<T> parseField(const TypePtr& type, const std::string& field) {
  if (field.empty()) {
    return std::nullopt;
  }
  T value{};
  const char* begin = field.data();
  const char* end = begin + field.size();
  std::from_chars_result result;
  if constexpr (std::is_same_v<T, double>) {
    // from_chars has no floating-point support on all toolchains; strtod is
    // fine for the bounded side input.
    char* parseEnd = nullptr;
    value = std::strtod(begin, &parseEnd);
    result = {
        parseEnd, parseEnd == end ? std::errc{} : std::errc::invalid_argument};
  } else {
    result = std::from_chars(begin, end, value);
  }
  VELOX_USER_CHECK(
      result.ec == std::errc{} && result.ptr == end,
      "Cannot parse CSV lookup table field '{}' as {}",
      field,
      type->toString());
  return value;
}

// Builds the flat vector of one table column from the parsed CSV rows.
VectorPtr buildColumnVector(
    const TypePtr& type,
    const std::vector<std::vector<std::string>>& rows,
    size_t columnIdx,
    memory::MemoryPool* pool) {
  const auto size = static_cast<vector_size_t>(rows.size());
  switch (type->kind()) {
    case TypeKind::BIGINT: {
      auto vector = BaseVector::create<FlatVector<int64_t>>(type, size, pool);
      for (vector_size_t i = 0; i < size; ++i) {
        const auto value = parseField<int64_t>(type, rows[i][columnIdx]);
        if (value.has_value()) {
          vector->set(i, value.value());
        } else {
          vector->setNull(i, true);
        }
      }
      return vector;
    }
    case TypeKind::INTEGER: {
      auto vector = BaseVector::create<FlatVector<int32_t>>(type, size, pool);
      for (vector_size_t i = 0; i < size; ++i) {
        const auto value = parseField<int32_t>(type, rows[i][columnIdx]);
        if (value.has_value()) {
          vector->set(i, value.value());
        } else {
          vector->setNull(i, true);
        }
      }
      return vector;
    }
    case TypeKind::DOUBLE: {
      auto vector = BaseVector::create<FlatVector<double>>(type, size, pool);
      for (vector_size_t i = 0; i < size; ++i) {
        const auto value = parseField<double>(type, rows[i][columnIdx]);
        if (value.has_value()) {
          vector->set(i, value.value());
        } else {
          vector->setNull(i, true);
        }
      }
      return vector;
    }
    case TypeKind::VARCHAR: {
      auto vector =
          BaseVector::create<FlatVector<StringView>>(type, size, pool);
      for (vector_size_t i = 0; i < size; ++i) {
        const auto& field = rows[i][columnIdx];
        // The field strings stay alive in the parsed rows until the values are
        // copied into the row container.
        vector->set(i, StringView(field.data(), field.size()));
      }
      return vector;
    }
    default:
      VELOX_USER_FAIL(
          "The CSV lookup table does not support column type {} in this version; "
          "supported: BIGINT, INTEGER, DOUBLE, VARCHAR",
          type->toString());
  }
}

bool isSupportedColumnType(const TypeKind kind) {
  switch (kind) {
    case TypeKind::BIGINT:
    case TypeKind::INTEGER:
    case TypeKind::DOUBLE:
    case TypeKind::VARCHAR:
      return true;
    default:
      return false;
  }
}

} // namespace

LookupCsvIndexSource::LookupCsvIndexSource(
    const RowTypePtr& inputType,
    size_t numJoinKeys,
    const std::vector<std::shared_ptr<core::IndexLookupCondition>>&
        joinConditions,
    const RowTypePtr& outputType,
    const std::shared_ptr<connector::ConnectorTableHandle>& tableHandle,
    const std::unordered_map<
        std::string,
        std::shared_ptr<connector::ColumnHandle>>& columnHandles,
    connector::ConnectorQueryCtx* connectorQueryCtx)
    : pool_(connectorQueryCtx->memoryPool()),
      filePath_(
          std::static_pointer_cast<const LookupCsvTableHandle>(tableHandle)
              ->filePath()),
      tableType_(
          std::static_pointer_cast<const LookupCsvTableHandle>(tableHandle)
              ->tableType()),
      keyColumnName_(
          std::static_pointer_cast<const LookupCsvTableHandle>(tableHandle)
              ->keyColumn()),
      hasHeader_(
          std::static_pointer_cast<const LookupCsvTableHandle>(tableHandle)
              ->hasHeader()),
      outputType_(outputType) {
  VELOX_USER_CHECK_EQ(
      numJoinKeys,
      1,
      "The CSV lookup table serves exactly one equality key in this version, got {}",
      numJoinKeys);
  VELOX_USER_CHECK(
      joinConditions.empty(),
      "The CSV lookup table does not support extra IN/BETWEEN lookup conditions in this version");
  const auto keyKind = tableType_->findChild(keyColumnName_)->kind();
  VELOX_USER_CHECK(
      keyKind == TypeKind::BIGINT || keyKind == TypeKind::INTEGER,
      "The CSV lookup table does not support key column type {} in this version; "
      "supported: BIGINT, INTEGER",
      tableType_->findChild(keyColumnName_)->toString());
  for (const auto& child : tableType_->children()) {
    VELOX_USER_CHECK(
        isSupportedColumnType(child->kind()),
        "The CSV lookup table does not support column type {} in this version; "
        "supported: BIGINT, INTEGER, DOUBLE, VARCHAR",
        child->toString());
  }
  resolveColumns(inputType, outputType, columnHandles);
  load();
}

namespace {

// Resolves a lookup scan column name to its table column: the column handle
// carries the table column name, which differs from the scan name when the
// planner renamed the scan column to keep the join output names unique.
const std::string& tableColumnOf(
    const std::unordered_map<
        std::string,
        std::shared_ptr<connector::ColumnHandle>>& columnHandles,
    const std::string& scanColumnName) {
  auto it = columnHandles.find(scanColumnName);
  if (it == columnHandles.end()) {
    return scanColumnName;
  }
  auto columnHandle =
      std::dynamic_pointer_cast<const LookupCsvColumnHandle>(it->second);
  VELOX_USER_CHECK_NOT_NULL(
      columnHandle,
      "LookupCsvIndexSource expects a LookupCsvColumnHandle for column {}",
      scanColumnName);
  return columnHandle->name();
}

} // namespace

void LookupCsvIndexSource::resolveColumns(
    const RowTypePtr& inputType,
    const RowTypePtr& outputType,
    const std::unordered_map<
        std::string,
        std::shared_ptr<connector::ColumnHandle>>& columnHandles) {
  // The operator names the lookup input columns after the lookup scan key
  // columns; the single lookup input column is the key, and its handle names
  // the table column the file is indexed by.
  VELOX_USER_CHECK_EQ(inputType->size(), 1);
  const auto& probeKeyName = tableColumnOf(columnHandles, inputType->nameOf(0));
  VELOX_USER_CHECK(
      probeKeyName == keyColumnName_,
      "The CSV lookup table is keyed on column {} but the lookup probes column {}",
      keyColumnName_,
      probeKeyName);
  const auto keyType = tableType_->findChild(keyColumnName_);
  VELOX_USER_CHECK(
      keyType->equivalent(*inputType->childAt(0)),
      "The CSV lookup table key column {} has type {} but the lookup probes {}",
      keyColumnName_,
      keyType->toString(),
      inputType->childAt(0)->toString());
  keyChannel_ = tableType_->getChildIdx(keyColumnName_);

  // Every output column is a table column, resolved the same way.
  outputChannels_.reserve(outputType->size());
  for (const auto& outputName : outputType->names()) {
    const auto& tableColumnName = tableColumnOf(columnHandles, outputName);
    VELOX_USER_CHECK(
        tableType_->containsChild(tableColumnName),
        "CSV lookup table {} has no column {}",
        filePath_,
        tableColumnName);
    VELOX_USER_CHECK(
        tableType_->findChild(tableColumnName)
            ->equivalent(*outputType_->findChild(outputName)),
        "CSV lookup table column {} has type {} but the lookup output declares {}",
        tableColumnName,
        tableType_->findChild(tableColumnName)->toString(),
        outputType_->findChild(outputName)->toString());
    outputChannels_.push_back(tableType_->getChildIdx(tableColumnName));
  }
}

void LookupCsvIndexSource::load() {
  // The size is taken before the read: a short read (an I/O error past the
  // open) or a file that changed while being read must not be served as a
  // complete table.
  std::ifstream file(filePath_, std::ios::binary);
  VELOX_USER_CHECK(
      file.good(), "Cannot open CSV lookup table file {}", filePath_);
  std::error_code sizeError;
  const auto expectedSize = std::filesystem::file_size(filePath_, sizeError);
  VELOX_USER_CHECK(
      !sizeError,
      "Cannot size CSV lookup table file {}: {}",
      filePath_,
      sizeError.message());
  std::string content(
      (std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
  VELOX_USER_CHECK(
      !file.bad() && content.size() == expectedSize,
      "Cannot read CSV lookup table file {}: read {} of {} bytes",
      filePath_,
      content.size(),
      expectedSize);

  // Parse the records into fields; a header record is skipped when the
  // handle says the file has one.
  std::vector<std::vector<std::string>> rows;
  const auto records = splitRecords(content);
  bool headerPending = hasHeader_;
  for (const auto record : records) {
    if (record.empty()) {
      continue;
    }
    if (headerPending) {
      headerPending = false;
      continue;
    }
    rows.push_back(parseCsvLine(record));
    VELOX_USER_CHECK_EQ(
        rows.back().size(),
        tableType_->size(),
        "CSV lookup table {} line has {} fields, the table declares {}",
        filePath_,
        rows.back().size(),
        tableType_->size());
  }

  // Materialize the columns, then copy the rows into the container.
  const auto columnTypes = tableType_->children();
  std::vector<VectorPtr> vectors;
  vectors.reserve(columnTypes.size());
  std::vector<DecodedVector> decodedVectors;
  columnHasNulls_.assign(columnTypes.size(), false);
  for (size_t col = 0; col < columnTypes.size(); ++col) {
    vectors.push_back(buildColumnVector(columnTypes[col], rows, col, pool_));
    for (vector_size_t i = 0; i < vectors.back()->size(); ++i) {
      if (vectors.back()->isNullAt(i)) {
        columnHasNulls_[col] = true;
      }
    }
    decodedVectors.emplace_back(*vectors.back());
  }
  rows_ = std::make_unique<exec::RowContainer>(columnTypes, pool_);
  std::vector<char*> newRows(rows.size());
  for (size_t row = 0; row < rows.size(); ++row) {
    newRows[row] = rows_->newRow();
  }
  for (size_t col = 0; col < columnTypes.size(); ++col) {
    rows_->store(
        decodedVectors[col],
        folly::Range<char**>(newRows.data(), newRows.size()),
        col);
  }
  rowPtrs_.assign(newRows.begin(), newRows.end());
  numRows_ = rows.size();

  // Index the key column in file order. A null key in the table is left out
  // of the index: SQL null equality never holds, so it can never match.
  const auto& keyVector = vectors[keyChannel_];
  DecodedVector keyDecoded(*keyVector);
  const bool keyIsBigInt = columnTypes[keyChannel_]->kind() == TypeKind::BIGINT;
  for (vector_size_t row = 0; row < keyVector->size(); ++row) {
    if (keyDecoded.isNullAt(row)) {
      continue;
    }
    const int64_t key = keyIsBigInt
        ? keyDecoded.valueAt<int64_t>(row)
        : static_cast<int64_t>(keyDecoded.valueAt<int32_t>(row));
    index_[key].push_back(static_cast<uint32_t>(row));
  }
}

std::shared_ptr<connector::IndexSource::LookupResultIterator>
LookupCsvIndexSource::lookup(const LookupRequest& request) {
  return std::make_shared<Iterator>(shared_from_this(), request.input);
}

LookupCsvIndexSource::Iterator::Iterator(
    std::shared_ptr<LookupCsvIndexSource> source,
    RowVectorPtr input)
    : source_(std::move(source)),
      input_(std::move(input)),
      keys_(std::make_unique<DecodedVector>(*input_->childAt(0))),
      keyIsBigInt_(input_->childAt(0)->type()->kind() == TypeKind::BIGINT) {}

// Positions the iterator on a match of input row 'row' or a later one. A
// null key and a key without matches skip their input row. When the input is
// exhausted, 'nextInputRow_' is past its end and no row is open.
void LookupCsvIndexSource::Iterator::seekToMatch(vector_size_t row) {
  nextInputRow_ = row;
  nextHit_ = 0;
  rowOpen_ = false;
  while (nextInputRow_ < input_->size()) {
    if (keys_->isNullAt(nextInputRow_)) {
      ++nextInputRow_;
      continue;
    }
    const int64_t key = keyIsBigInt_
        ? keys_->valueAt<int64_t>(nextInputRow_)
        : static_cast<int64_t>(keys_->valueAt<int32_t>(nextInputRow_));
    hits_ = source_->index_.find(key);
    if (hits_ != source_->index_.end() && !hits_->second.empty()) {
      rowOpen_ = true;
      return;
    }
    ++nextInputRow_;
  }
}

std::optional<std::unique_ptr<connector::IndexSource::LookupResult>>
LookupCsvIndexSource::Iterator::next(
    vector_size_t size,
    velox::ContinueFuture& /*future*/) {
  // The matches are produced as they are walked, at most 'size' per call:
  // the hits of a probe batch are never materialized as a whole, so a
  // heavily duplicated key costs memory per output batch, not per probe
  // batch times matches. A probe row whose matches span two batches stays
  // open across the calls.
  if (!rowOpen_) {
    seekToMatch(nextInputRow_);
  }
  if (!rowOpen_) {
    return nullptr;
  }
  // A probe row may have many matches, so the batch holds up to 'size' hits
  // whatever the probe batch size is.
  BufferPtr inputHits =
      AlignedBuffer::allocate<vector_size_t>(size, source_->pool_);
  auto* rawInputHits = inputHits->asMutable<vector_size_t>();
  std::vector<const char*> rows;
  rows.reserve(size);
  while (rows.size() < static_cast<size_t>(size) && rowOpen_) {
    rawInputHits[rows.size()] = nextInputRow_;
    rows.push_back(source_->rowPtrs_[hits_->second[nextHit_]]);
    ++nextHit_;
    if (nextHit_ == hits_->second.size()) {
      rowOpen_ = false;
      seekToMatch(nextInputRow_ + 1);
    }
  }
  inputHits->setSize(rows.size() * sizeof(vector_size_t));
  const auto numOutputRows = static_cast<vector_size_t>(rows.size());
  auto output = BaseVector::create<RowVector>(
      source_->outputType_, numOutputRows, source_->pool_);
  for (vector_size_t col = 0; col < source_->outputType_->size(); ++col) {
    const auto tableChannel = source_->outputChannels_[col];
    VectorPtr child = BaseVector::create(
        source_->outputType_->childAt(col), numOutputRows, source_->pool_);
    exec::RowContainer::extractColumn(
        rows.data(),
        numOutputRows,
        source_->rows_->columnAt(tableChannel),
        source_->columnHasNulls_[tableChannel],
        /*resultOffset=*/0,
        child);
    output->childAt(col) = child;
  }
  return std::make_unique<LookupResult>(inputHits, output);
}

} // namespace facebook::velox::stateful
