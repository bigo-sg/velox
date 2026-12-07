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
#include "velox/experimental/stateful/rank/DeduplicateRankerBase.h"

#include <cstdint>
#include <memory>
#include <string_view>
#include <vector>

#include "velox/experimental/stateful/RowKind.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::stateful {
namespace {

/// A deduplicate state value is a pointer to a row of the operator's row
/// container. Such a pointer has no meaning outside this process, so a
/// checkpoint cannot carry it: snapshot and restore fail instead.
class RowPtrSerializer : public TypeSerializer<char*> {
 public:
  std::string schemaId() const override {
    return "deduplicate-row-pointer:v1";
  }

  std::string serialize(char* const& /*row*/) override {
    VELOX_FAIL(
        "Deduplicate state cannot be serialized: checkpoint and restore "
        "are not supported");
  }

  char* deserialize(std::string_view /*bytes*/) override {
    VELOX_FAIL(
        "Deduplicate state cannot be deserialized: checkpoint and restore "
        "are not supported");
  }
};

} // namespace

DeduplicateRankerBase::DeduplicateRankerBase(
    int32_t operatorId,
    exec::DriverCtx* driverCtx,
    const std::shared_ptr<const core::PlanNode>& dedupNode,
    int64_t minRetentionTime,
    int rowtimeIndex,
    bool generateUpdateBefore,
    bool generateInsert,
    bool keepLastRow)
    : exec::Operator(
          driverCtx,
          dedupNode->outputType(),
          operatorId,
          dedupNode->id(),
          "DeduplicateRanker"),
      outputType_(dedupNode->outputType()),
      minRetentionTime_(minRetentionTime),
      rowtimeIndex_(rowtimeIndex),
      generateUpdateBefore_(generateUpdateBefore),
      generateInsert_(generateInsert),
      keepLastRow_(keepLastRow) {}

void DeduplicateRankerBase::open(KeyedStateBackend* backend) {
  VELOX_CHECK_NOT_NULL(backend, "Deduplicate requires a keyed state backend");
  // TODO: support TTL (state retention time).
  rows_ = std::make_shared<exec::RowContainer>(outputType_->children(), pool());
  ValueStateDescriptor<char*> stateDesc(
      "deduplicate-state", std::make_shared<RowPtrSerializer>());
  state_ = backend->getOrCreateValueState<VoidNamespace, char*>(stateDesc);
}

void DeduplicateRankerBase::checkBatchType(const TypePtr& batchType) {
  VELOX_CHECK(
      outputType_->equivalent(*asRowType(batchType)),
      "Deduplicate batch type {} does not match the operator row type {}",
      batchType->toString(),
      outputType_->toString());
}

StreamRecordPtr DeduplicateRankerBase::processBatch(
    const folly::Range<const StateKeyHandle*>& distinctKeys,
    folly::Range<const vector_size_t*> rowToGroup,
    const RowVectorPtr& input) {
  checkBatchType(input->type());
  decodeInputBatch(input);

  // Within the batch, keep one row per key: kept[d] is the input row kept
  // for distinctKeys()[d].
  std::vector<vector_size_t> kept(distinctKeys.size(), -1);
  for (vector_size_t row = 0; row < input->size(); ++row) {
    const auto d = rowToGroup[row];
    if (kept[d] < 0 || replaces(kept[d], row)) {
      kept[d] = row;
    }
  }

  // A kept row that replaces the row its key keeps in state is stored in the
  // row container, emitted and made the row the key keeps.
  const auto& ns = VoidNamespace::instance();
  std::vector<EmitRow> emissions;
  std::vector<char*> replacedRows;
  for (size_t d = 0; d < distinctKeys.size(); ++d) {
    char* oldRow = state_->value(distinctKeys[d], ns).value_or(nullptr);
    if (oldRow != nullptr && !replacesStored(oldRow, kept[d])) {
      continue;
    }
    char* newRow = storeInputRow(kept[d]);
    if (oldRow == nullptr) {
      emissions.push_back(
          {newRow,
           (generateUpdateBefore_ || generateInsert_) ? RowKind::INSERT
                                                      : RowKind::UPDATE_AFTER});
    } else {
      if (generateUpdateBefore_) {
        emissions.push_back({oldRow, RowKind::UPDATE_BEFORE});
      }
      emissions.push_back({newRow, RowKind::UPDATE_AFTER});
      replacedRows.push_back(oldRow);
    }
    state_->update(distinctKeys[d], ns, newRow);
  }

  StreamRecordPtr output;
  if (!emissions.empty()) {
    output = std::make_shared<StreamRecord>(
        planNodeId(),
        buildEmitRowVector(emissions),
        buildEmitRowKinds(emissions));
  }
  // A replaced row may back an emitted -U row, so it is erased only now that
  // the changelog has been materialized.
  if (!replacedRows.empty()) {
    rows_->eraseRows(
        folly::Range<char**>(replacedRows.data(), replacedRows.size()));
  }
  // Do not keep this batch's vectors alive until the next batch.
  decodedInput_.clear();
  return output;
}

void DeduplicateRankerBase::decodeInputBatch(const RowVectorPtr& input) {
  decodedInput_.clear();
  decodedInput_.reserve(input->childrenSize());
  for (const auto& child : input->children()) {
    decodedInput_.emplace_back(*child);
  }
}

char* DeduplicateRankerBase::storeInputRow(vector_size_t inputRow) {
  char* row = rows_->newRow();
  for (column_index_t column = 0; column < outputType_->size(); ++column) {
    rows_->store(decodedInput_[column], inputRow, row, column);
  }
  return row;
}

RowVectorPtr DeduplicateRankerBase::buildEmitRowVector(
    const std::vector<EmitRow>& emissions) {
  // Every column is extracted into a fresh output vector, so nothing in the
  // output points back into the row container afterwards.
  const auto numRows = static_cast<vector_size_t>(emissions.size());
  std::vector<const char*> rows;
  rows.reserve(emissions.size());
  for (const auto& emission : emissions) {
    rows.push_back(emission.row);
  }
  std::vector<VectorPtr> children;
  children.reserve(outputType_->size());
  for (column_index_t column = 0; column < outputType_->size(); ++column) {
    auto child =
        BaseVector::create(outputType_->childAt(column), numRows, pool());
    rows_->extractColumn(rows.data(), numRows, column, child);
    children.push_back(std::move(child));
  }
  return std::make_shared<RowVector>(
      pool(), outputType_, nullptr, numRows, std::move(children));
}

SimpleVectorPtr<int8_t> DeduplicateRankerBase::buildEmitRowKinds(
    const std::vector<EmitRow>& emissions) {
  const auto numRows = static_cast<vector_size_t>(emissions.size());
  auto kinds =
      BaseVector::create<FlatVector<int8_t>>(TINYINT(), numRows, pool());
  for (vector_size_t i = 0; i < numRows; ++i) {
    kinds->set(i, static_cast<int8_t>(emissions[i].kind));
  }
  return kinds;
}

void DeduplicateRankerBase::close() {
  exec::Operator::close();
  // StreamDeduplicateOperator::close() closes the keyed backend before this
  // runs, and a closed backend must not be touched: only drop the handles.
  state_.reset();
  rows_.reset();
}

} // namespace facebook::velox::stateful
