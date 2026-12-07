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
/// checkpoint cannot carry it: snapshot and restore fail loud instead.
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
    RowTypePtr inputType,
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
      keepLastRow_(keepLastRow) {
  VELOX_CHECK_NOT_NULL(inputType, "Deduplicate input type must not be null");
}

void DeduplicateRankerBase::open(
    TypedKeyedStateBackend<RowContainerStateKey>* backend) {
  VELOX_CHECK_NOT_NULL(backend, "Deduplicate requires a keyed state backend");
  // TODO: support TTL (stateRetentionTime). State is currently permanent
  // (TTL off); TTL-based expiry needs timer wiring and is deferred.
  rows_ = std::make_shared<exec::RowContainer>(outputType_->children(), pool());
  ValueStateDescriptor<char*> stateDesc(
      "deduplicate-state", std::make_shared<RowPtrSerializer>());
  state_ = backend->getOrCreateValueState<VoidNamespace>(stateDesc);
}

void DeduplicateRankerBase::checkBatchType(const TypePtr& batchType) {
  VELOX_CHECK(
      outputType_->equivalent(*asRowType(batchType)),
      "Deduplicate batch type {} does not match the operator row type {}",
      batchType->toString(),
      outputType_->toString());
}

StreamRecordPtr DeduplicateRankerBase::processBatch(
    const folly::Range<const RowContainerStateKey*>& distinctKeys,
    const std::vector<int32_t>& rowToGroup,
    const RowVectorPtr& input) {
  VELOX_CHECK_EQ(rowToGroup.size(), input->size());
  checkBatchType(input->type());
  const auto& ns = VoidNamespace::instance();

  // One slot per distinct key, holding the row the key kept when the batch
  // started.
  std::vector<KeySlot> slots;
  slots.reserve(distinctKeys.size());
  for (const auto& key : distinctKeys) {
    slots.emplace_back(key, state_->value(key, ns));
  }

  decodeInputBatch(input);

  // Keep, per key, the input row the batch ends up retaining.
  for (vector_size_t i = 0; i < input->size(); ++i) {
    const auto group = rowToGroup[i];
    VELOX_CHECK_GE(group, 0, "Every input row must belong to a key group");
    VELOX_CHECK_LT(
        static_cast<size_t>(group),
        slots.size(),
        "Key group index out of range");
    auto& slot = slots[group];
    if (!isDuplicate(slot, i)) {
      slot.bestRow = i;
      slot.changed = true;
    }
  }

  // Store the row each changed key retains and plan its changelog rows. Both
  // the -U row (the row the key kept before) and the +U row are container
  // rows, so the emission reads them all from the row container.
  std::vector<EmitRow> emissions;
  std::vector<char*> replacedRows;
  for (auto& slot : slots) {
    if (!slot.changed) {
      continue;
    }
    char* newRow = storeInputRow(slot.bestRow);
    if (slot.stateRow == nullptr) {
      emissions.push_back(
          {newRow,
           (generateUpdateBefore_ || generateInsert_) ? RowKind::INSERT
                                                      : RowKind::UPDATE_AFTER});
    } else {
      if (generateUpdateBefore_) {
        emissions.push_back({slot.stateRow, RowKind::UPDATE_BEFORE});
      }
      emissions.push_back({newRow, RowKind::UPDATE_AFTER});
      replacedRows.push_back(slot.stateRow);
    }
    state_->update(slot.key, ns, newRow);
  }

  StreamRecordPtr output;
  if (!emissions.empty()) {
    output = std::make_shared<StreamRecord>(
        planNodeId(),
        buildEmitRowVector(emissions),
        buildEmitRowKinds(emissions));
  }
  // The replaced rows may only go once the changelog has been materialized:
  // an emitted row is a pointer into the row container.
  if (!replacedRows.empty()) {
    rows_->eraseRows(
        folly::Range<char**>(replacedRows.data(), replacedRows.size()));
  }
  // Drop the references to this batch's vectors: the next batch decodes its
  // own, and holding on would keep this batch alive until then.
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
  if (state_) {
    state_->clear();
    state_.reset();
  }
  rows_.reset();
}

} // namespace facebook::velox::stateful
