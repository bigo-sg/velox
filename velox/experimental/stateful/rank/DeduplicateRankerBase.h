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
#include <memory>
#include <utility>
#include <vector>

#include <folly/Range.h>

#include "velox/exec/Operator.h"
#include "velox/exec/RowContainer.h"
#include "velox/experimental/stateful/RowKind.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/KeyedStateBackend.h"
#include "velox/experimental/stateful/state/StateKeyHandle.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::stateful {

/// Deduplicate state machine: runs the batch pipeline, the state lookup and
/// the changelog emission; a subclass only supplies the rule that decides
/// which row a key keeps. Every row the operator works with, kept in state or
/// emitted, is a row of one row container.
class DeduplicateRankerBase : public exec::Operator {
 public:
  DeduplicateRankerBase(
      int32_t operatorId,
      exec::DriverCtx* driverCtx,
      const std::shared_ptr<const core::PlanNode>& dedupNode,
      int64_t minRetentionTime,
      int rowtimeIndex,
      bool generateUpdateBefore,
      bool generateInsert,
      bool keepLastRow);

  bool needsInput() const override {
    return false;
  }

  void addInput(RowVectorPtr input) override {
    // No-op: input is driven by StreamDeduplicateOperator.
  }

  RowVectorPtr getOutput() override {
    return nullptr;
  }

  exec::BlockingReason isBlocked(ContinueFuture* /*future*/) override {
    return exec::BlockingReason::kNotBlocked;
  }

  bool isFinished() override {
    return false;
  }

  void close() override;

  /// Registers the value state with the operator-owned keyed backend. Must
  /// run during initializeStateBackend, before any checkpoint restore.
  void open(KeyedStateBackend* backend);

  /// Runs the state machine over one input batch and returns its changelog
  /// record, or nullptr when the batch changes nothing. 'rowToGroup' maps
  /// every input row to its index in 'distinctKeys'.
  StreamRecordPtr processBatch(
      const folly::Range<const StateKeyHandle*>& distinctKeys,
      folly::Range<const vector_size_t*> rowToGroup,
      const RowVectorPtr& input);

  /// The number of rows kept in the row container.
  int64_t numRowsKept() const {
    return rows_->numRows();
  }

 protected:
  /// One changelog row to emit: a row of the operator's row container, with
  /// its row kind.
  struct EmitRow {
    char* row;
    RowKind kind;
  };

  /// Whether input row 'row' replaces input row 'retained' of the same
  /// batch.
  virtual bool replaces(vector_size_t retained, vector_size_t row) = 0;

  /// Whether input row 'row' replaces 'storedRow', the row the key keeps in
  /// the row container.
  virtual bool replacesStored(char* storedRow, vector_size_t row) = 0;

  /// Decodes every column of 'input' once; the duplicate check and the row
  /// stores read through these.
  void decodeInputBatch(const RowVectorPtr& input);

  /// Copies every column of input row 'inputRow' into a new container row.
  char* storeInputRow(vector_size_t inputRow);

  /// The data and the row kinds of one changelog record.
  RowVectorPtr buildEmitRowVector(const std::vector<EmitRow>& emissions);

  SimpleVectorPtr<int8_t> buildEmitRowKinds(
      const std::vector<EmitRow>& emissions);

  /// Checks that the batch type is the operator's row type.
  void checkBatchType(const TypePtr& batchType);

  /// The input batch, decoded column by column.
  std::vector<DecodedVector> decodedInput_;
  /// The state values: for every key, the row it keeps.
  std::shared_ptr<TypedValueState<VoidNamespace, char*>> state_;
  /// The rows the keys keep, one container row per key.
  std::shared_ptr<exec::RowContainer> rows_;
  RowTypePtr outputType_;
  int64_t minRetentionTime_;
  int rowtimeIndex_;
  bool generateUpdateBefore_;
  bool generateInsert_;
  bool keepLastRow_;
};

} // namespace facebook::velox::stateful
