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
#include "velox/experimental/stateful/state/StateKey.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::stateful {

/// Deduplicate state machine. The batch pipeline, state lookup, the row
/// stores and the changelog emission live here; a subclass only supplies the
/// duplicate check of its time semantics. Every row the operator works
/// with - the rows kept in state and the rows it emits - is a row of one
/// row container. Within one batch a key emits at most one change: -U for
/// the row kept in state when the batch started and +U for the row the
/// batch ends up keeping (a new key emits a single +I).
class DeduplicateRankerBase : public exec::Operator {
 public:
  DeduplicateRankerBase(
      int32_t operatorId,
      exec::DriverCtx* driverCtx,
      const std::shared_ptr<const core::PlanNode>& dedupNode,
      RowTypePtr inputType,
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
  void open(TypedKeyedStateBackend<RowContainerStateKey>* backend);

  /// Runs the state machine over one input batch and returns its changelog
  /// record, or nullptr when the batch changes nothing.
  StreamRecordPtr processBatch(
      const folly::Range<const RowContainerStateKey*>& distinctKeys,
      const std::vector<int32_t>& rowToGroup,
      const RowVectorPtr& input);

 protected:
  /// One changelog row to emit: a row of the operator's row container, with
  /// its row kind.
  struct EmitRow {
    const char* row;
    RowKind kind;
  };

  /// One key of the current batch. stateRow is the row the key kept when the
  /// batch started (nullptr for a new key); bestRow is the input row the key
  /// retains so far, -1 if it has kept none.
  struct KeySlot {
    KeySlot(RowContainerStateKey key, char* stateRow)
        : key(std::move(key)), stateRow(stateRow) {}

    RowContainerStateKey key;
    char* stateRow{nullptr};
    vector_size_t bestRow{-1};
    bool changed{false};
  };

  /// Decodes every column of 'input' once; the duplicate check and the row
  /// stores read through these.
  void decodeInputBatch(const RowVectorPtr& input);

  /// Whether 'row' is a duplicate of the row 'slot' currently retains.
  virtual bool isDuplicate(const KeySlot& slot, vector_size_t row) = 0;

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
  std::shared_ptr<ValueState<RowContainerStateKey, VoidNamespace, char*>>
      state_;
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
