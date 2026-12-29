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
#include <string>
#include <vector>

#include "velox/common/base/Exceptions.h"
#include "velox/core/PlanNode.h"
#include "velox/experimental/stateful/KeySelector.h"
#include "velox/experimental/stateful/RowKind.h"
#include "velox/experimental/stateful/StatefulOperator.h"
#include "velox/experimental/stateful/StatefulPlanNode.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/TypedState.h"
#include "velox/expression/Expr.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/SimpleVector.h"

namespace facebook::velox::stateful {

/// Owning serializer for a complete one-row record used as a Join map UK.
/// Deserialization copies the checkpoint buffer instead of returning a view.
class RecordIdSerializer : public TypeSerializer<std::string> {
 public:
  std::string schemaId() const override {
    return "varchar";
  }

  std::string serialize(const std::string& value) override {
    return value;
  }

  std::string deserialize(std::string_view str) override {
    return std::string(str);
  }
};

/// Join-local UV serializer: the shared i32 encoding plus the INNER Join
/// invariant that every live record count is strictly positive.
class JoinRecordCountSerializer : public TypeSerializer<int32_t> {
 public:
  std::string schemaId() const override {
    return delegate_.schemaId();
  }

  std::string serialize(const int32_t& value) override {
    VELOX_CHECK_GT(
        value,
        0,
        "Join record counts must be strictly positive, got {}",
        value);
    return delegate_.serialize(value);
  }

  int32_t deserialize(std::string_view str) override {
    VELOX_CHECK_EQ(
        str.size(),
        sizeof(int32_t),
        "Join record counts must contain exactly 4 bytes, got {}",
        str.size());
    const auto value = delegate_.deserialize(str);
    VELOX_CHECK_GT(
        value,
        0,
        "Join record counts must be strictly positive, got {}",
        value);
    return value;
  }

 private:
  ValueSerializer<int32_t> delegate_;
};

/// Append-only INNER StreamJoin over one operator-owned keyed backend. Each
/// side stores complete owned record bytes mapped to a strictly positive
/// multiplicity. Every input first selects complete-condition matches from the
/// other side, then adds its own record, and only a successful add permits +I
/// emission. The two source scans are pulled through the public advance()
/// entry; private processing functions are not test entry points.
class StreamJoin : public StatefulOperator {
 public:
  StreamJoin(
      std::unique_ptr<exec::Operator> leftInput,
      std::unique_ptr<exec::Operator> rightInput,
      std::unique_ptr<exec::Operator> op,
      std::vector<StatefulOperatorPtr> targets,
      std::shared_ptr<const StreamJoinNode> node);

  /// Failed tasks can destroy an operator without a prior close().
  ~StreamJoin() override;

  /// Compiles the complete condition and creates record serializers. No State
  /// is created or accessed here.
  void initialize() override;

  /// Creates one backend, binds both selectors to its shared StateKeySpace and
  /// registers both checkpointed TypedMapStates before restore begins.
  void initializeStateBackend(StateBackend* stateBackend) override;

  bool isFinished() override;

  /// Two-input records arrive through the scans pulled by advance().
  void addInput(StreamElementPtr input) override;

  void advance() override;

  void close() override;

  std::string name() const override {
    return "StreamJoin";
  }

 protected:
  int numInputs() const override {
    return 2;
  }

  bool needsFinishDrain() const override {
    return false;
  }

 private:
  using RecordState = TypedMapState<VoidNamespace, std::string, int32_t>;

  struct Candidate {
    RowVectorPtr record;
    int32_t count;
  };

  struct Emission {
    VectorPtr left;
    VectorPtr right;
  };

  void checkPlanConstraints() const;
  void checkInputRowKinds(const StreamRecord& record) const;
  void processBatch(bool inputIsLeft, const StreamRecord& record);

  std::vector<Candidate> matchCandidates(
      bool inputIsLeft,
      const StateKeyHandle& key,
      const RowVectorPtr& inputRow);

  std::vector<vector_size_t> evalCondition(
      bool inputIsLeft,
      const RowVectorPtr& inputRow,
      const std::vector<RowVectorPtr>& candidates);

  bool hasNullJoinKey(bool inputIsLeft, const RowVectorPtr& inputRow) const;
  std::string serializeRecord(bool isLeft, const RowVectorPtr& record);
  RowVectorPtr deserializeRecord(bool isLeft, const std::string& recordId);

  void addRecord(
      bool isLeft,
      const StateKeyHandle& key,
      const std::string& recordId);

  void emitRow(VectorPtr left, VectorPtr right);
  void flushEmissions();

  ContinueFuture leftBlocked_{ContinueFuture::makeEmpty()};
  ContinueFuture rightBlocked_{ContinueFuture::makeEmpty()};
  const std::unique_ptr<exec::Operator> leftInput_;
  const std::unique_ptr<exec::Operator> rightInput_;
  std::shared_ptr<const StreamJoinNode> node_;
  const RowTypePtr leftInputType_;
  const RowTypePtr rightInputType_;

  std::unique_ptr<KeySelector> leftKeySelector_;
  std::unique_ptr<KeySelector> rightKeySelector_;
  std::shared_ptr<RecordState> leftState_;
  std::shared_ptr<RecordState> rightState_;

  std::unique_ptr<exec::ExprSet> condition_;
  RowTypePtr conditionInputType_;
  std::vector<bool> conditionFromLeft_;
  std::vector<column_index_t> conditionChannels_;
  std::shared_ptr<ComplexVectorSerializer<RowVectorPtr>> leftRecordSerde_;
  std::shared_ptr<ComplexVectorSerializer<RowVectorPtr>> rightRecordSerde_;

  std::vector<Emission> emissions_;
  bool closed_{false};
};

} // namespace facebook::velox::stateful
