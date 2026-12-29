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
#include "velox/experimental/stateful/StreamJoin.h"

#include <glog/logging.h>

#include <cstdint>
#include <limits>
#include <utility>

#include "velox/common/base/Exceptions.h"
#include "velox/core/PlanNode.h"
#include "velox/exec/Task.h"
#include "velox/experimental/stateful/state/KeyTypeSupport.h"
#include "velox/expression/EvalCtx.h"
#include "velox/expression/FieldReference.h"
#include "velox/type/Type.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::stateful {
namespace {

RowTypePtr inputType(
    const std::shared_ptr<const StreamJoinNode>& node,
    size_t index) {
  VELOX_CHECK_NOT_NULL(node, "StreamJoin needs a plan node");
  VELOX_CHECK_EQ(
      node->sources().size(), 2, "StreamJoinNode should have 2 sources");
  return asRowType(node->sources()[index]->outputType());
}

SimpleVectorPtr<int8_t> makeInsertKindVector(
    memory::MemoryPool* pool,
    vector_size_t size) {
  auto vector = std::dynamic_pointer_cast<FlatVector<int8_t>>(
      BaseVector::create(TINYINT(), size, pool));
  for (vector_size_t row = 0; row < size; ++row) {
    vector->set(row, static_cast<int8_t>(RowKind::INSERT));
  }
  return vector;
}

/// Deep-copies one row so serialized records and pending emissions never
/// borrow the current input batch or its key-probe views.
RowVectorPtr sliceRow(const RowVectorPtr& batch, vector_size_t row) {
  auto* pool = batch->pool();
  const auto rowType = asRowType(batch->type());
  std::vector<VectorPtr> children;
  children.reserve(rowType->size());
  for (auto channel = 0; channel < rowType->size(); ++channel) {
    auto child = BaseVector::create(rowType->childAt(channel), 1, pool);
    child->copy(batch->childAt(channel).get(), 0, row, 1);
    children.emplace_back(std::move(child));
  }
  return std::make_shared<RowVector>(
      pool, rowType, nullptr, 1, std::move(children));
}

} // namespace

StreamJoin::StreamJoin(
    std::unique_ptr<exec::Operator> leftInput,
    std::unique_ptr<exec::Operator> rightInput,
    std::unique_ptr<exec::Operator> op,
    std::vector<StatefulOperatorPtr> targets,
    std::shared_ptr<const StreamJoinNode> node)
    : StatefulOperator(std::move(op), std::move(targets)),
      leftInput_(std::move(leftInput)),
      rightInput_(std::move(rightInput)),
      node_(std::move(node)),
      leftInputType_(inputType(node_, 0)),
      rightInputType_(inputType(node_, 1)) {
  checkPlanConstraints();
  LOG(INFO) << "StreamJoin constructor planNodeId=" << node_->id()
            << " joinType=" << core::joinTypeName(node_->probe()->joinType())
            << " taskId=" << this->op()->operatorCtx()->task()->taskId();
}

StreamJoin::~StreamJoin() {
  // Destruction is also the failed-task cleanup path and must not throw.
  // close() releases the state, the selectors and the backend before it
  // reaches the targets, so a failure there leaves the state behind; the
  // failure is logged rather than propagated, and never silent.
  try {
    close();
  } catch (const std::exception& error) {
    LOG(ERROR) << "Error while closing the stream join in ~StreamJoin: "
               << error.what();
  } catch (...) {
    LOG(ERROR) << "Unknown error while closing the stream join in ~StreamJoin";
  }
}

void StreamJoin::checkPlanConstraints() const {
  VELOX_CHECK_NOT_NULL(node_->probe(), "StreamJoin needs its probe metadata");
  const auto joinType = node_->probe()->joinType();
  VELOX_CHECK(
      joinType == core::JoinType::kInner,
      "StreamJoin supports only INNER, got join type {}",
      core::joinTypeName(joinType));

  const auto& leftSpec = node_->leftKeyedStateSpec();
  const auto& rightSpec = node_->rightKeyedStateSpec();
  VELOX_CHECK_NOT_NULL(leftSpec, "StreamJoin needs a left StateKeySpec");
  VELOX_CHECK_NOT_NULL(rightSpec, "StreamJoin needs a right StateKeySpec");
  checkStateKeyTypes(leftSpec->keyTypes());
  checkStateKeyTypes(rightSpec->keyTypes());
  VELOX_CHECK_EQ(
      leftSpec->keyTypes().size(),
      rightSpec->keyTypes().size(),
      "StreamJoin needs both sides to agree on the key schema");
  for (size_t i = 0; i < leftSpec->keyTypes().size(); ++i) {
    VELOX_CHECK_EQ(
        leftSpec->keyTypes()[i]->toString(),
        rightSpec->keyTypes()[i]->toString(),
        "StreamJoin left key type {} does not match right key type {}",
        leftSpec->keyTypes()[i]->toString(),
        rightSpec->keyTypes()[i]->toString());
    VELOX_CHECK_LT(
        leftSpec->keyChannels()[i],
        leftInputType_->size(),
        "StreamJoin left key channel is outside the input schema");
    VELOX_CHECK_LT(
        rightSpec->keyChannels()[i],
        rightInputType_->size(),
        "StreamJoin right key channel is outside the input schema");
  }
  VELOX_CHECK_EQ(
      node_->filterNullKeys().size(),
      leftSpec->keyChannels().size(),
      "StreamJoin needs one null-key filter per key channel");

  const auto outputType = asRowType(node_->outputType());
  VELOX_CHECK_EQ(
      outputType->size(),
      leftInputType_->size() + rightInputType_->size(),
      "StreamJoin output must be left columns followed by right columns");
  for (auto i = 0; i < leftInputType_->size(); ++i) {
    VELOX_CHECK_EQ(
        outputType->nameOf(i),
        leftInputType_->nameOf(i),
        "StreamJoin output column {} is not the left input column {}",
        outputType->nameOf(i),
        leftInputType_->nameOf(i));
    VELOX_CHECK_EQ(
        outputType->childAt(i)->toString(),
        leftInputType_->childAt(i)->toString(),
        "StreamJoin output column type mismatch at left column {}",
        leftInputType_->nameOf(i));
  }
  for (auto i = 0; i < rightInputType_->size(); ++i) {
    const auto outputChannel = leftInputType_->size() + i;
    VELOX_CHECK_EQ(
        outputType->nameOf(outputChannel),
        rightInputType_->nameOf(i),
        "StreamJoin output column {} is not the right input column {}",
        outputType->nameOf(outputChannel),
        rightInputType_->nameOf(i));
    VELOX_CHECK_EQ(
        outputType->childAt(outputChannel)->toString(),
        rightInputType_->childAt(i)->toString(),
        "StreamJoin output column type mismatch at right column {}",
        rightInputType_->nameOf(i));
  }

  VELOX_CHECK_EQ(
      node_->probe()->sources().size(), 2, "StreamJoin probe needs 2 sources");
  VELOX_CHECK_EQ(
      node_->probe()->sources()[0]->outputType()->toString(),
      leftInputType_->toString(),
      "StreamJoin probe source 0 must carry the left input type");
  VELOX_CHECK_EQ(
      node_->probe()->sources()[1]->outputType()->toString(),
      rightInputType_->toString(),
      "StreamJoin probe source 1 must carry the right input type");

  for (size_t i = 0; i < leftSpec->keyTypes().size(); ++i) {
    LOG(INFO) << "StreamJoin key planNodeId=" << node_->id() << " index=" << i
              << " leftType=" << leftSpec->keyTypes()[i]->toString()
              << " rightType=" << rightSpec->keyTypes()[i]->toString();
  }
}

void StreamJoin::initialize() {
  StatefulOperator::initialize();
  leftInput_->initialize();
  rightInput_->initialize();

  const auto& filter = node_->probe()->joinCondition();
  if (filter != nullptr) {
    condition_ = std::make_unique<exec::ExprSet>(
        std::vector<core::TypedExprPtr>{filter},
        op()->operatorCtx()->execCtx());
    std::vector<std::string> names;
    std::vector<TypePtr> types;
    const auto numFields = condition_->expr(0)->distinctFields().size();
    conditionFromLeft_.reserve(numFields);
    conditionChannels_.reserve(numFields);
    names.reserve(numFields);
    types.reserve(numFields);
    for (const auto* field : condition_->expr(0)->distinctFields()) {
      const auto& name = field->field();
      if (auto channel = leftInputType_->getChildIdxIfExists(name);
          channel.has_value()) {
        conditionFromLeft_.push_back(true);
        conditionChannels_.push_back(*channel);
        names.emplace_back(leftInputType_->nameOf(*channel));
        types.emplace_back(leftInputType_->childAt(*channel));
      } else if (auto channel = rightInputType_->getChildIdxIfExists(name);
                 channel.has_value()) {
        conditionFromLeft_.push_back(false);
        conditionChannels_.push_back(*channel);
        names.emplace_back(rightInputType_->nameOf(*channel));
        types.emplace_back(rightInputType_->childAt(*channel));
      } else {
        VELOX_FAIL(
            "StreamJoin condition field {} is in neither input, filter: {}",
            field->toString(),
            filter->toString());
      }
    }
    conditionInputType_ = ROW(std::move(names), std::move(types));
  }

  leftRecordSerde_ = std::make_shared<ComplexVectorSerializer<RowVectorPtr>>(
      leftInputType_, memoryPool());
  rightRecordSerde_ = std::make_shared<ComplexVectorSerializer<RowVectorPtr>>(
      rightInputType_, memoryPool());
}

void StreamJoin::initializeStateBackend(StateBackend* stateBackend) {
  VELOX_CHECK_NOT_NULL(stateBackend, "StreamJoin needs a task StateBackend");
  VELOX_CHECK(
      keyedBackend_ == nullptr,
      "StreamJoin initializeStateBackend must create exactly one backend");

  // The factory rejects unsupported backends before creating either side.
  keyedBackend_ = stateBackend->createKeyedStateBackend(
      *node_->leftKeyedStateSpec(), memoryPool());
  leftKeySelector_ = std::make_unique<KeySelector>(
      keyedBackend_->keySpace(), node_->leftKeyedStateSpec()->keyChannels());
  rightKeySelector_ = std::make_unique<KeySelector>(
      keyedBackend_->keySpace(), node_->rightKeyedStateSpec()->keyChannels());

  leftState_ = keyedBackend_->getOrCreateMapState<VoidNamespace>(
      MapStateDescriptor<std::string, int32_t>(
          "left-records",
          std::make_shared<RecordIdSerializer>(),
          std::make_shared<JoinRecordCountSerializer>(),
          memoryPool()));
  rightState_ = keyedBackend_->getOrCreateMapState<VoidNamespace>(
      MapStateDescriptor<std::string, int32_t>(
          "right-records",
          std::make_shared<RecordIdSerializer>(),
          std::make_shared<JoinRecordCountSerializer>(),
          memoryPool()));

  StatefulOperator::initializeStateBackend(stateBackend);
}

bool StreamJoin::isFinished() {
  return leftInput_->isFinished() && rightInput_->isFinished();
}

void StreamJoin::addInput(StreamElementPtr /*input*/) {
  VELOX_FAIL(
      "StreamJoin pulls its two source scans in advance(); pushed input is a driver wiring bug");
}

void StreamJoin::advance() {
  // A TableScan transfers its pending future via isBlocked(). Never poll
  // that input again until it wakes, and let the other input keep draining.
  auto pull = [&](exec::Operator& scan, ContinueFuture& blocked, bool left) {
    if (blocked.valid()) {
      if (!blocked.isReady()) {
        return;
      }
      std::move(blocked).get();
    }
    if (scan.isFinished()) {
      return;
    }
    if (scan.isBlocked(&blocked) != exec::BlockingReason::kNotBlocked) {
      VELOX_CHECK(blocked.valid());
      if (!blocked.isReady()) {
        return;
      }
      std::move(blocked).get();
    }
    if (auto batch = scan.getOutput()) {
      auto record = StreamRecord::create(getPlanNodeId(), std::move(batch));
      checkInputRowKinds(*record);
      processBatch(left, *record);
    }
  };
  pull(*leftInput_, leftBlocked_, true);
  pull(*rightInput_, rightBlocked_, false);
}

void StreamJoin::close() {
  if (closed_) {
    return;
  }

  emissions_.clear();
  leftState_.reset();
  rightState_.reset();
  leftKeySelector_.reset();
  rightKeySelector_.reset();
  if (keyedBackend_) {
    keyedBackend_->close();
    keyedBackend_.reset();
  }

  StatefulOperator::close();
  leftInput_->close();
  rightInput_->close();
  closed_ = true;
}

void StreamJoin::checkInputRowKinds(const StreamRecord& record) const {
  if (record.appendOnly()) {
    return;
  }
  const auto& rowKind = *record.rowKind();
  for (vector_size_t row = 0; row < rowKind.size(); ++row) {
    const auto kind = rowKind.valueAt(row);
    // Validate the entire batch before probing or updating either side.
    VELOX_CHECK(
        kind == static_cast<int8_t>(RowKind::INSERT),
        "StreamJoin accepts only INSERT input, got row kind {} at row {}",
        static_cast<int>(kind),
        row);
  }
}

void StreamJoin::processBatch(bool inputIsLeft, const StreamRecord& record) {
  emissions_.clear();
  const auto& batch = record.record();
  const auto numRows = batch->size();
  auto* keySelector =
      inputIsLeft ? leftKeySelector_.get() : rightKeySelector_.get();
  keySelector->probe(batch);
  const auto perRowKeys = keySelector->keys();

  for (vector_size_t row = 0; row < numRows; ++row) {
    const auto& key = perRowKeys[row];
    auto inputRow = sliceRow(batch, row);
    const auto inputRecordId = serializeRecord(inputIsLeft, inputRow);
    auto candidates = matchCandidates(inputIsLeft, key, inputRow);

    // Candidate selection is complete, but no output may be emitted until the
    // current side's add succeeds. In particular, INT32_MAX fails before put.
    addRecord(inputIsLeft, key, inputRecordId);
    for (const auto& candidate : candidates) {
      for (int32_t occurrence = 0; occurrence < candidate.count; ++occurrence) {
        if (inputIsLeft) {
          emitRow(inputRow, candidate.record);
        } else {
          emitRow(candidate.record, inputRow);
        }
      }
    }
  }

  flushEmissions();
  // No handle, ProbeResult content, accessor result or derived view is used
  // beyond this point. The next batch must probe its selector again.
  keyedBackend_->commit();
  keyedBackend_->reclaim();
}

std::vector<StreamJoin::Candidate> StreamJoin::matchCandidates(
    bool inputIsLeft,
    const StateKeyHandle& key,
    const RowVectorPtr& inputRow) {
  std::vector<Candidate> candidates;
  if (hasNullJoinKey(inputIsLeft, inputRow)) {
    return candidates;
  }

  auto& otherState = inputIsLeft ? rightState_ : leftState_;
  std::vector<RowVectorPtr> records;
  std::vector<int32_t> counts;
  for (const auto& [recordId, count] :
       otherState->entries(key, VoidNamespace::instance())) {
    VELOX_CHECK_GT(
        count, 0, "Join state contains a non-positive record count: {}", count);
    records.push_back(deserializeRecord(!inputIsLeft, recordId));
    counts.push_back(count);
  }
  if (records.empty()) {
    return candidates;
  }

  for (auto index : evalCondition(inputIsLeft, inputRow, records)) {
    candidates.push_back(Candidate{records[index], counts[index]});
  }
  return candidates;
}

std::vector<vector_size_t> StreamJoin::evalCondition(
    bool inputIsLeft,
    const RowVectorPtr& inputRow,
    const std::vector<RowVectorPtr>& candidates) {
  if (candidates.empty()) {
    return {};
  }
  if (condition_ == nullptr) {
    std::vector<vector_size_t> all(candidates.size());
    for (vector_size_t i = 0; i < static_cast<vector_size_t>(candidates.size());
         ++i) {
      all[i] = i;
    }
    return all;
  }

  const auto numRows = static_cast<vector_size_t>(candidates.size());
  std::vector<VectorPtr> children;
  children.reserve(conditionInputType_->size());
  for (size_t j = 0; j < conditionInputType_->size(); ++j) {
    const bool fromInputSide = inputIsLeft == conditionFromLeft_[j];
    if (fromInputSide) {
      children.push_back(BaseVector::wrapInConstant(
          numRows,
          0,
          inputRow->as<RowVector>()->childAt(conditionChannels_[j])));
    } else {
      auto column = BaseVector::create(
          conditionInputType_->childAt(j), numRows, memoryPool());
      for (vector_size_t i = 0; i < numRows; ++i) {
        column->copy(
            candidates[i]->childAt(conditionChannels_[j]).get(), i, 0, 1);
      }
      children.push_back(std::move(column));
    }
  }
  auto joined = std::make_shared<RowVector>(
      memoryPool(), conditionInputType_, nullptr, numRows, std::move(children));

  std::vector<VectorPtr> results;
  SelectivityVector rows(numRows);
  exec::EvalCtx ctx(
      op()->operatorCtx()->execCtx(), condition_.get(), joined.get());
  condition_->eval(0, 1, true, rows, ctx, results);
  VELOX_CHECK_EQ(
      results.size(), 1, "The join condition must produce one column");
  const auto& verdict = results[0];
  VELOX_CHECK_EQ(
      verdict->type()->kind(),
      TypeKind::BOOLEAN,
      "The join condition must be boolean, got {}",
      verdict->type()->toString());

  DecodedVector decoded;
  decoded.decode(*verdict, rows);
  std::vector<vector_size_t> survivors;
  for (vector_size_t i = 0; i < numRows; ++i) {
    if (!decoded.isNullAt(i) && decoded.valueAt<bool>(i)) {
      survivors.push_back(i);
    }
  }
  return survivors;
}

bool StreamJoin::hasNullJoinKey(bool inputIsLeft, const RowVectorPtr& inputRow)
    const {
  const auto& spec =
      inputIsLeft ? node_->leftKeyedStateSpec() : node_->rightKeyedStateSpec();
  for (size_t i = 0; i < spec->keyChannels().size(); ++i) {
    if (!node_->filterNullKeys()[i]) {
      continue;
    }
    DecodedVector decoded(*inputRow->childAt(spec->keyChannels()[i]));
    if (decoded.isNullAt(0)) {
      return true;
    }
  }
  return false;
}

std::string StreamJoin::serializeRecord(
    bool isLeft,
    const RowVectorPtr& record) {
  return (isLeft ? leftRecordSerde_ : rightRecordSerde_)->serialize(record);
}

RowVectorPtr StreamJoin::deserializeRecord(
    bool isLeft,
    const std::string& recordId) {
  return (isLeft ? leftRecordSerde_ : rightRecordSerde_)->deserialize(recordId);
}

void StreamJoin::addRecord(
    bool isLeft,
    const StateKeyHandle& key,
    const std::string& recordId) {
  auto& state = isLeft ? leftState_ : rightState_;
  auto current = state->get(key, VoidNamespace::instance(), recordId);
  if (!current.has_value()) {
    state->put(key, VoidNamespace::instance(), recordId, 1);
    return;
  }

  VELOX_CHECK_GT(
      *current,
      0,
      "Join state contains a non-positive record count: {}",
      *current);
  VELOX_CHECK_LT(
      *current,
      std::numeric_limits<int32_t>::max(),
      "Join record count overflow at INT32_MAX");
  state->put(key, VoidNamespace::instance(), recordId, *current + 1);
}

void StreamJoin::emitRow(VectorPtr left, VectorPtr right) {
  emissions_.push_back(Emission{std::move(left), std::move(right)});
}

void StreamJoin::flushEmissions() {
  if (emissions_.empty()) {
    return;
  }
  const auto outputType = asRowType(node_->outputType());
  const auto numRows = static_cast<vector_size_t>(emissions_.size());
  const auto numLeftColumns = leftInputType_->size();

  std::vector<VectorPtr> children;
  children.reserve(outputType->size());
  for (auto channel = 0; channel < outputType->size(); ++channel) {
    children.push_back(BaseVector::create(
        outputType->childAt(channel), numRows, memoryPool()));
  }

  for (vector_size_t row = 0; row < numRows; ++row) {
    const auto& emission = emissions_[row];
    const auto* left = emission.left->as<RowVector>();
    const auto* right = emission.right->as<RowVector>();
    for (auto channel = 0; channel < numLeftColumns; ++channel) {
      children[channel]->copy(left->childAt(channel).get(), row, 0, 1);
    }
    for (auto channel = 0; channel < rightInputType_->size(); ++channel) {
      children[numLeftColumns + channel]->copy(
          right->childAt(channel).get(), row, 0, 1);
    }
  }

  auto output = std::make_shared<RowVector>(
      memoryPool(), outputType, nullptr, numRows, std::move(children));
  pushOutput(std::make_shared<StreamRecord>(
      getPlanNodeId(),
      std::move(output),
      makeInsertKindVector(memoryPool(), numRows)));
  emissions_.clear();
}

} // namespace facebook::velox::stateful
