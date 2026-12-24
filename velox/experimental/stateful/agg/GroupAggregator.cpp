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
#include "velox/experimental/stateful/agg/GroupAggregator.h"

#include <cstdint>

#include "velox/exec/Aggregate.h"
#include "velox/exec/AggregationMasks.h"
#include "velox/experimental/stateful/RowKind.h"
#include "velox/experimental/stateful/agg/AggregateInfos.h"
#include "velox/experimental/stateful/agg/RetractableAggregate.h"
#include "velox/experimental/stateful/state/KeyedStateBackend.h"
#include "velox/experimental/stateful/state/StateBackend.h"
#include "velox/experimental/stateful/state/StateDescriptor.h"
#include "velox/type/Type.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/SimpleVector.h"

namespace facebook::velox::stateful {

// The record-count channel of a retracting plan, mirroring Flink's
// RecordCounter (RecordCounter.java). The record count of a key rides one
// of two places: the plan's own count(*) - zero-argument and unmasked, so
// its accumulator is exactly the key's row count - or, when the plan
// carries none, an operator-owned BIGINT column the state keeps next to
// the accumulators (declared on the descriptor, written as zero by the
// state at row materialization, stepped here +1 per accumulated row and -1
// per retracted row, carried through the checkpoint with the row). No
// hidden aggregate either way: a count is the operator's bookkeeping, not
// a user aggregate. A key is dead exactly when its count is zero. A
// retraction never takes a count below zero: the key is reset when its count
// reaches zero, and a retraction that arrives while it is zero is dropped.
class RecordCounter {
 public:
  // The counts ride the plan's count(*): aggregate 'indexOfCountStar' of
  // 'aggregates' (stable after initialize), read through its own
  // final-value extraction and stepped by the aggregate loop like any
  // other aggregate.
  RecordCounter(
      const std::vector<exec::AggregateInfo>* aggregates,
      size_t indexOfCountStar)
      : aggregates_(aggregates), indexOfCountStar_(indexOfCountStar) {}

  // The counts ride operator column 'column' of the state's rows.
  RecordCounter(TypedAggregatingState<VoidNamespace>* state, int32_t column)
      : state_(state), column_(column) {}

  // Extracts the record counts of 'numRows' state rows into a fresh BIGINT
  // vector.
  VectorPtr extractCounts(
      char** rows,
      vector_size_t numRows,
      memory::MemoryPool* pool) const {
    auto counts = BaseVector::create(BIGINT(), numRows, pool);
    if (state_ == nullptr) {
      (*aggregates_)[indexOfCountStar_].function->extractValues(
          rows, numRows, &counts);
      return counts;
    }
    auto* flat = counts->asFlatVector<int64_t>();
    for (vector_size_t i = 0; i < numRows; ++i) {
      flat->set(i, state_->readOperatorColumn(rows[i], column_));
    }
    return counts;
  }

  // Steps the count of state row 'row' by 'delta' (+1 per accumulated row,
  // -1 per retracted row). A no-op when the counts ride the plan's
  // count(*): the aggregate loop stepped that one with the others.
  void stepRow(char* row, int64_t delta) const {
    if (state_ != nullptr) {
      state_->writeOperatorColumn(
          row, column_, state_->readOperatorColumn(row, column_) + delta);
    }
  }

  // Puts the count of state row 'row' back to zero when the counts ride an
  // operator column. A no-op when they ride the plan's count(*): that
  // aggregate is re-initialized with the others.
  void resetRow(char* row) const {
    if (state_ != nullptr) {
      state_->writeOperatorColumn(row, column_, 0);
    }
  }

  // A key is dead exactly at a zero count.
  bool countIsZero(const VectorPtr& counts, vector_size_t row) const {
    return counts->as<SimpleVector<int64_t>>()->valueAt(row) == 0;
  }

 private:
  // Exactly one of the two channels is set.
  const std::vector<exec::AggregateInfo>* aggregates_{nullptr};
  size_t indexOfCountStar_{0};
  TypedAggregatingState<VoidNamespace>* state_{nullptr};
  int32_t column_{-1};
};

GroupAggregator::GroupAggregator(
    std::unique_ptr<exec::Operator> op,
    std::vector<StatefulOperatorPtr> targets,
    std::shared_ptr<const GroupAggregationNode> node)
    : StatefulOperator(std::move(op), std::move(targets)),
      node_(std::move(node)),
      numKeys_(node_->keyedStateSpec()->keyChannels().size()),
      generateUpdateBefore_(node_->aggregation()->generateUpdateBefore()),
      needRetraction_(node_->aggregation()->needRetraction()) {
  VELOX_CHECK_EQ(
      node_->aggregation()->outputType()->size(),
      numKeys_ + node_->aggregation()->aggregates().size(),
      "GroupAggsHandler output must be the key columns followed by one "
      "column per aggregate");
}

GroupAggregator::~GroupAggregator() {
  // close() is not guaranteed to run before destruction (a failed task is
  // destroyed without it): release the keyed state here too, while the
  // aggregates the state's callbacks reach are still alive.
  releaseKeyedState();
}

void GroupAggregator::initialize() {
  StatefulOperator::initialize();
  const auto& handler = *node_->aggregation();
  aggregates_ = makeAggregateInfos(
      handler.aggregates(),
      handler.inputType(),
      handler.outputType(),
      numKeys_,
      op()->operatorCtx()->driverCtx()->queryConfig(),
      memoryPool());

  if (!needRetraction_) {
    return;
  }
  // Retraction consumes the aggregates through RetractableAggregate (see
  // applyInput); probe every family up front so an unsupported one fails at
  // initialization rather than on the first retraction row deep inside the
  // run.
  for (auto i = 0; i < aggregates_.size(); ++i) {
    // TODO: cover the remaining aggregate families with retract variants
    // (first batch: count/sum/avg/min/max); every family outside the first
    // batch fails loud here until its retract math lands.
    VELOX_CHECK_NOT_NULL(
        dynamic_cast<RetractableAggregate*>(aggregates_[i].function.get()),
        "aggregate {} does not support retraction",
        handler.aggregates()[i].call->name());
  }
  // The record-count channel decides -D (Flink: AggregateUtil
  // insertCountStarAggCall + RecordCounter). A count(*) the plan already
  // carries - zero-argument and unmasked, so its accumulator is exactly
  // the key's row count - carries the count; the probe above already made
  // sure it retracts like every other aggregate of the plan. A plan
  // without one gets an operator-owned BIGINT column instead, declared on
  // the descriptor in initializeStateBackend. No hidden aggregate either
  // way: the plan's aggregates stay the plan's, 1:1 with the output.
  int32_t indexOfCountStar = -1;
  for (auto i = 0; i < aggregates_.size(); ++i) {
    if (aggregates_[i].inputs.empty() && !aggregates_[i].mask.has_value() &&
        handler.aggregates()[i].call->name() == "count") {
      indexOfCountStar = i;
      break;
    }
  }
  if (indexOfCountStar >= 0) {
    recordCounter_ =
        std::make_unique<RecordCounter>(&aggregates_, indexOfCountStar);
  }
}

void GroupAggregator::initializeRows(char** rows, size_t numRows) {
  std::vector<vector_size_t> indices(numRows);
  for (size_t i = 0; i < numRows; ++i) {
    indices[i] = static_cast<vector_size_t>(i);
  }
  for (auto& aggregate : aggregates_) {
    aggregate.function->initializeNewGroups(
        rows,
        folly::Range<const vector_size_t*>(indices.data(), indices.size()));
  }
}

void GroupAggregator::mergeRow(
    char* row,
    const std::vector<VectorPtr>& columns) {
  for (size_t i = 0; i < aggregates_.size(); ++i) {
    aggregates_[i].function->addSingleGroupIntermediateResults(
        row, SelectivityVector(1), {columns[i]}, false);
  }
}

void GroupAggregator::initializeStateBackend(StateBackend* stateBackend) {
  const auto& spec = *node_->keyedStateSpec();
  keyedBackend_ = stateBackend->createKeyedStateBackend(spec, memoryPool());
  keySelector_ = std::make_unique<KeySelector>(
      keyedBackend_->keySpace(), spec.keyChannels());

  // The descriptor carries the aggregate functions next to their
  // accumulators: the state wires each function to its accumulator column
  // when it builds the value rows, before the first rows() call and before
  // restore, which also materializes rows.
  std::vector<exec::Aggregate*> functions;
  std::vector<exec::Accumulator> accumulators;
  functions.reserve(aggregates_.size());
  accumulators.reserve(aggregates_.size());
  for (const auto& aggregate : aggregates_) {
    functions.push_back(aggregate.function.get());
    accumulators.emplace_back(
        aggregate.function.get(), aggregate.intermediateType);
  }
  AggregatingStateDescriptor descriptor(
      "group-agg-accumulators",
      std::move(functions),
      std::move(accumulators),
      [this](char** rows, size_t numRows) { initializeRows(rows, numRows); },
      [this](char* row, const std::vector<VectorPtr>& columns) {
        mergeRow(row, columns);
      },
      memoryPool());
  // A retracting plan without a count(*) keeps its record count in an
  // operator-owned column the state carries next to the accumulators:
  // written as zero by the state when a row materializes, stepped by the
  // RecordCounter, carried through the checkpoint with the row, never
  // part of the output.
  const bool countsInOperatorColumn =
      needRetraction_ && recordCounter_ == nullptr;
  if (countsInOperatorColumn) {
    descriptor.setOperatorColumns({BIGINT()}, {0});
  }
  state_ =
      keyedBackend_->getOrCreateAggregatingState<VoidNamespace>(descriptor);
  if (countsInOperatorColumn) {
    recordCounter_ = std::make_unique<RecordCounter>(state_.get(), 0);
  }

  StatefulOperator::initializeStateBackend(stateBackend);
}

// Splits the batch rows by rowKind into the accumulate selection (+I/+U) and
// the retract selection (-U/-D), the vectorized form of Flink's
// isAccumulateMsg split; StreamRecord construction guarantees every kind is
// one of the four ordinals. An append-only record accumulates every row. A
// plan without retraction is promised insert-only input by the planner's
// contract; a retracting row there is a contract violation and fails loud,
// since its aggregates have no retract path to route the row to.
void GroupAggregator::splitByRowKind(
    const StreamRecord& record,
    SelectivityVector& accRows,
    SelectivityVector& retractRows) const {
  if (record.appendOnly()) {
    accRows.setAll();
    return;
  }
  const auto& rowKind = *record.rowKind();
  for (vector_size_t row = 0; row < rowKind.size(); ++row) {
    switch (static_cast<RowKind>(rowKind.valueAt(row))) {
      case RowKind::INSERT:
      case RowKind::UPDATE_AFTER:
        accRows.setValid(row, true);
        break;
      case RowKind::UPDATE_BEFORE:
      case RowKind::DELETE:
        VELOX_CHECK(
            needRetraction_,
            "GroupAggregation received a non-INSERT row ({}) but the plan does not ask for retraction",
            static_cast<int8_t>(rowKind.valueAt(row)));
        retractRows.setValid(row, true);
        break;
    }
  }
  accRows.updateBounds();
  retractRows.updateBounds();
}

std::vector<VectorPtr> GroupAggregator::extractFinalValues(
    char** rows,
    vector_size_t numRows) {
  const auto& outputType = *node_->aggregation()->outputType();
  const auto numAggregates = aggregates_.size();
  std::vector<VectorPtr> values(numAggregates);
  for (size_t i = 0; i < numAggregates; ++i) {
    // extractValues requires a pre-allocated result vector, like
    // HashAggregation's output path.
    values[i] = BaseVector::create(
        outputType.childAt(numKeys_ + i), numRows, memoryPool());
    aggregates_[i].function->extractValues(rows, numRows, &values[i]);
  }
  return values;
}

vector_size_t GroupAggregator::resolveKeys(const RowVectorPtr& inputVector) {
  keySelector_->probe(inputVector);
  const auto distinctKeys = keySelector_->distinctKeys();
  const auto numDistinct = static_cast<vector_size_t>(distinctKeys.size());

  // The state resolves the rows and tells which entries it created now: a
  // first sight is new, a restored entry or one kept across batches is not,
  // and an entry removed earlier is new again on this call.
  stateRows_.resize(numDistinct);
  isNewKey_.resize(numDistinct);
  state_->rows(
      distinctKeys,
      VoidNamespace::instance(),
      stateRows_.data(),
      isNewKey_.data());
  return numDistinct;
}

void GroupAggregator::accumulateInput(
    const RowVectorPtr& inputVector,
    const SelectivityVector& rows) {
  applyInput(inputVector, rows, /*retract=*/false);
}

void GroupAggregator::retractInput(
    const RowVectorPtr& inputVector,
    const SelectivityVector& rows) {
  applyInput(inputVector, rows, /*retract=*/true);
}

void GroupAggregator::resolveRowGroups(vector_size_t numRows) {
  // Built once per batch: the bulk pass of an insert-only plan and the per-key
  // runs of a retracting one read the same input-row -> state-row mapping.
  rowGroups_.resize(numRows);
  const auto distinctOf = keySelector_->distinctOf();
  for (vector_size_t row = 0; row < numRows; ++row) {
    rowGroups_[row] = stateRows_[distinctOf[row]];
  }
}

// Shared driver of the accumulate/retract input paths: filters 'rows' through
// the aggregation masks (the same mask construction both directions reuse), and
// hands each aggregate its selected rows - addRawInput, or retractRawInput
// through the RetractableAggregate mix-in (the initialize() probe guarantees
// the cast on a retracting plan). The input-row -> state-row mapping comes from
// resolveRowGroups(), which advance() runs once before any call of the batch.
void GroupAggregator::applyInput(
    const RowVectorPtr& inputVector,
    const SelectivityVector& rows,
    bool retract) {
  std::vector<std::optional<column_index_t>> maskChannels;
  maskChannels.reserve(aggregates_.size());
  for (const auto& aggregate : aggregates_) {
    maskChannels.push_back(aggregate.mask);
  }
  exec::AggregationMasks masks(std::move(maskChannels));
  masks.addInput(inputVector, rows);
  for (size_t i = 0; i < aggregates_.size(); ++i) {
    auto& aggregate = aggregates_[i];
    std::vector<VectorPtr> args;
    args.reserve(aggregate.inputs.size());
    for (size_t j = 0; j < aggregate.inputs.size(); ++j) {
      if (aggregate.constantInputs[j] != nullptr) {
        args.push_back(aggregate.constantInputs[j]);
      } else {
        args.push_back(inputVector->childAt(aggregate.inputs[j]));
      }
    }
    const auto* activeRows = masks.activeRows(i);
    const auto& selected = activeRows != nullptr ? *activeRows : rows;
    if (!selected.hasSelections()) {
      // An empty selection is not a no-op for every aggregate: a
      // constant-parameter function such as approx_percentile would
      // initialise its parameter from an all-filtered batch and reject a later
      // batch carrying a different one. GroupingSet skips the call the same
      // way.
      continue;
    }
    if (retract) {
      dynamic_cast<RetractableAggregate*>(aggregate.function.get())
          ->retractRawInput(rowGroups_.data(), selected, args, false);
    } else {
      aggregate.function->addRawInput(rowGroups_.data(), selected, args, false);
    }
  }
  // The record count on the operator-owned column: one step per selected
  // row, whatever the masks (a no-op when the counts ride the plan's
  // count(*), which the loop above stepped like any other aggregate).
  if (recordCounter_ != nullptr) {
    const int64_t delta = retract ? -1 : 1;
    rows.applyToSelected([&](vector_size_t row) {
      recordCounter_->stepRow(rowGroups_[row], delta);
    });
  }
}

bool GroupAggregator::valuesChanged(
    const std::vector<VectorPtr>& prevValues,
    const std::vector<VectorPtr>& newValues,
    vector_size_t d) {
  for (size_t i = 0; i < prevValues.size(); ++i) {
    if (!prevValues[i]->equalValueAt(newValues[i].get(), d, d)) {
      return true;
    }
  }
  return false;
}

// Fills the emission plan from the before/after images: the insert-only
// path keys off physical key newness, the retracting path off the record
// count (see the header comment for the combination table).
void GroupAggregator::planEmission(
    const std::vector<VectorPtr>& prevValues,
    const std::vector<VectorPtr>& newValues,
    const VectorPtr& countBefore,
    const VectorPtr& countAfter) {
  emitRowKeys_.clear();
  emitRowKinds_.clear();
  keysToClear_.clear();
  const auto emitUpdate = [&](vector_size_t d) {
    if (generateUpdateBefore_) {
      emitRowKeys_.push_back(d);
      emitRowKinds_.push_back(RowKind::UPDATE_BEFORE);
    }
    emitRowKeys_.push_back(d);
    emitRowKinds_.push_back(RowKind::UPDATE_AFTER);
  };
  const auto numDistinct = static_cast<vector_size_t>(isNewKey_.size());
  for (vector_size_t d = 0; d < numDistinct; ++d) {
    if (recordCounter_ == nullptr) {
      // Insert-only plan: a key whose state entry was created this batch
      // emits +I, a changed existing key its update pair, unchanged keys
      // nothing.
      if (isNewKey_[d]) {
        emitRowKeys_.push_back(d);
        emitRowKinds_.push_back(RowKind::INSERT);
      } else if (valuesChanged(prevValues, newValues, d)) {
        emitUpdate(d);
      }
      continue;
    }
    const auto after = countAfter->as<SimpleVector<int64_t>>()->valueAt(d);
    if (recordCounter_->countIsZero(countBefore, d)) {
      // A fresh accumulator (a new key, or one reborn after -D):
      // net-positive is a semantic insert, anything else is dropped state -
      // Flink ignores a first message that retracts, so no emission, no
      // residue, no negative count.
      if (after > 0) {
        emitRowKeys_.push_back(d);
        emitRowKinds_.push_back(RowKind::INSERT);
      } else {
        keysToClear_.push_back(d);
      }
      continue;
    }
    if (recordCounter_->countIsZero(countAfter, d)) {
      // The key died with this batch: -D carries the previous values (the
      // batch-before image), the state is dropped below.
      emitRowKeys_.push_back(d);
      emitRowKinds_.push_back(RowKind::DELETE);
      keysToClear_.push_back(d);
      continue;
    }
    // Live before and after: a changed key takes the plain update row.
    if (valuesChanged(prevValues, newValues, d)) {
      emitUpdate(d);
    }
  }
}

StreamRecordPtr GroupAggregator::buildEmitRecord(
    const std::vector<VectorPtr>& prevValues,
    const std::vector<VectorPtr>& newValues) {
  const auto& outputType = node_->aggregation()->outputType();
  const auto emitCount = static_cast<vector_size_t>(emitRowKeys_.size());

  // Key columns, read back from the key table through the selector. The
  // emission plan doubles as the extraction indices: one entry per emitted
  // row, naming that row's distinct key.
  const folly::Range<const vector_size_t*> emitIndices(
      emitRowKeys_.data(), static_cast<size_t>(emitCount));
  std::vector<VectorPtr> children(outputType->size());
  for (uint32_t k = 0; k < numKeys_; ++k) {
    children[k] =
        BaseVector::create(outputType->childAt(k), emitCount, memoryPool());
    keySelector_->extractKeyColumn(
        keySelector_->distinctKeys(), emitIndices, k, 0, children[k]);
  }

  // Aggregate columns: each row copies its image from the matching side of
  // the before/after extraction - previous values on -U/-D rows, new values
  // on +I/+U rows.
  for (size_t i = 0; i < prevValues.size(); ++i) {
    auto column = BaseVector::create(
        outputType->childAt(numKeys_ + i), emitCount, memoryPool());
    for (vector_size_t p = 0; p < emitCount; ++p) {
      const auto& source = emitRowKinds_[p] == RowKind::UPDATE_BEFORE ||
              emitRowKinds_[p] == RowKind::DELETE
          ? prevValues[i]
          : newValues[i];
      column->copy(source.get(), p, emitRowKeys_[p], 1);
    }
    children[numKeys_ + i] = std::move(column);
  }

  return std::make_shared<StreamRecord>(
      getPlanNodeId(),
      std::make_shared<RowVector>(
          memoryPool(),
          outputType,
          BufferPtr(nullptr),
          emitCount,
          std::move(children)),
      makeRowKindVector(
          memoryPool(),
          folly::Range<const RowKind*>(
              emitRowKinds_.data(), static_cast<size_t>(emitCount))));
}

namespace {

// Whether row 'row' of 'record' retracts (-U/-D); an append-only record
// accumulates every row.
bool isRetractRow(const StreamRecord& record, vector_size_t row) {
  if (record.appendOnly()) {
    return false;
  }
  const auto kind = static_cast<RowKind>(record.rowKind()->valueAt(row));
  return kind == RowKind::UPDATE_BEFORE || kind == RowKind::DELETE;
}

} // namespace

// Applies a retracting plan's batch in rounds, so that every key sees its
// rows in arrival order while each aggregate call carries the rows of many
// keys. The order matters for non-commutative accumulators - a DOUBLE sum
// rounds, a DECIMAL sum can overflow - and Flink's GroupAggFunction applies
// one key's rows in that order.
//
// A pre-pass splits each key's rows, in arrival order, into segments of one
// direction: consecutive accumulations or consecutive retractions. Round r
// then takes segment r of every key that has one. The accumulation rows of
// all those keys go to one addRawInput call, their retraction rows to one
// retractRawInput call, and the keys whose records are exhausted to one
// re-initialization. Keys are independent, so merging their rows in a round
// changes nothing for any single key, and the number of calls depends on
// the longest segment sequence in the batch, not on the number of keys. A
// batch of accumulation rows only is one call.
//
// The record count is the state boundary, also inside a batch and inside a
// segment: a retraction for a key without records is dropped, and a key
// whose records a segment exhausts is reset to a fresh accumulator, its
// remaining retractions in the segment dropped. Flink clears the
// accumulator the moment the count reaches zero and ignores what retracts
// after that; resetting gives the same state without the arithmetic, which
// an exhausted DOUBLE sum would otherwise leave as NaN.
void GroupAggregator::applyInputInEventOrder(
    const StreamRecord& record,
    const RowVectorPtr& inputVector,
    const VectorPtr& countBefore) {
  const auto numRows = static_cast<vector_size_t>(inputVector->size());
  const auto numDistinct = static_cast<vector_size_t>(stateRows_.size());
  const auto& distinctOf = keySelector_->distinctOf();

  // The rows of each key, contiguous and in arrival order.
  std::vector<vector_size_t> keyRowBegin(numDistinct + 1, 0);
  for (vector_size_t row = 0; row < numRows; ++row) {
    ++keyRowBegin[distinctOf[row] + 1];
  }
  for (vector_size_t d = 0; d < numDistinct; ++d) {
    keyRowBegin[d + 1] += keyRowBegin[d];
  }
  std::vector<vector_size_t> rowsOfKeys(numRows);
  {
    auto fill = keyRowBegin;
    for (vector_size_t row = 0; row < numRows; ++row) {
      rowsOfKeys[fill[distinctOf[row]]++] = row;
    }
  }

  // The direction of each row and the segment it belongs to within its key,
  // counted from zero.
  std::vector<uint8_t> rowRetracts(numRows);
  std::vector<vector_size_t> segmentOfRow(numRows);
  std::vector<vector_size_t> segmentsOfKey(numDistinct, 0);
  std::vector<uint8_t> keyRetracts(numDistinct, 0);
  vector_size_t numRounds = 0;
  for (vector_size_t row = 0; row < numRows; ++row) {
    const auto d = distinctOf[row];
    const auto retract = static_cast<uint8_t>(isRetractRow(record, row));
    if (segmentsOfKey[d] == 0 || retract != keyRetracts[d]) {
      ++segmentsOfKey[d];
    }
    keyRetracts[d] = retract;
    rowRetracts[row] = retract;
    segmentOfRow[row] = segmentsOfKey[d] - 1;
    numRounds = std::max(numRounds, segmentsOfKey[d]);
  }

  // The record count of each key as the batch proceeds.
  std::vector<int64_t> count(numDistinct);
  for (vector_size_t d = 0; d < numDistinct; ++d) {
    count[d] = countBefore->as<SimpleVector<int64_t>>()->valueAt(d);
  }

  // Key d has consumed the rows before rowCursor[d]. 'active' lists the keys
  // that still have a segment in the current round or a later one.
  std::vector<vector_size_t> rowCursor(
      keyRowBegin.begin(), keyRowBegin.begin() + numDistinct);
  std::vector<vector_size_t> active(numDistinct);
  for (vector_size_t d = 0; d < numDistinct; ++d) {
    active[d] = d;
  }

  // Two selections for the whole batch. A round marks its rows, calls the
  // aggregates, and clears exactly what it marked.
  SelectivityVector accRows(numRows, false);
  SelectivityVector retractRows(numRows, false);
  // Row ranges of the current round, as positions in rowsOfKeys.
  std::vector<std::pair<vector_size_t, vector_size_t>> accRanges;
  std::vector<std::pair<vector_size_t, vector_size_t>> retractRanges;
  std::vector<char*> rowsToReset;

  const auto mark = [&](SelectivityVector& selection,
                        vector_size_t begin,
                        vector_size_t end) {
    for (vector_size_t i = begin; i < end; ++i) {
      selection.setValid(rowsOfKeys[i], true);
    }
  };
  const auto unmark = [&](SelectivityVector& selection, const auto& ranges) {
    for (const auto& [begin, end] : ranges) {
      for (vector_size_t i = begin; i < end; ++i) {
        selection.setValid(rowsOfKeys[i], false);
      }
    }
  };

  for (vector_size_t round = 0; round < numRounds; ++round) {
    vector_size_t numActive = 0;
    for (size_t i = 0; i < active.size(); ++i) {
      const auto d = active[i];
      const auto end = keyRowBegin[d + 1];
      const auto begin = rowCursor[d];
      while (rowCursor[d] < end &&
             segmentOfRow[rowsOfKeys[rowCursor[d]]] == round) {
        ++rowCursor[d];
      }
      const auto segmentSize = rowCursor[d] - begin;
      if (rowRetracts[rowsOfKeys[begin]] == 0) {
        accRanges.emplace_back(begin, rowCursor[d]);
        count[d] += segmentSize;
      } else if (count[d] == 0) {
        // No records to retract from: dropped.
      } else if (segmentSize >= static_cast<vector_size_t>(count[d])) {
        // The segment exhausts the key's records: start over instead of
        // retracting into an accumulator that is about to be dropped.
        rowsToReset.push_back(stateRows_[d]);
        count[d] = 0;
      } else {
        retractRanges.emplace_back(begin, rowCursor[d]);
        count[d] -= segmentSize;
      }
      if (rowCursor[d] < end) {
        active[numActive++] = d;
      }
    }
    active.resize(numActive);

    for (const auto& [begin, end] : accRanges) {
      mark(accRows, begin, end);
    }
    for (const auto& [begin, end] : retractRanges) {
      mark(retractRows, begin, end);
    }
    accRows.updateBounds();
    if (accRows.hasSelections()) {
      applyInput(inputVector, accRows, /*retract=*/false);
    }
    retractRows.updateBounds();
    if (retractRows.hasSelections()) {
      applyInput(inputVector, retractRows, /*retract=*/true);
    }
    if (!rowsToReset.empty()) {
      // The accumulators start over as a new key's would. Out-of-line
      // accumulator storage is released first.
      const folly::Range<char**> rows(rowsToReset.data(), rowsToReset.size());
      for (const auto& aggregate : aggregates_) {
        aggregate.function->destroy(rows);
      }
      initializeRows(rowsToReset.data(), rowsToReset.size());
      for (char* row : rowsToReset) {
        recordCounter_->resetRow(row);
      }
    }

    unmark(accRows, accRanges);
    unmark(retractRows, retractRanges);
    accRanges.clear();
    retractRanges.clear();
    rowsToReset.clear();
  }
}

void GroupAggregator::addInput(StreamElementPtr input) {
  VELOX_CHECK(!input_, "Last input has not been processed");
  input_ = std::static_pointer_cast<StreamRecord>(std::move(input));
}

void GroupAggregator::advance() {
  if (!input_) {
    return;
  }
  // Taken out of the stash up front: the batch is consumed whether or not
  // processing completes, so a failed batch does not linger as pending.
  const auto record = std::move(input_);
  const auto& inputVector = record->record();
  const auto numRows = inputVector->size();
  if (numRows == 0) {
    return;
  }

  const auto numDistinct = resolveKeys(inputVector);
  resolveRowGroups(numRows);

  // The batch's before images: final values and, on a retracting plan, the
  // record counts planEmission's -D/new-key decisions read.
  const auto countBefore = recordCounter_ != nullptr
      ? recordCounter_->extractCounts(
            stateRows_.data(), numDistinct, memoryPool())
      : nullptr;
  const auto prevValues = extractFinalValues(stateRows_.data(), numDistinct);

  // An insert-only plan accumulates the batch in one vectorized pass (a
  // retract row there fails loud in splitByRowKind). A retracting plan applies
  // the batch in rounds that keep each key's arrival order (see
  // applyInputInEventOrder).
  if (needRetraction_) {
    applyInputInEventOrder(*record, inputVector, countBefore);
  } else {
    SelectivityVector accRows(numRows, false);
    SelectivityVector retractRows(numRows, false);
    splitByRowKind(*record, accRows, retractRows);
    if (accRows.hasSelections()) {
      accumulateInput(inputVector, accRows);
    }
    if (retractRows.hasSelections()) {
      retractInput(inputVector, retractRows);
    }
  }

  const auto newValues = extractFinalValues(stateRows_.data(), numDistinct);
  const auto countAfter = recordCounter_ != nullptr
      ? recordCounter_->extractCounts(
            stateRows_.data(), numDistinct, memoryPool())
      : nullptr;
  planEmission(prevValues, newValues, countBefore, countAfter);

  if (!emitRowKeys_.empty()) {
    pushOutput(buildEmitRecord(prevValues, newValues));
  }

  // Drop the state of the keys the emission plan retired (-D) or silently
  // cleaned (a fresh key with no net contribution): their rows - the
  // operator column included - return to the storage.
  for (auto d : keysToClear_) {
    state_->remove(keySelector_->distinctKeys()[d], VoidNamespace::instance());
  }

  // Batch boundary: hand the batch's state changes to the backend's storage
  // (a write-back backend stages them until here), then let it reclaim key
  // rows no state entry references any more - the retired keys' rows among
  // them. Row handles of this batch are not used past this point.
  keyedBackend_->commit();
  keyedBackend_->reclaim();
}

void GroupAggregator::releaseKeyedState() {
  state_.reset();
  keySelector_.reset();
  if (keyedBackend_) {
    keyedBackend_->close();
    keyedBackend_.reset();
  }
}

void GroupAggregator::close() {
  // The keyed state goes first, while the aggregates its callbacks reach
  // are still alive; the base closes the wrapped operator and the targets.
  releaseKeyedState();
  StatefulOperator::close();
}

} // namespace facebook::velox::stateful
