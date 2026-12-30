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
#include "velox/experimental/stateful/rank/AbstractTopNRanker.h"

#include <algorithm>
#include <iterator>

#include "velox/buffer/Buffer.h"
#include "velox/experimental/stateful/EmptyOperator.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::stateful {

namespace {

/// The plan node of the wrapped EmptyOperator placeholder: non-null before
/// the placeholder dereferences it (fail loud instead of a null access).
const std::shared_ptr<const core::PlanNode>& requirePlanNode(
    const std::shared_ptr<const core::PlanNode>& node) {
  VELOX_CHECK(node != nullptr, "The rank operator needs a plan node");
  return node;
}

/// Casts the plan node to the StreamTopNNode this operator family is built
/// from (the planner dispatches on it); anything else fails loud.
std::shared_ptr<const StreamTopNNode> asStreamTopNNode(
    const std::shared_ptr<const core::PlanNode>& node) {
  auto topNNode = std::dynamic_pointer_cast<const StreamTopNNode>(node);
  VELOX_CHECK(
      topNNode != nullptr,
      "The rank operator expects a StreamTopNNode plan node, got {}",
      node == nullptr ? "null" : std::string(node->name()));
  return topNNode;
}

/// The core TopN child of the StreamTopNNode, checked: TopNRowNumberNode when
/// the plan outputs the rank number, TopNNode otherwise - the two shapes pair
/// one to one with outputRankNumber (the planner's three-piece contract).
const core::PlanNode& topNChildOf(const StreamTopNNode& node) {
  const auto& topN = node.topN();
  VELOX_CHECK(topN != nullptr, "StreamTopNNode needs a TopN child node");
  const bool isRowNumber =
      std::dynamic_pointer_cast<const core::TopNRowNumberNode>(topN) != nullptr;
  const bool isTopN =
      std::dynamic_pointer_cast<const core::TopNNode>(topN) != nullptr;
  VELOX_CHECK(
      isRowNumber == node.outputRankNumber() &&
          isTopN != node.outputRankNumber(),
      "StreamTopNNode outputRankNumber {} does not match its TopN child {}",
      node.outputRankNumber(),
      std::string(topN->name()));
  return *topN;
}

/// The window end carried by the core TopN child: TopNRowNumberNode::limit or
/// TopNNode::count. The carrier is int32; the translation rejects a rank end
/// beyond the int32 range before the plan is built.
int64_t rankEndOf(const StreamTopNNode& node) {
  topNChildOf(node);
  if (node.outputRankNumber()) {
    return std::dynamic_pointer_cast<const core::TopNRowNumberNode>(node.topN())
        ->limit();
  }
  return std::dynamic_pointer_cast<const core::TopNNode>(node.topN())->count();
}

const std::vector<core::FieldAccessTypedExprPtr>& sortingKeysOf(
    const StreamTopNNode& node) {
  if (node.outputRankNumber()) {
    return std::dynamic_pointer_cast<const core::TopNRowNumberNode>(node.topN())
        ->sortingKeys();
  }
  return std::dynamic_pointer_cast<const core::TopNNode>(node.topN())
      ->sortingKeys();
}

const std::vector<core::SortOrder>& sortingOrdersOf(
    const StreamTopNNode& node) {
  if (node.outputRankNumber()) {
    return std::dynamic_pointer_cast<const core::TopNRowNumberNode>(node.topN())
        ->sortingOrders();
  }
  return std::dynamic_pointer_cast<const core::TopNNode>(node.topN())
      ->sortingOrders();
}

/// The sort-key channels resolved from the TopN child's sortingKeys names
/// against the input schema: the planner names the keys by the input column
/// names, getChildIdx restores the channel (the duplicate-name case is
/// rejected at translation, so the lookup is never ambiguous).
std::vector<column_index_t> sortKeyChannelsOf(const StreamTopNNode& node) {
  const auto& inputType = node.inputType();
  std::vector<column_index_t> channels;
  for (const auto& key : sortingKeysOf(node)) {
    channels.push_back(inputType->getChildIdx(key->name()));
  }
  return channels;
}

/// The column types of the sort-key channels, in sort order: the type
/// behind every sort-key comparison (the native type of a fixed-width
/// channel, the bytes of a string channel).
std::vector<TypePtr> sortKeyTypesOf(const StreamTopNNode& node) {
  const auto& inputType = node.inputType();
  std::vector<TypePtr> types;
  for (const auto channel : sortKeyChannelsOf(node)) {
    types.push_back(inputType->childAt(channel));
  }
  return types;
}

/// The per-column sort specification frozen from the TopN child's
/// sortingOrders: one CompareFlags (ascending, nullsFirst) per sort key
/// channel; the null terminal value of a column is not flipped by descending
/// order - the same null semantics as Flink's generated row comparator.
std::vector<CompareFlags> sortFlagsOf(const StreamTopNNode& node) {
  std::vector<CompareFlags> flags;
  for (const auto& order : sortingOrdersOf(node)) {
    CompareFlags flag;
    flag.ascending = order.isAscending();
    flag.nullsFirst = order.isNullsFirst();
    flags.push_back(flag);
  }
  return flags;
}

} // namespace

bool AbstractTopNRanker::isTop1(const StreamTopNNode& node) {
  // RankUtil.isTop1: the range is exactly [1,1]. rankEndOf accepts both
  // TopN child shapes, so the identification holds with and without the
  // row-number column.
  return node.rankStart() == 1 && rankEndOf(node) == 1;
}

bool AbstractTopNRanker::isFirstN(const StreamTopNNode& node) {
  // The FirstN identification (a single proctime ascending sort key) runs
  // on the Flink logical types at the translation; the plan flag it sets
  // is the only carrier - a proctime column reaches this side as a plain
  // timestamp, so the shape cannot be recognized here again.
  return node.firstN();
}

AbstractTopNRanker::AbstractTopNRanker(
    int32_t operatorId,
    exec::DriverCtx* driverCtx,
    const std::shared_ptr<const core::PlanNode>& node,
    std::vector<StatefulOperatorPtr> targets)
    : StatefulOperator(
          // The wrapped operator is the EmptyOperator placeholder, the same
          // shape every other stateful operator uses - this version has no
          // checkpoint plane.
          std::make_unique<EmptyOperator>(
              operatorId,
              driverCtx,
              requirePlanNode(node)),
          std::move(targets)),
      node_(asStreamTopNNode(node)),
      rankStart_(node_->rankStart()),
      rankEnd_(rankEndOf(*node_)),
      hasOffset_(node_->rankStart() > 1),
      outputRankNumber_(node_->outputRankNumber()),
      generateUpdateBefore_(node_->generateUpdateBefore()),
      // LRU key bound: max(1, cacheSize / rankEnd), the
      // AppendOnlyTopNFunction#open fold - the constant rank range's
      // default top N size equals rankEnd (the constructor CHECK below
      // pins rankEnd >= rankStart >= 1).
      lruCapacity_(static_cast<size_t>(
          std::max<int64_t>(1, node_->cacheSize() / rankEnd_))),
      sortKeyChannels_(sortKeyChannelsOf(*node_)),
      sortKeyTypes_(sortKeyTypesOf(*node_)),
      sortFlags_(sortFlagsOf(*node_)),
      fixedRowSize_(row::CompactRow::fixedRowSize(node_->inputType())) {
  // Plan constraints pinned at construction, shared by the three derived
  // classes; each derived class pins its own shape on top (the planner
  // routes by the same isFirstN() and isTop1()).
  VELOX_CHECK(
      node_->keyedStateSpec() != nullptr,
      "StreamTopNNode needs a KeyedStateSpec (the partition key channels)");
  VELOX_CHECK(
      node_->inputType() != nullptr, "StreamTopNNode needs an input type");
  VELOX_CHECK_EQ(
      sortKeyChannels_.size(),
      sortFlags_.size(),
      "The TopN child needs one sort order per sorting key");
  VELOX_CHECK(
      !sortKeyChannels_.empty(),
      "The TopN child needs at least one sorting key");
  VELOX_CHECK_GE(
      rankStart_, 1, "Rank rank range is 1-based: got start {}", rankStart_);
  VELOX_CHECK_GE(
      rankEnd_,
      rankStart_,
      "Rank rank range end {} is before its start {}",
      rankEnd_,
      rankStart_);
  const auto numInputCols = node_->inputType()->size();
  // Every key channel is a real input column: the key spec is built from
  // the partition key columns.
  for (const auto channel : node_->keyedStateSpec()->keyChannels()) {
    VELOX_CHECK(
        channel < numInputCols,
        "Rank key channel {} is outside the input schema ({} columns)",
        channel,
        numInputCols);
  }
  if (outputRankNumber_) {
    VELOX_CHECK_EQ(
        node_->outputType()->size(),
        numInputCols + 1,
        "outputRankNumber requires exactly one trailing rank column");
  } else {
    VELOX_CHECK_EQ(
        node_->outputType()->size(),
        numInputCols,
        "without outputRankNumber the output schema must equal the input");
  }
}

void AbstractTopNRanker::initialize() {
  // Stateless facilities only: the rank state is built in
  // initializeStateBackend() (step 3, through the derived registerState()).
  StatefulOperator::initialize();
}

void AbstractTopNRanker::initializeStateBackend(StateBackend* stateBackend) {
  const auto& spec = *node_->keyedStateSpec();
  // Step 1: the one creation entry. ROCKSDB fails loud inside it (only
  // the HEAP backend is supported in this version). The entry hands back
  // the engine-neutral base class and the rank state runs through it
  // alone (the typed factories, the key index and the lifecycle plane
  // are all declared there). The backend is the operator's own - held in
  // rankBackend_, not in the base class slot the checkpoint walk drives.
  rankBackend_ = stateBackend->createKeyedStateBackend(spec, memoryPool());
  // Step 2: bind the key selector to the backend-owned key table; its key
  // serializer produces the cache keys.
  keySelector_ = std::make_unique<KeySelector>(
      rankBackend_->keySpace(), spec.keyChannels());
  keySerializer_ = keySelector_->keySerializer();
  // Step 3: the derived class registers its rank state handle - exactly
  // one per operator, a state of row values for the two row-bearing
  // classes (FastTop1Ranker the "rank-top-1" value state,
  // AppendOnlyTopNRanker the "rank-top-n" list state) or the
  // "rank-first-n-counter" value state for AppendOnlyFirstNRanker (it
  // stores no row) - and builds its cache above it where it has one.
  registerState();
  // Step 4: AggregatingState wiring does not apply (no rank state has an
  // accumulator layout).
  // Step 5: forward to the base class (targets).
  StatefulOperator::initializeStateBackend(stateBackend);
}

void AbstractTopNRanker::beginRestore() {
  // The rank backend is outside the base class slot, so the base
  // implementation would leave it in the registering phase; advance it
  // here first, then let the base implementation forward the walk.
  rankBackend_->beginRestore();
  StatefulOperator::beginRestore();
}

void AbstractTopNRanker::completeRestore() {
  // The closing half of the lifecycle pair; the backend is running
  // afterwards, whether or not a checkpoint restored anything (the rank
  // state never does - it is not in the walk).
  rankBackend_->completeRestore();
  StatefulOperator::completeRestore();
}

void AbstractTopNRanker::addInput(StreamElementPtr input) {
  // 1. Cast and validate the row kinds: insert-only, appendOnly counts as
  // all-INSERT; anything else fails loud.
  auto record = std::static_pointer_cast<StreamRecord>(input);
  checkInputRowKinds(*record);
  const auto& inputVector = record->record();
  const auto numRows = inputVector->size();
  if (numRows == 0) {
    return;
  }
  emissions_.clear();

  // 2. Probe: resolve the state key of every row in the batch.
  keySelector_->probe(inputVector);
  const auto keys = keySelector_->keys();

  // 3. Batch-decode every input column once and build the batch's row
  // encoder; the stores, the input side of every comparison and the row
  // encodes read through these.
  decodeInputBatch(inputVector);

  // 4/5. Row-granular semantics inside the batch: state resolution and
  // business logic run per row (the derived processRow), changelog rows
  // keep the batch's row order. A partition key with null columns is a
  // key like any other: the key probe groups the rows of one such key
  // together, the way Flink's keyBy does, and no row is rejected for its
  // key.
  for (vector_size_t i = 0; i < numRows; ++i) {
    processRow(keys[i], i);
  }

  // 6. Assemble one changelog record for the whole batch and emit it; the
  // emission decodes the emitted row values into fresh output columns
  // (strings land in the output's own string buffers), so nothing in the
  // output refers to the row values afterwards - which is what lets the
  // planned emissions go right here: a row value that left the state in
  // this batch is released with this clear, not at the next batch.
  if (!emissions_.empty()) {
    auto output = std::make_shared<StreamRecord>(
        getPlanNodeId(),
        buildEmitRowVector(emissions_, inputVector),
        buildEmitRowKinds(emissions_));
    pushOutput(std::move(output));
    emissions_.clear();
  }

  // 7. Batch boundary, two stages whose order does not commute: drop the
  // key-bytes memo (its key row views die with the batch), then let the
  // backend reclaim the dead key rows (a key whose last entry was
  // removed).
  keyBytes_.clear();
  rankBackend_->reclaim();
}

void AbstractTopNRanker::close() {
  // Reverse construction order of the base facilities; a derived close()
  // has already released its own cache and state handle (the tree buffers
  // share the row values with the state entries). The planned emissions
  // and the batch encoder go first (they refer to row values and to the
  // last input batch); the key serializer and selector die before the
  // backend's key table; then the backend - closed explicitly before it
  // is released, since its destructor does not close it; its storages hold
  // the state entries, so the row values go with it; then the base class.
  // The operator-level close() is idempotent (the task closes the chain
  // again when it is destroyed) and may also run before
  // initializeStateBackend() built the state facilities (a failed
  // initialization); releasing an owner that is already null is a no-op.
  emissions_.clear();
  encoder_.reset();
  keySerializer_.reset();
  keySelector_.reset();
  // The guard covers an operator-level close() that finds no backend to
  // close - a repeated close() (the first one released it) or one that ran
  // before initializeStateBackend() assigned it.
  if (rankBackend_) {
    rankBackend_->close();
  }
  rankBackend_.reset();
  StatefulOperator::close();
}

void AbstractTopNRanker::checkInputRowKinds(const StreamRecord& record) const {
  const auto& rowKind = record.rowKind();
  if (!rowKind) {
    // appendOnly: every row is an INSERT.
    return;
  }
  for (vector_size_t i = 0; i < rowKind->size(); ++i) {
    const auto kind = rowKind->valueAt(i);
    if (kind != static_cast<int8_t>(RowKind::INSERT)) {
      VELOX_UNSUPPORTED(
          "Rank operator only supports insert-only input (got row kind {} at row {})",
          static_cast<int>(kind),
          i);
    }
  }
}

void AbstractTopNRanker::decodeInputBatch(const RowVectorPtr& input) {
  // One DecodedVector per input column, decoded once for the whole batch
  // (decode transparently loads lazy children); the stores and the input
  // side of every comparison read these.
  const auto numCols = node_->inputType()->size();
  decodedInput_.resize(numCols);
  for (column_index_t c = 0; c < numCols; ++c) {
    decodedInput_[c].decode(*input->childAt(c));
  }
  // One row encoder per batch for a class that stores rows: CompactRow
  // decodes the input columns on its own (the second read of the batch),
  // and every admitted row is serialized through it once.
  if (storesRows()) {
    encoder_ = std::make_unique<row::CompactRow>(input);
  }
}

const std::string& AbstractTopNRanker::keyBytesFor(const StateKeyHandle& key) {
  // One serialization per distinct key per batch: the memo is keyed by the
  // batch key handle (its hash and its exact key equality), valid within
  // the batch only.
  const auto it = keyBytes_.find(key);
  if (it != keyBytes_.end()) {
    return it->second;
  }
  return keyBytes_.emplace(key, keySerializer_->serialize(key)).first->second;
}

int AbstractTopNRanker::compareSortKeys(
    const SortKey& input,
    const SortKey& stored) const {
  // The channel walk, null ordering and typed compare follow the
  // convention of stateful::compareSortKeys (CompactRowValue.h): a null is
  // ordered by the channel's nullsFirst, an ordinary type compares the raw
  // column values, REAL/DOUBLE compare the way Flink's generated comparator
  // does, and a nested type (ROW, ARRAY) follows Flink's convention for
  // nested fields. Both keys were extracted by the one rule, so the input
  // key and the cached key of a stored row carry the same precision (a
  // TIMESTAMP its micros).
  return stateful::compareSortKeys(input, stored, sortKeyTypes_, sortFlags_);
}

SortKey AbstractTopNRanker::inputSortKey(vector_size_t inputRow) const {
  return extractSortKey(decodedInput_, sortKeyChannels_, inputRow);
}

CompactRowValuePtr AbstractTopNRanker::encodeRow(vector_size_t inputRow) const {
  return encodeCompactRow(*encoder_, fixedRowSize_, inputRow);
}

void AbstractTopNRanker::emit(
    const CompactRowValuePtr& row,
    RowKind kind,
    int64_t rank) {
  // Unified isInRankRange gate (Flink AbstractTopNFunction#isInRankRange:
  // rank <= rankEnd && rank >= rankStart): every rank-bearing emission must
  // land inside the window - offset-window displacement chains and their
  // tail inserts drop the rows below rankStart here. Rank 0 marks the
  // no-rank-semantics paths (WithoutRowNumber) which the native side emits
  // ungated, so they pass through.
  if (rank != 0 && (rank < rankStart_ || rank > rankEnd_)) {
    return;
  }
  // The two emission forms never mix inside one batch: the row-bearing
  // classes emit stored rows only, AppendOnlyFirstNRanker input rows only.
  VELOX_CHECK_NOT_NULL(row, "A stored-row emission needs its row value");
  VELOX_CHECK(
      emissions_.empty() || emissions_.front().row != nullptr,
      "A batch cannot emit stored rows and input rows mixed");
  emissions_.push_back(EmitRow{row, kind, rank, 0});
}

void AbstractTopNRanker::emitInput(
    vector_size_t inputRow,
    RowKind kind,
    int64_t rank) {
  // The same range gate as emit(); the emission carries the input row
  // number instead of a stored row, and the materialization copies the
  // row out of the input columns (AppendOnlyFirstNRanker stores no row).
  if (rank != 0 && (rank < rankStart_ || rank > rankEnd_)) {
    return;
  }
  VELOX_CHECK(
      emissions_.empty() || emissions_.front().row == nullptr,
      "A batch cannot emit input rows and stored rows mixed");
  emissions_.push_back(EmitRow{nullptr, kind, rank, inputRow});
}

RowVectorPtr AbstractTopNRanker::buildEmitRowVector(
    const std::vector<EmitRow>& emissions,
    const RowVectorPtr& input) {
  // One decode for the whole batch: the emitted row values are restored
  // into fresh output columns (CompactRow::deserialize copies the strings
  // into the output's own string buffers), so nothing in the output refers
  // to the row values after this batch leaves the operator. Output row k
  // is emissions[k]. An input-row emission copies its columns straight out
  // of 'input' instead (the inputRowSer.copy mirror for a row that was
  // never stored) - with the same pool the string buffers are shared with
  // the input batch, which lives as long as the output record.
  const auto numRows = static_cast<vector_size_t>(emissions.size());
  const auto numInputCols = node_->inputType()->size();
  const bool fromInput = !emissions.empty() && emissions.front().row == nullptr;
  std::vector<VectorPtr> children;
  children.reserve(numInputCols + (outputRankNumber_ ? 1 : 0));
  if (fromInput) {
    VELOX_CHECK_NOT_NULL(input, "An input-row emission needs the input batch");
    for (column_index_t c = 0; c < numInputCols; ++c) {
      auto column = BaseVector::create(
          node_->inputType()->childAt(c), numRows, memoryPool());
      const auto& inputChild = input->childAt(c);
      for (vector_size_t k = 0; k < numRows; ++k) {
        column->copy(inputChild.get(), k, emissions[k].inputRow, 1);
      }
      children.push_back(std::move(column));
    }
  } else {
    std::vector<CompactRowValuePtr> values;
    values.reserve(emissions.size());
    for (const auto& emission : emissions) {
      values.push_back(emission.row);
    }
    const auto rows =
        decodeCompactRows(values, node_->inputType(), memoryPool());
    for (column_index_t c = 0; c < numInputCols; ++c) {
      children.push_back(rows->childAt(c));
    }
  }
  if (outputRankNumber_) {
    auto ranks = AlignedBuffer::allocate<int64_t>(numRows, memoryPool());
    auto* raw = ranks->asMutable<int64_t>();
    for (vector_size_t k = 0; k < numRows; ++k) {
      raw[k] = emissions[k].rank;
    }
    children.push_back(std::make_shared<FlatVector<int64_t>>(
        memoryPool(),
        BIGINT(),
        nullptr,
        numRows,
        std::move(ranks),
        std::vector<BufferPtr>{}));
  }
  return std::make_shared<RowVector>(
      memoryPool(), node_->outputType(), nullptr, numRows, std::move(children));
}

std::shared_ptr<FlatVector<int8_t>> AbstractTopNRanker::buildEmitRowKinds(
    const std::vector<EmitRow>& emissions) {
  const auto numRows = static_cast<vector_size_t>(emissions.size());
  auto kinds = AlignedBuffer::allocate<int8_t>(numRows, memoryPool());
  auto* raw = kinds->asMutable<int8_t>();
  for (vector_size_t k = 0; k < numRows; ++k) {
    raw[k] = static_cast<int8_t>(emissions[k].kind);
  }
  return std::make_shared<FlatVector<int8_t>>(
      memoryPool(),
      TINYINT(),
      nullptr,
      numRows,
      std::move(kinds),
      std::vector<BufferPtr>{});
}

} // namespace facebook::velox::stateful
