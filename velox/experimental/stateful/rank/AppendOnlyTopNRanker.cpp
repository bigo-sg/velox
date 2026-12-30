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
#include "velox/experimental/stateful/rank/AppendOnlyTopNRanker.h"

#include <algorithm>
#include <iterator>

#include "velox/buffer/Buffer.h"
#include "velox/experimental/stateful/EmptyOperator.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::stateful {

namespace {

/// The plan node of the wrapped EmptyOperator placeholder: non-null before
/// the placeholder dereferences it (fail loud instead of a null access).
const std::shared_ptr<const core::PlanNode>& requirePlanNode(
    const std::shared_ptr<const core::PlanNode>& node) {
  VELOX_CHECK(node != nullptr, "AppendOnlyTopNRanker needs a plan node");
  return node;
}

/// Casts the plan node to the StreamTopNNode this operator is built from
/// (the planner dispatches on it); anything else fails loud.
std::shared_ptr<const StreamTopNNode> asStreamTopNNode(
    const std::shared_ptr<const core::PlanNode>& node) {
  auto topNNode = std::dynamic_pointer_cast<const StreamTopNNode>(node);
  VELOX_CHECK(
      topNNode != nullptr,
      "AppendOnlyTopNRanker expects a StreamTopNNode plan node, got {}",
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

AppendOnlyTopNRanker::AppendOnlyTopNRanker(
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
      sortKeyLess_(sortKeyTypes_, sortFlags_),
      fixedRowSize_(row::CompactRow::fixedRowSize(node_->inputType())) {
  // Plan constraints pinned at construction.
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
  // TopN only: the Top1 native branch (Flink FastTop1Function semantics)
  // is out of this version's boundary - the translation rejects it and
  // this CHECK is the defense in depth.
  VELOX_CHECK(
      !(rankStart_ == 1 && rankEnd_ == 1),
      "Top1 (rank range [1,1]) is not supported in this version");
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

void AppendOnlyTopNRanker::initialize() {
  // Stateless facilities only: the rank state is built in
  // initializeStateBackend() (step 3).
  StatefulOperator::initialize();
}

void AppendOnlyTopNRanker::initializeStateBackend(StateBackend* stateBackend) {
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
  // Step 3: descriptor + the single typed handle: the TopN state is the
  // "rank-top-n" list state of row values - every admitted row is one
  // CompactRow value in the list of its key, in arrival order (the source
  // of truth and the tie order), write-through with the buffers. The value
  // serializer names the input row type, so a checkpoint of another row
  // type is refused at restore.
  const auto& inputType = node_->inputType();
  ListStateDescriptor<CompactRowValuePtr> descriptor(
      "rank-top-n", makeCompactRowValueSerializer(inputType), memoryPool());
  listState_ =
      rankBackend_->getOrCreateListState<VoidNamespace, CompactRowValuePtr>(
          descriptor);
  // The TopN cache is created after the handle, before the first addInput:
  // a write-through bounded LRU over the list state - one slot per key,
  // the key count bound is lruCapacity_.
  cache_ = std::make_unique<Cache>(lruCapacity_);
  // Step 4: AggregatingState wiring does not apply (the list state has no
  // accumulator layout).
  // Step 5: forward to the base class (targets).
  StatefulOperator::initializeStateBackend(stateBackend);
}

void AppendOnlyTopNRanker::beginRestore() {
  // The rank backend is outside the base class slot, so the base
  // implementation would leave it in the registering phase; advance it
  // here first, then let the base implementation forward the walk.
  rankBackend_->beginRestore();
  StatefulOperator::beginRestore();
}

void AppendOnlyTopNRanker::completeRestore() {
  // The closing half of the lifecycle pair; the backend is running
  // afterwards, whether or not a checkpoint restored anything (the rank
  // state never does - it is not in the walk).
  rankBackend_->completeRestore();
  StatefulOperator::completeRestore();
}

void AppendOnlyTopNRanker::addInput(StreamElementPtr input) {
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

  // 3. Batch-decode every input column once; the stores and the input
  // side of every comparison read through these.
  decodeInputBatch(inputVector);

  // 4/5. Row-granular semantics inside the batch: state resolution and
  // business logic run per row, changelog rows keep the batch's row order.
  // An offset rank range (hasOffset_) or the row-number column forces the
  // with-row-number algorithm because the without-number eviction cannot
  // filter inner ranks.
  for (vector_size_t i = 0; i < numRows; ++i) {
    if (outputRankNumber_ || hasOffset_) {
      processTopNWithRowNumber(keys[i], i);
    } else {
      processTopNWithoutRowNumber(keys[i], i);
    }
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
        buildEmitRowVector(emissions_),
        buildEmitRowKinds(emissions_));
    pushOutput(std::move(output));
    emissions_.clear();
  }

  // 7. Batch boundary, two stages whose order does not commute: drop the
  // key-bytes memo (its key row views die with the batch), then let the
  // backend reclaim the dead key rows (a key whose last entry was removed).
  keyBytes_.clear();
  rankBackend_->reclaim();
}

void AppendOnlyTopNRanker::close() {
  // Reverse construction order: the planned emissions and the batch
  // encoder (they refer to row values and to the last input batch), then
  // the derived cache and the state handle (the tree buffers share the
  // row values with the state entries), then the key serializer and
  // selector, then the backend - closed explicitly before it is released,
  // since its destructor does not close it; its storages hold the state
  // entries, so the row values go with it. The guard covers an
  // operator-level close() that finds no backend to close - a repeated
  // close() (the first one released it) or one that ran before
  // initializeStateBackend() assigned it; releasing an owner that is
  // already null is a no-op. Then the base class.
  emissions_.clear();
  encoder_.reset();
  cache_.reset();
  listState_.reset();
  keySerializer_.reset();
  keySelector_.reset();
  if (rankBackend_) {
    rankBackend_->close();
  }
  rankBackend_.reset();
  StatefulOperator::close();
}

void AppendOnlyTopNRanker::checkInputRowKinds(
    const StreamRecord& record) const {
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

void AppendOnlyTopNRanker::decodeInputBatch(const RowVectorPtr& input) {
  // One DecodedVector per input column, decoded once for the whole batch
  // (decode transparently loads lazy children); the stores and the input
  // side of every comparison read these. A null partition key is a key
  // like any other here: the key probe groups the rows of a null key (or
  // of a key with null columns) together, the way Flink's keyBy does.
  const auto numCols = node_->inputType()->size();
  decodedInput_.resize(numCols);
  for (column_index_t c = 0; c < numCols; ++c) {
    decodedInput_[c].decode(*input->childAt(c));
  }
  // One row encoder per batch: CompactRow decodes the input columns on
  // its own (the second read of the batch), and every admitted row is
  // serialized through it once.
  encoder_ = std::make_unique<row::CompactRow>(input);
}

CompactRowValuePtr AppendOnlyTopNRanker::encodeRow(
    vector_size_t inputRow) const {
  return encodeCompactRow(*encoder_, fixedRowSize_, inputRow);
}

const std::string& AppendOnlyTopNRanker::keyBytesFor(
    const StateKeyHandle& key) {
  // One serialization per distinct key per batch: the memo is keyed by the
  // batch key handle (its hash and its exact key equality), valid within
  // the batch only.
  const auto it = keyBytes_.find(key);
  if (it != keyBytes_.end()) {
    return it->second;
  }
  return keyBytes_.emplace(key, keySerializer_->serialize(key)).first->second;
}

AppendOnlyTopNRanker::CachePin::CachePin(
    AppendOnlyTopNRanker& ranker,
    const StateKeyHandle& key)
    : cache_(*ranker.cache_), keyBytes_(ranker.keyBytesFor(key)) {
  buffer_ = cache_.get(keyBytes_);
  if (buffer_ != nullptr) {
    // Hit: pinned and moved to the most-recent end by get().
    return;
  }
  // Miss: lazy rebuild - the stored row values of the key are decoded in
  // one call (at most rankEnd rows), their sort keys are read off the
  // decoded columns, and the entries replay through upper_bound insertion:
  // sort-key order is restored by the comparator, arrival order of ties by
  // the list's order (the state stores, the buffer orders). An empty list
  // builds an empty buffer without a decode. Eviction never loses the
  // facts: the state entry holds every row value (write-through), so any
  // evicted key replays the same.
  const auto stored = ranker.listState_->get(key, ranker.ns_);
  auto buffer = std::make_unique<Buffer>(ranker.sortKeyLess_);
  if (!stored.empty()) {
    const auto rows = decodeCompactRows(
        stored, ranker.node_->inputType(), ranker.memoryPool());
    const auto sortKeys = extractSortKeys(rows, ranker.sortKeyChannels_);
    for (size_t i = 0; i < stored.size(); ++i) {
      TopNBuffer::insert(
          *buffer,
          std::make_shared<const TopNBuffer::Entry>(
              TopNBuffer::Entry{stored[i], sortKeys[i]}));
    }
  }
  Buffer* const raw = buffer.get();
  // One slot per key; the capacity unit is the key count. The two failure
  // causes of addPinned are unreachable under this protocol (the key is
  // absent because get() just missed, and no other pin is held while this
  // scope runs so pinnedSize + 1 <= lruCapacity >= 1), so the return value
  // is only CHECKed to fail loud. On failure the cache takes no ownership:
  // the local unique_ptr destroys the buffer before the CHECK unwinds.
  VELOX_CHECK(
      cache_.addPinned(keyBytes_, raw, 1),
      "AppendOnlyTopNRanker cache addPinned failed for a key get() missed");
  (void)buffer.release(); // the cache owns the buffer now
  buffer_ = raw;
}

AppendOnlyTopNRanker::CachePin::~CachePin() {
  cache_.release(keyBytes_);
}

void AppendOnlyTopNRanker::processTopNWithRowNumber(
    const StateKeyHandle& key,
    vector_size_t inputRow) {
  CachePin pin(*this, key);
  Buffer& buffer = pin.buffer();
  // checkSortKeyInBufferRange (Flink TopNBuffer): empty buffer, strictly
  // better than the worst sort key, or buffer not full yet.
  if (!checkRange(inputRow, buffer)) {
    return;
  }
  // The row is stored only after the range check admitted it - Flink copies
  // through inputRowSer.copy at the same position. The input row is encoded
  // into a row value and appended to the key's list (the backend holds the
  // row, as Flink's dataState does); the tree buffer entry and the state
  // entry share the same value (write-through), the entry keeping a copy
  // of the row's sort key.
  const auto value = encodeRow(inputRow);
  listState_->add(key, ns_, value);
  const auto insertIt = TopNBuffer::insert(
      buffer,
      std::make_shared<const TopNBuffer::Entry>(TopNBuffer::Entry{
          value, extractSortKey(decodedInput_, sortKeyChannels_, inputRow)}));

  // Displacement chain of AppendOnlyTopNFunction#processElementWithRowNumber:
  // each row after the new one is pushed one rank down, the pair
  // (-U old holder, +U new holder) emitted per rank while inside the range.
  // The rank of the new row is its predecessor count plus one; the walk
  // stops at the window end, where the tail holder of an open rank takes
  // the +I (window not full yet).
  int64_t currentRank =
      static_cast<int64_t>(std::distance(buffer.begin(), insertIt)) + 1;
  CompactRowValuePtr currentRow = value;
  for (auto it = std::next(insertIt);
       it != buffer.end() && currentRank <= rankEnd_;
       ++it) {
    const auto prevRow = (*it)->row;
    if (generateUpdateBefore_) {
      emit(prevRow, RowKind::UPDATE_BEFORE, currentRank);
    }
    emit(currentRow, RowKind::UPDATE_AFTER, currentRank);
    currentRow = prevRow;
    ++currentRank;
  }
  if (currentRank <= rankEnd_) {
    emit(currentRow, RowKind::INSERT, currentRank);
  }
  // Truncation of the out-of-window rows: the rows past the window end
  // leave the tree and the state entry, and their values are released
  // with their last reference (Flink keeps one ghost row past the walk
  // instead - never emitted, never readmitted, so the changelog is
  // indistinguishable).
  if (static_cast<int64_t>(buffer.size()) > rankEnd_) {
    truncateOutOfWindow(key, buffer);
  }
}

void AppendOnlyTopNRanker::processTopNWithoutRowNumber(
    const StateKeyHandle& key,
    vector_size_t inputRow) {
  CachePin pin(*this, key);
  Buffer& buffer = pin.buffer();
  if (!checkRange(inputRow, buffer)) {
    return;
  }
  const auto value = encodeRow(inputRow);
  listState_->add(key, ns_, value);
  const auto entry =
      std::make_shared<const TopNBuffer::Entry>(TopNBuffer::Entry{
          value, extractSortKey(decodedInput_, sortKeyChannels_, inputRow)});
  TopNBuffer::insert(buffer, entry);

  // AppendOnlyTopNFunction#processElementWithoutRowNumber: over capacity,
  // evict the last row (-D) and emit the new row (+I); when the evicted row
  // is the input row itself, nothing is emitted. The evicted entry leaves
  // the tree here and the state entry with the rewrite below; its value
  // lives on through this scope and the -D emission, and is released with
  // the batch's emissions once they are materialized.
  if (static_cast<int64_t>(buffer.size()) > rankEnd_) {
    const auto worstIt = std::prev(buffer.end());
    const auto last = *worstIt;
    buffer.erase(worstIt);
    rewriteListState(key, buffer);
    if (sameStoredRow(entry, last)) {
      return;
    }
    emit(last->row, RowKind::DELETE, 0);
  }
  emit(value, RowKind::INSERT, 0);
}

bool AppendOnlyTopNRanker::checkRange(
    vector_size_t inputRow,
    const Buffer& buffer) const {
  if (buffer.empty()) {
    return true;
  }
  // checkSortKeyInBufferRange: strictly better than the worst sort key
  // (*rbegin(), the lastEntry of the Flink tree) passes; ties on a full
  // buffer are rejected.
  const int cmp = compareSortKeys(
      extractSortKey(decodedInput_, sortKeyChannels_, inputRow),
      (*buffer.rbegin())->sortKey);
  if (cmp < 0) {
    return true;
  }
  return static_cast<int64_t>(buffer.size()) < rankEnd_;
}

int AppendOnlyTopNRanker::compareSortKeys(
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

void AppendOnlyTopNRanker::truncateOutOfWindow(
    const StateKeyHandle& key,
    Buffer& buffer) {
  // The rows past the window end leave the tree; the list is rewritten
  // from what remains, so the out-of-window values are held by nothing of
  // the state afterwards and are released with their last reference.
  buffer.erase(
      std::next(buffer.begin(), static_cast<int64_t>(rankEnd_)), buffer.end());
  rewriteListState(key, buffer);
}

void AppendOnlyTopNRanker::rewriteListState(
    const StateKeyHandle& key,
    const Buffer& buffer) {
  // The list is rewritten in the tree's order; full sort-key ties keep
  // their arrival-relative order because the tree preserved it (the
  // replay produces the same tree from the same list). remove() drops the
  // entry alone and every row value that remains is appended again - a
  // shared pointer each, no byte is copied.
  listState_->remove(key, ns_);
  for (const auto& entry : buffer) {
    listState_->add(key, ns_, entry->row);
  }
}

void AppendOnlyTopNRanker::emit(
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
  emissions_.push_back(EmitRow{row, kind, rank});
}

RowVectorPtr AppendOnlyTopNRanker::buildEmitRowVector(
    const std::vector<EmitRow>& emissions) {
  // One decode for the whole batch: the emitted row values are restored
  // into fresh output columns (CompactRow::deserialize copies the strings
  // into the output's own string buffers), so nothing in the output refers
  // to the row values after this batch leaves the operator. Output row k
  // is emissions[k].
  const auto numRows = static_cast<vector_size_t>(emissions.size());
  const auto numInputCols = node_->inputType()->size();
  std::vector<CompactRowValuePtr> values;
  values.reserve(emissions.size());
  for (const auto& emission : emissions) {
    values.push_back(emission.row);
  }
  const auto rows = decodeCompactRows(values, node_->inputType(), memoryPool());
  std::vector<VectorPtr> children;
  children.reserve(numInputCols + (outputRankNumber_ ? 1 : 0));
  for (column_index_t c = 0; c < numInputCols; ++c) {
    children.push_back(rows->childAt(c));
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

std::shared_ptr<FlatVector<int8_t>> AppendOnlyTopNRanker::buildEmitRowKinds(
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
