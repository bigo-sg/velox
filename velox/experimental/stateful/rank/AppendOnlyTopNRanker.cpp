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

#include <folly/Range.h>

#include "velox/buffer/Buffer.h"
#include "velox/experimental/stateful/EmptyOperator.h"
#include "velox/experimental/stateful/StreamElement.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::stateful {

namespace {

/// Fail-loud element serializer of the rank list state: a stored element is
/// a container row pointer - raw, non-owning, meaningful only inside the
/// operator that owns the RowContainer. This version has no checkpoint
/// plane (checkpoint/restore is out of scope for this version and a
/// restore leaves the rank state empty), so the serializer only satisfies
/// the ListStateDescriptor CHECK and fails loud on any actual use.
class RowPtrSerializer : public TypeSerializer<char*> {
 public:
  std::string schemaId() const override {
    return "row-container-row:v1";
  }

  std::string serialize(char* const& /*row*/) override {
    VELOX_FAIL(
        "Rank state rows are not serializable in this version "
        "(checkpoint/restore is out of scope for this version)");
  }

  char* deserialize(std::string_view /*str*/) override {
    VELOX_FAIL(
        "Rank state rows are not deserializable in this version "
        "(checkpoint/restore is out of scope for this version)");
  }
};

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
      sortFlags_(sortFlagsOf(*node_)),
      sortKeyLess_(nullptr, {}, {}) {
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
  StatefulOperator::initialize();
  // Stateless facilities: the row storage over the full input schema - all
  // input columns as nullable container key columns, the 2-parameter
  // constructor's exact shape - built once, before the first addInput; the
  // sort-key comparator binds to it and every fresh tree buffer is
  // copy-constructed from that comparator.
  container_ = std::make_unique<exec::RowContainer>(
      node_->inputType()->children(), memoryPool());
  sortKeyLess_ =
      TopNBuffer::SortKeyLess(container_.get(), sortKeyChannels_, sortFlags_);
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
  // Step 3: descriptor + the single typed handle: the TopN state stores
  // the admitted rows in a ListState of container row pointers - the
  // arrival-ordered source of truth (the tie order), write-through with
  // the buffers. The element serializer is the fail-loud RowPtrSerializer
  // (there is no checkpoint plane in this version).
  ListStateDescriptor<char*> descriptor(
      "rank-top-n", std::make_shared<RowPtrSerializer>(), memoryPool());
  listState_ =
      rankBackend_->getOrCreateListState<VoidNamespace, char*>(descriptor);
  // The TopN cache is created after the handle, before the first addInput:
  // a write-through bounded LRU over the list state - one slot per key,
  // the key count bound is lruCapacity_.
  cache_ = std::make_unique<Cache>(lruCapacity_);
  // Step 4: AggregatingState wiring does not apply (List handles have no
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

  // 3. Batch-decode every input column once; the stores, the
  // null-partition-key gate and the input side of every comparison read
  // through these.
  decodeInputBatch(inputVector);

  // 4/5. Row-granular semantics inside the batch: state resolution and
  // business logic run per row, changelog rows keep the batch's row order.
  // An offset rank range (hasOffset_) or the row-number column forces the
  // with-row-number algorithm because the without-number eviction cannot
  // filter inner ranks; the null-partition-key gate precedes every row's
  // work.
  for (vector_size_t i = 0; i < numRows; ++i) {
    checkPartitionKeyNotNull(i);
    if (outputRankNumber_ || hasOffset_) {
      processTopNWithRowNumber(keys[i], i);
    } else {
      processTopNWithoutRowNumber(keys[i], i);
    }
  }

  // 6. Assemble one changelog record for the whole batch and emit it; the
  // emission materializes fresh output columns (extractColumn copies,
  // strings land in the output's own string buffers), so nothing in the
  // output points back into the container rows afterwards.
  if (!emissions_.empty()) {
    auto output = std::make_shared<StreamRecord>(
        getPlanNodeId(),
        buildEmitRowVector(emissions_),
        buildEmitRowKinds(emissions_));
    pushOutput(std::move(output));
  }

  // 7. Batch boundary, three stages whose order does not commute: reclaim
  // the rows that left the window (after the emissions are materialized -
  // an emitted row is a raw pointer into the container), drop the
  // key-bytes memo (its key row views die with the batch), then let the
  // backend reclaim dead key rows.
  if (!pendingErases_.empty()) {
    container_->eraseRows(
        folly::Range<char**>(pendingErases_.data(), pendingErases_.size()));
    pendingErases_.clear();
  }
  keyBytes_.clear();
  rankBackend_->reclaim();
}

void AppendOnlyTopNRanker::close() {
  // Reverse construction order: the derived cache and state handles hold
  // raw row pointers, so they die before the container; the backend's key
  // table dies before the container rows too (key rows and state rows are
  // distinct containers); then the base class. The operator-level close()
  // is idempotent (the task closes the chain again when it is destroyed)
  // and may also run before initializeStateBackend() built the state
  // facilities (a failed initialization); releasing an owner that is
  // already null is a no-op.
  cache_.reset();
  listState_.reset();
  keySerializer_.reset();
  keySelector_.reset();
  // The backend is closed explicitly before it is released: its
  // destructor does not close it. The guard covers an operator-level
  // close() that finds no backend to close - a repeated close() (the
  // first one released it) or one that ran before
  // initializeStateBackend() assigned it.
  if (rankBackend_) {
    rankBackend_->close();
  }
  rankBackend_.reset();
  container_.reset();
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
  // (decode transparently loads lazy children); storeRow, the
  // null-partition-key gate and the input side of every comparison read
  // these.
  const auto numCols = node_->inputType()->size();
  decodedInput_.resize(numCols);
  for (column_index_t c = 0; c < numCols; ++c) {
    decodedInput_[c].decode(*input->childAt(c));
  }
}

void AppendOnlyTopNRanker::checkPartitionKeyNotNull(
    vector_size_t inputRow) const {
  // Flink keys null keys as one group; this version fails loud instead
  // (TODO: decide in a follow-up version whether to align with Flink's
  // null-key grouping).
  for (const auto channel : node_->keyedStateSpec()->keyChannels()) {
    if (decodedInput_[channel].isNullAt(inputRow)) {
      VELOX_UNSUPPORTED(
          "Rank operator does not support a null partition key (row {})",
          inputRow);
    }
  }
}

char* AppendOnlyTopNRanker::storeRow(vector_size_t inputRow) {
  // The inputRowSer.copy mirror: one container row over the full input
  // schema, never borrowing from the input batch - variable-width values
  // copy into the container's own string heap.
  char* row = container_->newRow();
  const auto numInputCols = node_->inputType()->size();
  for (column_index_t c = 0; c < numInputCols; ++c) {
    container_->store(decodedInput_[c], inputRow, row, static_cast<int32_t>(c));
  }
  return row;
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
  // Miss: lazy rebuild - the stored list replays through upper_bound
  // insertion, sort-key order is restored by the comparator, arrival order
  // of ties by the list order (the state stores, the buffer orders).
  // Eviction never loses the facts: the list state holds every row
  // (write-through), so any evicted key replays the same.
  auto buffer = std::make_unique<Buffer>(ranker.sortKeyLess_);
  for (const auto& stored : ranker.listState_->get(key, ranker.ns_)) {
    TopNBuffer::insert(*buffer, stored);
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
  // The row stores only after the range check admitted it - Flink copies
  // through inputRowSer.copy at the same position. The entry is written to
  // the state immediately and the tree buffer and the state list share the
  // same row pointer (write-through).
  char* row = storeRow(inputRow);
  listState_->add(key, ns_, row);
  const auto insertIt = TopNBuffer::insert(buffer, row);

  // Displacement chain of AppendOnlyTopNFunction#processElementWithRowNumber:
  // each row after the new one is pushed one rank down, the pair
  // (-U old holder, +U new holder) emitted per rank while inside the range.
  // The rank of the new row is its predecessor count plus one; the walk
  // stops at the window end, where the tail holder of an open rank takes
  // the +I (window not full yet).
  int64_t currentRank =
      static_cast<int64_t>(std::distance(buffer.begin(), insertIt)) + 1;
  const char* currentRow = row;
  for (auto it = std::next(insertIt);
       it != buffer.end() && currentRank <= rankEnd_;
       ++it) {
    const char* prevRow = *it;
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
  // leave the tree and the state list; their container rows are reclaimed
  // at the batch boundary (Flink keeps one ghost row past the walk instead
  // - never emitted, never readmitted, so the changelog is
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
  char* row = storeRow(inputRow);
  listState_->add(key, ns_, row);
  TopNBuffer::insert(buffer, row);

  // AppendOnlyTopNFunction#processElementWithoutRowNumber: over capacity,
  // evict the last row (-D) and emit the new row (+I); when the evicted row
  // is the input row itself, nothing is emitted. The evicted row's storage
  // is reclaimed at the batch boundary, after the -D emission is
  // materialized.
  if (static_cast<int64_t>(buffer.size()) > rankEnd_) {
    const auto worstIt = std::prev(buffer.end());
    const char* last = *worstIt;
    buffer.erase(worstIt);
    rewriteListState(key, buffer);
    pendingErases_.push_back(const_cast<char*>(last));
    if (sameStoredRow(row, last)) {
      return;
    }
    emit(last, RowKind::DELETE, 0);
  }
  emit(row, RowKind::INSERT, 0);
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
  const int cmp = compareSortKeys(inputRow, *buffer.rbegin());
  if (cmp < 0) {
    return true;
  }
  return static_cast<int64_t>(buffer.size()) < rankEnd_;
}

int AppendOnlyTopNRanker::compareSortKeys(
    vector_size_t inputRow,
    const char* stored) const {
  // The channel walk, null ordering and typed compare are the
  // RowContainer semantics: the row-vs-decoded compare returns from the
  // stored row's point of view, so the caller's input-row orientation
  // flips the sign per column; the null terminal value is not flipped by
  // descending order on either side.
  for (size_t i = 0; i < sortKeyChannels_.size(); ++i) {
    const int result = container_->compare(
        stored,
        container_->columnAt(sortKeyChannels_[i]),
        decodedInput_[sortKeyChannels_[i]],
        inputRow,
        sortFlags_[i]);
    if (result != 0) {
      return -result;
    }
  }
  return 0;
}

void AppendOnlyTopNRanker::truncateOutOfWindow(
    const StateKeyHandle& key,
    Buffer& buffer) {
  auto firstErased = std::next(buffer.begin(), static_cast<int64_t>(rankEnd_));
  for (auto it = firstErased; it != buffer.end(); ++it) {
    pendingErases_.push_back(const_cast<char*>(*it));
  }
  buffer.erase(firstErased, buffer.end());
  rewriteListState(key, buffer);
}

void AppendOnlyTopNRanker::rewriteListState(
    const StateKeyHandle& key,
    const Buffer& buffer) {
  // The list is rewritten in the tree's order; full sort-key ties keep
  // their arrival-relative order because the tree preserved it (the
  // replay produces the same tree from the same list).
  listState_->remove(key, ns_);
  for (const auto* stored : buffer) {
    listState_->add(key, ns_, const_cast<char*>(stored));
  }
}

void AppendOnlyTopNRanker::emit(const char* row, RowKind kind, int64_t rank) {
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
  // Columnar emission decode: every column extracts into a fresh output
  // vector out of the stored rows (RowContainer extractColumn copies;
  // strings land in the output's own string buffers), so nothing in the
  // output points back into the container rows after this batch leaves
  // the operator.
  const auto numRows = static_cast<vector_size_t>(emissions.size());
  const auto numInputCols = node_->inputType()->size();
  std::vector<const char*> rows;
  rows.reserve(emissions.size());
  for (const auto& emission : emissions) {
    rows.push_back(emission.row);
  }
  std::vector<VectorPtr> children;
  children.reserve(numInputCols + (outputRankNumber_ ? 1 : 0));
  for (column_index_t c = 0; c < numInputCols; ++c) {
    auto column = BaseVector::create(
        node_->inputType()->childAt(c), numRows, memoryPool());
    container_->extractColumn(
        rows.data(), numRows, static_cast<int32_t>(c), column);
    children.push_back(std::move(column));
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
