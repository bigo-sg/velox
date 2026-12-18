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

#include <folly/Range.h>
#include <folly/ScopeGuard.h>

#include <cstdint>
#include <memory>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "velox/common/base/BitUtil.h"
#include "velox/common/base/Exceptions.h"
#include "velox/common/memory/ByteStream.h"
#include "velox/exec/Aggregate.h"
#include "velox/exec/RowContainer.h"
#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/NamespaceSerializer.h"
#include "velox/experimental/stateful/state/State.h"
#include "velox/experimental/stateful/state/StateDescriptor.h"
#include "velox/experimental/stateful/state/heap/StateTable.h"
#include "velox/serializers/PrestoSerializer.h"
#include "velox/type/Type.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::stateful {

/// AggregatingState on the heap storage: the value is a char* row of a
/// value RowContainer in accumulator layout, built from the descriptor's
/// accumulator array, followed by the operator-owned plain columns the
/// descriptor declares (a record counter, for instance), so that aggregate
/// functions read and write their slots in place (the same layout
/// HashAggregation rows use). At construction the state wires the
/// descriptor's aggregate functions to that layout - allocator and row
/// offsets - so the functions are ready for the first rows() call; this is
/// the only thing the state does with the functions. On a miss the state
/// materializes a fresh row, writes the operator columns' declared initial
/// values, inserts the row into the state table, and constructs the
/// accumulators through the descriptor's init callback - one batched call
/// per rows() batch of misses (the operator wraps
/// Aggregate::initializeNewGroups over its own aggregates). The state never
/// orchestrates accumulation. Relevant to Flink HeapAggregatingState.
/// The namespace dimension rides the runtime Namespace contract: methods
/// take the namespace base type, the backend hands the state its namespace
/// serializer at creation, and the state admits only namespaces of its
/// serializer's kind (see StateStorage::checkNamespace).
///
/// Checkpoint layout of one entry's payload: per accumulator one
/// length-prefixed Presto frame (extractForSpill), then, per operator
/// column, one raw 8-byte little-endian int64; restore reads the
/// accumulators back through init + merge and backfills the operator
/// columns afterwards, and fails loud on trailing bytes.
class HeapAggregatingState : public AggregatingState {
 public:
  HeapAggregatingState(
      std::shared_ptr<StateTable<char*>> stateTable,
      const AggregatingStateDescriptor& descriptor,
      std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer,
      std::shared_ptr<NamespaceSerializer> nsSerializer)
      : AggregatingState(std::move(nsSerializer)),
        stateTable_(std::move(stateTable)),
        valueRows_(std::make_unique<exec::RowContainer>(
            // No key columns: keys live in the backend's heap key space and the
            // value rows host the accumulators and the operator columns.
            std::vector<TypePtr>{},
            true,
            descriptor.accumulators(),
            descriptor.operatorColumnTypes(),
            false,
            false,
            false,
            false,
            descriptor.memoryPool())),
        initializeRows_(descriptor.initializeRows()),
        mergeRow_(descriptor.mergeRow()),
        pool_(descriptor.memoryPool()),
        keySerializer_(std::move(keySerializer)),
        operatorColumnInitialValues_(descriptor.operatorColumnInitialValues()) {
    // Wire each aggregate function to its accumulator column: the string
    // allocator and the row offsets are this container's, so addRawInput on
    // a row handle works from the first rows() call. The wiring lives on
    // the function object itself, which is why a function instance belongs
    // to one state at a time (see AggregatingStateDescriptor::aggregates_).
    const auto& aggregates = descriptor.aggregates();
    for (size_t i = 0; i < aggregates.size(); ++i) {
      aggregates[i]->setAllocator(&valueRows_->stringAllocator());
      const auto column = valueRows_->columnAt(static_cast<int32_t>(i));
      aggregates[i]->setOffsets(
          column.offset(),
          column.nullByte(),
          column.nullMask(),
          column.initializedByte(),
          column.initializedMask(),
          valueRows_->rowSizeOffset());
    }
    // The operator columns follow the accumulators in the row: one offset
    // and null flag each, resolved once here.
    for (size_t i = 0; i < operatorColumnInitialValues_.size(); ++i) {
      const auto column =
          valueRows_->columnAt(static_cast<int32_t>(aggregates.size() + i));
      operatorColumnOffsets_.push_back(column.offset());
      operatorColumnNullBytes_.push_back(column.nullByte());
      operatorColumnNullMasks_.push_back(column.nullMask());
    }
    setMeta(StateMeta::aggregating(descriptor, *nsSerializer_));
  }

  bool get(
      const StateKeyHandle& key,
      const Namespace& ns,
      const RowCallback& read) override {
    checkNamespace(ns);
    if (auto* value = stateTable_->get(key, ns)) {
      read(value);
      return true;
    }
    return false;
  }

  void add(
      const StateKeyHandle& key,
      const Namespace& ns,
      const RowCallback& update) override {
    checkNamespace(ns);
    char* result = newOperatorRow();
    auto cleanup = folly::makeGuard([&] { eraseRow(result); });
    initializeRows_(&result, 1);
    if (auto* current = stateTable_->get(key, ns)) {
      mergeFromRow(result, current);
    }
    update(result);
    replaceRow(key, ns, result);
    cleanup.dismiss();
  }

  void mergeNamespaces(
      const StateKeyHandle& key,
      const Namespace& target,
      folly::Range<const Namespace* const*> sources,
      const MergeOperatorColumn& mergeOperatorColumn) override {
    checkNamespace(target);
    const auto distinctSources = distinctMergeSources(sources);
    if (distinctSources.empty()) {
      return;
    }
    char* result = newOperatorRow();
    auto cleanup = folly::makeGuard([&] { eraseRow(result); });
    initializeRows_(&result, 1);
    bool foundSource = false;
    bool targetIsSource = false;
    std::vector<const Namespace*> removedSources;
    for (const auto* source : distinctSources) {
      const bool isTarget = source->equals(target);
      targetIsSource |= isTarget;
      if (auto* sourceRow = stateTable_->get(key, *source)) {
        mergeFromRow(
            result, sourceRow, foundSource ? &mergeOperatorColumn : nullptr);
        foundSource = true;
        if (!isTarget) {
          removedSources.push_back(source);
        }
      }
    }
    if (removedSources.empty()) {
      return;
    }
    if (!targetIsSource) {
      if (auto* targetRow = stateTable_->get(key, target)) {
        mergeFromRow(result, targetRow, &mergeOperatorColumn);
      }
    }
    replaceRow(key, target, result);
    cleanup.dismiss();
    for (const auto* source : removedSources) {
      remove(key, *source);
    }
  }

  void rows(
      folly::Range<const StateKeyHandle*> keys,
      const Namespace& ns,
      char** outRows,
      bool* created) override {
    checkNamespace(ns);
    // One clone for the whole batch: every key of the call shares it.
    const auto nsPtr = nsCache_.shared(ns);
    std::vector<char*> newRows;
    for (size_t i = 0; i < keys.size(); ++i) {
      if (char* value = stateTable_->get(keys[i], ns)) {
        outRows[i] = value;
        if (created) {
          created[i] = false;
        }
        continue;
      }
      char* row = newOperatorRow();
      stateTable_->put(keys[i], nsPtr, row);
      outRows[i] = row;
      if (created) {
        created[i] = true;
      }
      newRows.push_back(row);
    }
    if (!newRows.empty()) {
      initializeRows_(newRows.data(), newRows.size());
    }
  }

  char* row(const StateKeyHandle& key, const Namespace& ns) override {
    checkNamespace(ns);
    if (char* value = stateTable_->get(key, ns)) {
      return value;
    }
    char* newRow = newOperatorRow();
    initializeRows_(&newRow, 1);
    stateTable_->put(key, nsCache_.shared(ns), newRow);
    return newRow;
  }

  /// The value RowContainer holding the accumulator rows. Not part of the
  /// state interface: operators treat the rows() handles as opaque, and the
  /// container is reachable for the heap storage's own bookkeeping (tests
  /// read its row count, the checkpoint plane serializes its rows).
  exec::RowContainer* valueRows() {
    return valueRows_.get();
  }

  void remove(const StateKeyHandle& key, const Namespace& ns) override {
    checkNamespace(ns);
    // The accumulator row lives in the value container, not in the state
    // table: return it before dropping the entry (a miss removes nothing).
    if (char* valueRow = stateTable_->get(key, ns)) {
      eraseRow(valueRow);
    }
    stateTable_->remove(key, ns);
  }

  void clear() override {
    // The table clear reports every dropped entry to the key-row
    // bookkeeping; the container clear then frees all accumulator rows.
    stateTable_->clear();
    valueRows_->clear();
    nsCache_.reset();
  }

  int32_t numOperatorColumns() const override {
    return static_cast<int32_t>(operatorColumnOffsets_.size());
  }

  int64_t readOperatorColumn(const char* row, int32_t column) const override {
    checkOperatorColumn(column);
    return *reinterpret_cast<const int64_t*>(
        row + operatorColumnOffsets_[column]);
  }

  void writeOperatorColumn(char* row, int32_t column, int64_t value) override {
    checkOperatorColumn(column);
    *reinterpret_cast<int64_t*>(row + operatorColumnOffsets_[column]) = value;
    // An operator column is never null: the write makes it non-null.
    bits::clearBit(
        row + operatorColumnNullBytes_[column],
        operatorColumnNullMasks_[column]);
  }

  // Synchronous snapshots only: entries are serialized inline while the
  // caller guarantees no concurrent mutation. The copy-on-write machinery
  // in StateMap does not copy values (see the deep-copy TODO in
  // StateMap::get), so an asynchronous snapshot could observe partially
  // updated values; enabling one requires implementing the value copy
  // first. The snapshot object releases its version on destruction, so a
  // serializer that throws mid-loop leaves no open version behind.
  void snapshotKeyGroup(int32_t keyGroupId, CheckpointWriter& writer) override {
    auto& map =
        stateTable_->stateMapForKeyGroup(static_cast<uint32_t>(keyGroupId));
    auto snapshot = map.createSnapshot();
    const auto countPosition = writer.writeInt32Placeholder();
    int32_t entryCount = 0;
    for (const auto& head : snapshot.heads) {
      for (auto entry = head; entry != nullptr; entry = entry->next_) {
        writeEntryFrames(
            writer,
            nsSerializer_->serialize(*entry->namespace_),
            keySerializer_->serialize(entry->key_),
            serializeRow(entry->state_));
        ++entryCount;
      }
    }
    writer.patchInt32(countPosition, entryCount);
  }

  void restoreEntry(int32_t keyGroupId, CheckpointReader& reader) override {
    const auto frames = readEntryFrames(reader);
    const auto ns = nsSerializer_->deserialize(frames.ns);
    const auto key = keySerializer_->deserialize(frames.key);
    checkEntryKeyGroup(key, keyGroupId);
    // Decode the payload into one-row intermediate columns, then rebuild the
    // row exactly like a spilled-input merge: construct fresh accumulators,
    // then merge the intermediates in (there is no byte-level inverse -
    // accumulator slots hold live objects). The operator columns follow
    // the accumulator frames and are backfilled last.
    const size_t numAccumulators = valueRows_->accumulators().size();
    std::vector<VectorPtr> columns;
    columns.reserve(numAccumulators);
    size_t offset = 0;
    for (const auto& accumulator : valueRows_->accumulators()) {
      VELOX_CHECK_LE(
          offset + sizeof(uint32_t),
          frames.payload.size(),
          "Corrupt checkpoint: truncated accumulator column frame");
      const auto size = littleEndianValue<uint32_t>(
          frames.payload.substr(offset, sizeof(uint32_t)));
      offset += sizeof(uint32_t);
      VELOX_CHECK_LE(
          offset + size,
          frames.payload.size(),
          "Corrupt checkpoint: truncated accumulator column frame");
      const auto data = frames.payload.substr(offset, size);
      offset += size;
      ByteRange range{
          reinterpret_cast<uint8_t*>(const_cast<char*>(data.data())),
          static_cast<int64_t>(size),
          0};
      BufferInputStream stream(std::vector<ByteRange>{{range}});
      VectorPtr column;
      serde_.deserializeSingleColumn(
          &stream, pool_, accumulator.spillType(), &column, nullptr);
      columns.push_back(std::move(column));
    }
    std::vector<int64_t> operatorColumns(operatorColumnOffsets_.size());
    for (auto& value : operatorColumns) {
      VELOX_CHECK_LE(
          offset + sizeof(int64_t),
          frames.payload.size(),
          "Corrupt checkpoint: truncated operator column frame");
      value = littleEndianValue<int64_t>(
          frames.payload.substr(offset, sizeof(int64_t)));
      offset += sizeof(int64_t);
    }
    // Everything the payload holds has been consumed: a longer payload is
    // a layout this build does not know, not something to skip.
    VELOX_CHECK_EQ(
        offset,
        frames.payload.size(),
        "Corrupt checkpoint: trailing bytes in an accumulator payload");

    char* row = newOperatorRow();
    initializeRows_(&row, 1);
    mergeRow_(row, columns);
    for (size_t i = 0; i < operatorColumns.size(); ++i) {
      writeOperatorColumn(row, static_cast<int32_t>(i), operatorColumns[i]);
    }
    // Last write wins on a duplicate restore, as in Flink; the row the put
    // replaces goes back to the value container instead of leaking.
    if (char* valueRow = stateTable_->get(key, *ns)) {
      valueRows_->eraseRows(folly::Range<char**>(&valueRow, 1));
    }
    // The deserialized namespace is already the owned clone the entry
    // stores; passing it by reference would clone it a second time.
    stateTable_->put(key, ns, row);
  }

  std::string valueSchemaId() const {
    return metadata().valueSchemaId;
  }

 private:
  void eraseRow(char* row) {
    valueRows_->eraseRows(folly::Range<char**>(&row, 1));
  }

  void replaceRow(
      const StateKeyHandle& key,
      const Namespace& ns,
      char* replacement) {
    auto* old = stateTable_->get(key, ns);
    stateTable_->put(key, nsCache_.shared(ns), replacement);
    if (old) {
      eraseRow(old);
    }
  }

  void mergeFromRow(
      char* target,
      char* source,
      const MergeOperatorColumn* mergeOperatorColumn = nullptr) {
    VELOX_CHECK(
        !mergeOperatorColumn || numOperatorColumns() == 0 ||
            *mergeOperatorColumn,
        "Merging aggregating state with operator columns requires a column merge function");
    std::vector<VectorPtr> columns;
    columns.reserve(valueRows_->accumulators().size());
    for (const auto& accumulator : valueRows_->accumulators()) {
      auto intermediate = BaseVector::create(accumulator.spillType(), 1, pool_);
      accumulator.extractForSpill({&source, 1}, intermediate);
      columns.push_back(std::move(intermediate));
    }
    mergeRow_(target, columns);
    for (int32_t i = 0; i < numOperatorColumns(); ++i) {
      const auto sourceValue = readOperatorColumn(source, i);
      const auto value = mergeOperatorColumn
          ? (*mergeOperatorColumn)(i, readOperatorColumn(target, i), sourceValue)
          : sourceValue;
      writeOperatorColumn(target, i, value);
    }
  }

  void checkOperatorColumn(int32_t column) const {
    VELOX_CHECK(
        column >= 0 &&
            column < static_cast<int32_t>(operatorColumnOffsets_.size()),
        "Operator column {} does not exist; the descriptor declared {}",
        column,
        operatorColumnOffsets_.size());
  }

  /// A fresh value row with the operator columns at their declared initial
  /// values - RowContainer does not zero plain columns, so the state writes
  /// them explicitly, before the operator's init callback runs (the
  /// callback initializes accumulators and never touches these columns).
  char* newOperatorRow() {
    char* row = valueRows_->newRow();
    for (size_t i = 0; i < operatorColumnInitialValues_.size(); ++i) {
      writeOperatorColumn(
          row, static_cast<int32_t>(i), operatorColumnInitialValues_[i]);
    }
    return row;
  }

  /// Serializes one value row: each accumulator column is extracted into a
  /// one-row intermediate vector (Accumulator::extractForSpill - the same
  /// extraction spilling uses) and framed as [4-byte little-endian length +
  /// presto-serde bytes], concatenated in accumulator order; then each
  /// operator column as one raw 8-byte little-endian int64.
  std::string serializeRow(const char* row) {
    char* rowPtr = const_cast<char*>(row);
    const folly::Range<char**> rows(&rowPtr, 1);
    std::string payload;
    for (const auto& accumulator : valueRows_->accumulators()) {
      // Like SpillerBase::extractSpill: the extraction requires a
      // pre-allocated result vector of the accumulator's spill type.
      VectorPtr intermediate =
          BaseVector::create(accumulator.spillType(), rows.size(), pool_);
      accumulator.extractForSpill(rows, intermediate);
      std::ostringstream output;
      serde_.serializeSingleColumn(intermediate, nullptr, pool_, &output);
      const auto bytes = output.str();
      payload += littleEndianBytes(static_cast<uint32_t>(bytes.size()));
      payload += bytes;
    }
    for (size_t i = 0; i < operatorColumnOffsets_.size(); ++i) {
      payload +=
          littleEndianBytes(readOperatorColumn(row, static_cast<int32_t>(i)));
    }
    return payload;
  }

  std::shared_ptr<StateTable<char*>> stateTable_;
  NamespaceCloneCache nsCache_;
  std::unique_ptr<exec::RowContainer> valueRows_;
  AggregatingStateDescriptor::InitRowsCallback initializeRows_;
  AggregatingStateDescriptor::MergeRowCallback mergeRow_;
  serializer::presto::PrestoVectorSerde serde_;
  memory::MemoryPool* pool_;
  std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer_;
  // The operator columns: their declared initial values and, per column,
  // the byte offset and null flag inside a value row.
  const std::vector<int64_t> operatorColumnInitialValues_;
  std::vector<int32_t> operatorColumnOffsets_;
  std::vector<int32_t> operatorColumnNullBytes_;
  std::vector<uint8_t> operatorColumnNullMasks_;
};

} // namespace facebook::velox::stateful
