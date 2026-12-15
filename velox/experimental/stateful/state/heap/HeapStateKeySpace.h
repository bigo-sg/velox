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

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include <folly/Range.h>

#include "velox/common/base/Exceptions.h"
#include "velox/common/memory/MemoryPool.h"
#include "velox/common/memory/RawVector.h"
#include "velox/exec/HashTable.h"
#include "velox/exec/RowContainer.h"
#include "velox/exec/VectorHasher.h"
#include "velox/experimental/stateful/state/KeyColumnCodec.h"
#include "velox/experimental/stateful/state/KeyTypeSupport.h"
#include "velox/experimental/stateful/state/StateKeySpace.h"
#include "velox/experimental/stateful/state/heap/KeyRowLifecycleObserver.h"
#include "velox/type/FloatingPointUtil.h"
#include "velox/type/HugeInt.h"
#include "velox/type/StringView.h"
#include "velox/type/Timestamp.h"
#include "velox/type/Type.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/SelectivityVector.h"

namespace facebook::velox::stateful {

/// The heap's StateKeyOps: the physical key is one row of the heap key space's
/// RowContainer, so a handle is that row's address. Equality is the exact
/// column-wise comparison of the key columns (hash only buckets, so
/// distinct keys never merge, not even under hash collisions); serde goes
/// through the column codec and decode re-interns the decoded columns
/// through the table's probe door, so a restored key and a runtime-probed
/// key of the same value are the same row. Column reads extract from the
/// container. The row is pinned by the table's entry reference count.
class HeapStateKeyOps : public StateKeyOps {
 public:
  /// 'probe' is the owning table's restore door: one-row key columns in,
  /// the interned row's StateKeyHandle out.
  using Probe =
      std::function<StateKeyHandle(std::vector<VectorPtr> keyColumns)>;

  HeapStateKeyOps(
      exec::RowContainer* rows,
      std::vector<TypePtr> keyTypes,
      memory::MemoryPool* pool,
      Probe probe)
      : rows_(rows),
        keyTypes_(std::move(keyTypes)),
        codec_(keyTypes_, pool),
        probe_(std::move(probe)) {}

  bool equalHandles(const void* lhs, const void* rhs) const override {
    return rowsEqual(
        static_cast<const char*>(lhs), static_cast<const char*>(rhs));
  }

  std::string serialize(const void* handle) const override {
    return codec_.encodeContainerRow(static_cast<const char*>(handle), rows_);
  }

  StateKeyHandle deserialize(std::string_view bytes) const override {
    return probe_(codec_.decodeToColumns(bytes));
  }

  void extractKeyColumn(
      folly::Range<const StateKeyHandle*> keys,
      folly::Range<const vector_size_t*> rowNumbers,
      column_index_t keyColumn,
      vector_size_t resultOffset,
      const VectorPtr& result) const override {
    // The container extracts over an array of row pointers; the heap's
    // handles are this table's own rows, so the array is the keys, in
    // order. The container indexes rows[rowNumber] without a bounds check
    // (a negative position it turns into null itself), so a position past
    // the end would read a foreign pointer and crash: checked here, once
    // per call, against the key count.
    for (auto rowNumber : rowNumbers) {
      VELOX_CHECK(
          rowNumber < static_cast<vector_size_t>(keys.size()),
          "extractKeyColumn position {} is past the end of the keys ({})",
          rowNumber,
          keys.size());
    }
    raw_vector<const char*> rows;
    rows.resize(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
      VELOX_CHECK(
          keys[i].ops() == this,
          "extractKeyColumn received a key of another key space");
      rows[i] = static_cast<const char*>(keys[i].handle());
    }
    rows_->extractColumn(
        const_cast<char**>(rows.data()),
        rowNumbers,
        static_cast<int32_t>(keyColumn),
        resultOffset,
        result);
  }

 private:
  /// Exact column-wise equality of two key rows: the null flags first, then
  /// the fixed-width, float (NaN-aware) and string columns - the rules the
  /// probe hash chain applies, so equality never disagrees with the hash.
  bool rowsEqual(const char* lhs, const char* rhs) const {
    for (size_t i = 0; i < keyTypes_.size(); ++i) {
      const auto column = rows_->columnAt(i);
      // For a non-nullable column nullMask() is 0, so the check is always
      // false and always safe (see RowColumn::PackOffsets).
      const bool lhsNull = (lhs[column.nullByte()] & column.nullMask()) != 0;
      const bool rhsNull = (rhs[column.nullByte()] & column.nullMask()) != 0;
      if (lhsNull != rhsNull) {
        return false;
      }
      if (lhsNull) {
        continue;
      }
      const char* lhsValue = lhs + column.offset();
      const char* rhsValue = rhs + column.offset();
      switch (keyTypes_[i]->kind()) {
#define VELOX_STATEFUL_COMPARE_FIXED_WIDTH(KIND)      \
  case TypeKind::KIND: {                              \
    using T = TypeTraits<TypeKind::KIND>::NativeType; \
    if (*reinterpret_cast<const T*>(lhsValue) !=      \
        *reinterpret_cast<const T*>(rhsValue)) {      \
      return false;                                   \
    }                                                 \
    break;                                            \
  }
#define VELOX_STATEFUL_COMPARE_FLOAT(KIND)                       \
  case TypeKind::KIND: {                                         \
    using T = TypeTraits<TypeKind::KIND>::NativeType;            \
    /* Mirrors the probe-side grouping semantics: NaN equals NaN \
       (one group) and -0.0 equals +0.0, the same rules the      \
       NaN-aware hash chain applies, so equality never disagrees \
       with the hash. */                                         \
    if (!util::floating_point::NaNAwareEquals<T>{}(              \
            *reinterpret_cast<const T*>(lhsValue),               \
            *reinterpret_cast<const T*>(rhsValue))) {            \
      return false;                                              \
    }                                                            \
    break;                                                       \
  }
        VELOX_STATEFUL_COMPARE_FIXED_WIDTH(BOOLEAN)
        VELOX_STATEFUL_COMPARE_FIXED_WIDTH(TINYINT)
        VELOX_STATEFUL_COMPARE_FIXED_WIDTH(SMALLINT)
        VELOX_STATEFUL_COMPARE_FIXED_WIDTH(INTEGER)
        VELOX_STATEFUL_COMPARE_FIXED_WIDTH(BIGINT)
        VELOX_STATEFUL_COMPARE_FIXED_WIDTH(HUGEINT)
        VELOX_STATEFUL_COMPARE_FLOAT(REAL)
        VELOX_STATEFUL_COMPARE_FLOAT(DOUBLE)
        VELOX_STATEFUL_COMPARE_FIXED_WIDTH(TIMESTAMP)
#undef VELOX_STATEFUL_COMPARE_FIXED_WIDTH
#undef VELOX_STATEFUL_COMPARE_FLOAT
        case TypeKind::VARCHAR:
        case TypeKind::VARBINARY: {
          const auto& lhsView = *reinterpret_cast<const StringView*>(lhsValue);
          const auto& rhsView = *reinterpret_cast<const StringView*>(rhsValue);
          if (lhsView.size() != rhsView.size() ||
              std::memcmp(lhsView.data(), rhsView.data(), lhsView.size()) !=
                  0) {
            return false;
          }
          break;
        }
        default:
          VELOX_NYI(
              "State key column type {} is not supported yet",
              keyTypes_[i]->kindName());
      }
    }
    return true;
  }
  exec::RowContainer* rows_;
  const std::vector<TypePtr> keyTypes_;
  const KeyColumnCodec codec_;
  const Probe probe_;
};

/// The heap backend's heap key space: one native hash table groupProbe path
/// over the user key columns, the stable hash chain that defines key
/// identity (hash / key group), the key RowContainer, the key ops and the
/// key serializer over it. The hash is used only for bucketing; after a
/// hash hit the exact key is compared (RowContainer equals), so distinct
/// keys never merge, not even under hash collisions - the same grouping
/// semantics as batch HashAggregation.
///
/// Every key the table hands out is a StateKeyHandle over a row of its
/// container (the handle is the row address), carrying the table's ops.
/// The key rows carry one trailing BIGINT column after the key columns:
/// the number of state entries referencing the row across all states of
/// the backend. The column is outside the hashers, so it never enters
/// hashing or key identity - the same [key | payload] shape as an
/// aggregation row. The state tables report entry existence to this table
/// (as a KeyRowLifecycleObserver), and advance() reclaims, at a batch
/// boundary, the rows whose count is zero: probing a key alone never leaks
/// a row past the boundary, and removing the last entry of a key retires
/// the row at the next one.
///
/// Owned by the state backend for its lifetime. KeySelectors bind to it
/// as the backend's StateKeySpace; each client's probe scratch (the lookup, the
/// stable hashes, the row-to-distinct map) lives in that client's
/// ProbeResult, so several clients probe the same table without disturbing
/// each other, and the table itself holds no per-client state. Restore
/// probes through probeKey() on the table's private lookup, so it never
/// disturbs any client's results either.
///
/// An empty key type set declares global state, the way Flink keys windowAll
/// and keyless aggregation to one constant key (NullByteKeySelector /
/// EmptyRowDataKeySelector): every input row maps to the one key row the
/// table creates at construction, with hash 0 and key group 0. There is no
/// hash table in that mode - every probe is a direct hit, nothing is ever
/// reclaimed - and the key serializer writes an empty key. The operator
/// runs where key group 0 lives, which in practice means parallelism 1,
/// decided by the planner as in Flink; the creation entry
/// (StateBackend::createKeyedStateBackend) rejects a global key set on a
/// subtask that does not own key group 0.
class HeapStateKeySpace : public StateKeySpace, public KeyRowLifecycleObserver {
 public:
  /// 'keyTypes' are the key column types as declared by the plan, empty
  /// for global state (see the class comment); the container, the hash
  /// table, the hashers and the schema are built here, at construction, so
  /// keys can be restored (through keySerializer()) before the first input
  /// arrives. 'maxParallelism' feeds keyGroup() = hash % maxParallelism and
  /// must be the same in every place that derives key groups (shuffle,
  /// probe, snapshot, restore).
  HeapStateKeySpace(
      std::vector<TypePtr> keyTypes,
      uint32_t maxParallelism,
      memory::MemoryPool* pool)
      : keyTypes_(std::move(keyTypes)),
        maxParallelism_(maxParallelism),
        pool_(pool),
        keyRowType_(makeKeyRowType(keyTypes_)) {
    VELOX_CHECK_GT(maxParallelism_, 0, "maxParallelism must be positive");
    // Unsupported key column types fail here, at construction, rather than
    // midway through a probe, a comparison or a serialization.
    checkStateKeyTypes(keyTypes_);

    exec::RowContainer* rows;
    if (keyTypes_.empty()) {
      // Global state: the refcount column alone, and the one key row every
      // probe maps to. It is never on the dirty list, so it outlives every
      // entry and every boundary.
      globalRows_ = std::make_unique<exec::RowContainer>(
          std::vector<TypePtr>{BIGINT()}, pool_);
      rows = globalRows_.get();
      refcountOffset_ = rows->columnAt(0).offset();
      globalRow_ = rows->newRow();
      refCount(globalRow_) = 0;
      numLiveKeyRows_ = 1;
    } else {
      // The probe hashers are handed to the table and follow its internal
      // hash mode evolution (kArray / kNormalizedKey / kHash). Both hasher
      // sets read sequential channels: every probe call, runtime or restore,
      // feeds the key-only view of the input.
      std::vector<std::unique_ptr<exec::VectorHasher>> probeHashers;
      probeHashers.reserve(keyTypes_.size());
      for (auto i = 0; i < keyTypes_.size(); ++i) {
        probeHashers.push_back(exec::VectorHasher::create(keyTypes_[i], i));
      }
      // The rows are the key columns plus the trailing BIGINT entry-refcount
      // column (see the class comment): a dependent column, hashed by none
      // of the hashers. Built through the full constructor because the
      // aggregation factory takes Accumulators, not plain payload types.
      hashTable_ = std::make_unique<exec::HashTable<false>>(
          std::move(probeHashers),
          std::vector<exec::Accumulator>{}, // no accumulators
          std::vector<TypePtr>{BIGINT()}, // the trailing refcount column
          /*allowDuplicates=*/false,
          /*isJoinBuild=*/false,
          /*hasProbedFlag=*/false,
          /*minTableSizeForParallelJoinBuild=*/0,
          pool_);
      rows = hashTable_->rows();
      refcountOffset_ =
          rows->columnAt(static_cast<int32_t>(keyTypes_.size())).offset();
      for (auto i = 0; i < keyTypes_.size(); ++i) {
        stableHashers_.push_back(exec::VectorHasher::create(keyTypes_[i], i));
      }
    }
    // The ops and the serializer bind the schema and re-probe restored keys
    // through this table; ownership here makes it a structural guarantee
    // that no key outlives its ops. Declared after the schema they read.
    ops_ = std::make_unique<HeapStateKeyOps>(
        rows, keyTypes_, pool_, [this](std::vector<VectorPtr> keyColumns) {
          return probeKey(std::move(keyColumns));
        });
    // The key schema id: this backend's key format plus the logical key
    // types, so a stream of another key space is rejected at restore.
    keySerializer_ = std::make_unique<StateKeySerializer>(
        ops_.get(), "row(" + joinKeyTypes() + ")");
    // The restore door's private lookup; references the table's hashers
    // (the GroupingSet wiring), so the table outlives it by declaration
    // order. In the global mode there are no hashers to reference.
    probeKeyLookup_ = std::make_unique<exec::HashLookup>(
        hashTable_ ? hashTable_->hashers() : noHashers_, pool_);
  }

  // StateKeySpace:
  void probe(
      vector_size_t numInput,
      std::vector<VectorPtr> keyColumns,
      ProbeResult& out) override {
    auto& scratch = scratchOf(out);
    out.clear();
    out.numInput = numInput;
    if (keyTypes_.empty()) {
      // Global state: every row is a direct hit on the one key row, with
      // the constant hash and key group - one distinct key for the batch.
      if (numInput > 0) {
        // Hash 0 and key group 0, like the restore door.
        out.distinctKeys.emplace_back(ops_.get(), globalRow_, 0, 0);
        out.repRow.push_back(0);
      }
      out.distinctOf.assign(numInput, 0);
      return;
    }
    const auto keyInput = std::make_shared<RowVector>(
        pool_,
        keyRowType_,
        BufferPtr(nullptr),
        numInput,
        std::move(keyColumns));
    SelectivityVector activeRows(numInput);
    runStableHashChain(*keyInput, activeRows, scratch.stableHashes);
    hashTable_->prepareForGroupProbe(
        *scratch.lookup,
        keyInput,
        activeRows,
        exec::BaseHashTable::kNoSpillInputStartPartitionBit);
    // Null keys probe like any other key and form their own group
    // (HashTable<false>), so the lookup's hits are never empty here for
    // non-empty input.
    hashTable_->groupProbe(
        *scratch.lookup, exec::BaseHashTable::kNoSpillInputStartPartitionBit);
    registerNewRows(*scratch.lookup);
    // The distinct mapping: rows with equal user keys share one key row
    // (allowDuplicates is false and row pointers are stable), so the row
    // pointer is a faithful identity for deduplication - a pointer-keyed
    // map pass, no key content comparison.
    scratch.rowToDistinct.clear();
    out.distinctOf.resize(numInput);
    for (vector_size_t row = 0; row < numInput; ++row) {
      char* groupRow = scratch.lookup->hits[row];
      auto [iter, inserted] = scratch.rowToDistinct.emplace(
          groupRow, static_cast<vector_size_t>(out.distinctKeys.size()));
      if (inserted) {
        out.distinctKeys.emplace_back(
            ops_.get(),
            groupRow,
            scratch.stableHashes[row],
            static_cast<uint32_t>(scratch.stableHashes[row] % maxParallelism_));
        out.repRow.push_back(row);
      }
      out.distinctOf[row] = iter->second;
    }
  }

  void extractKeyColumn(
      folly::Range<const StateKeyHandle*> keys,
      folly::Range<const vector_size_t*> rowNumbers,
      column_index_t keyColumn,
      vector_size_t resultOffset,
      const VectorPtr& result) override {
    if (keyTypes_.empty()) {
      // Global state has no key columns to read back.
      return;
    }
    ops_->extractKeyColumn(keys, rowNumbers, keyColumn, resultOffset, result);
  }

  /// The key RowContainer holding one row per distinct key seen so far,
  /// with the user key columns only (plus the trailing refcount column of
  /// the class comment). Not part of StateKeySpace: operators read key values
  /// through extractKeyColumn(); the container is reachable for the heap
  /// storage's own bookkeeping (tests read its row count).
  exec::RowContainer* keyRows() {
    return hashTable_ ? hashTable_->rows() : globalRows_.get();
  }

  /// The number of key rows currently in the table: grows as probes and
  /// restore create rows, shrinks as advance() retires rows whose entries
  /// are all gone. RowContainer::numRows() counts allocations and never
  /// shrinks, so this is the observable for reclamation. Not part of
  /// StateKeySpace: the index reports the keys of a batch, not the size of the
  /// key space.
  int64_t numLiveKeyRows() const {
    return numLiveKeyRows_;
  }

  std::vector<TypePtr> keyTypes() const override {
    return keyTypes_;
  }

  uint32_t maxParallelism() const override {
    return maxParallelism_;
  }

  const StateKeyOps* ops() const override {
    return ops_.get();
  }

  std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer() override {
    return keySerializer_;
  }

  /// The restore door: one key row straight through the probe machinery
  /// on this table's own lookup, without touching any client's scratch.
  /// Used by the key ops, so a restored key lands in the same row and
  /// bucket entry as a runtime-probed key of the same value. Not part of
  /// StateKeySpace: restore constructs keys through keySerializer().
  StateKeyHandle probeKey(std::vector<VectorPtr> keyColumns) {
    if (keyTypes_.empty()) {
      // The restore door in the global mode: the empty key lands on the one
      // row, with the same constant hash as at probe time.
      return StateKeyHandle(ops_.get(), globalRow_, 0, 0);
    }
    for (const auto& column : keyColumns) {
      VELOX_CHECK_EQ(1, column->size(), "probeKey probes exactly one key row");
    }
    const auto keyInput = std::make_shared<RowVector>(
        pool_, keyRowType_, BufferPtr(nullptr), 1, std::move(keyColumns));
    SelectivityVector rows(1);
    raw_vector<uint64_t> hashes(pool_);
    hashes.resize(1);
    runStableHashChain(*keyInput, rows, hashes);
    hashTable_->prepareForGroupProbe(
        *probeKeyLookup_,
        keyInput,
        rows,
        exec::BaseHashTable::kNoSpillInputStartPartitionBit);
    hashTable_->groupProbe(
        *probeKeyLookup_, exec::BaseHashTable::kNoSpillInputStartPartitionBit);
    registerNewRows(*probeKeyLookup_);
    return StateKeyHandle(
        ops_.get(),
        probeKeyLookup_->hits[0],
        hashes[0],
        static_cast<uint32_t>(hashes[0] % maxParallelism_));
  }

  // The logical key types, comma-joined: the ops-agnostic half of the key
  // schema id.
  std::string joinKeyTypes() const {
    std::string joined;
    for (const auto& keyType : keyTypes_) {
      if (!joined.empty()) {
        joined += ",";
      }
      joined += keyType->toString();
    }
    return joined;
  }

  /// The lifecycle surface the backend's state tables report entry
  /// existence to; it is this table, which owns the refcount column.
  KeyRowLifecycleObserver* keyLifecycle() {
    return this;
  }

  // KeyRowLifecycleObserver:
  void onEntryAdded(const StateKeyHandle& key) override {
    ++refCount(rowOf(key));
  }

  void onEntryRemoved(const StateKeyHandle& key) override {
    auto& count = refCount(rowOf(key));
    VELOX_CHECK_GT(
        count,
        0,
        "Key row refcount underflow: an entry was removed without a matching add");
    // The global key row is never a candidate: every probe maps to it, so
    // it lives as long as the table.
    if (--count == 0 && !keyTypes_.empty()) {
      dirtyRows_.push_back(rowOf(key));
    }
  }

  /// Batch-boundary key reclamation. A key row is erased - from the hash
  /// table and the row container - when no state entry references it any
  /// more. Rows become candidates at birth and at every zero transition of
  /// their refcount; here the candidates are deduplicated first (the same
  /// row can appear several times: its birth plus repeated zero
  /// transitions - erasing a row twice would be a double free) and then
  /// re-verified, so a row that went to zero and back within the batch
  /// (removed, then re-added) survives. Cached probe results are
  /// invalidated, as a probe would invalidate them.
  void advance() {
    std::sort(dirtyRows_.begin(), dirtyRows_.end());
    dirtyRows_.erase(
        std::unique(dirtyRows_.begin(), dirtyRows_.end()), dirtyRows_.end());
    for (char* row : dirtyRows_) {
      if (refCount(row) == 0) {
        eraseKey(row);
      }
    }
    dirtyRows_.clear();
  }

 private:
  // The row behind a key of this table: the handle is the row address.
  static char* rowOf(const StateKeyHandle& key) {
    VELOX_CHECK(
        key.ops() != nullptr && !key.empty(),
        "A key of this table must carry a row handle");
    return const_cast<char*>(static_cast<const char*>(key.handle()));
  }

  // Physically removes a key row: HashTable::erase unlinks the row from
  // the hash structure and frees the container row (RowContainer::
  // eraseRows) in one call. Internal to this table on purpose - advance()
  // is the only caller, and an erase that bypasses it would leave the row
  // on the dirty list as a dangling pointer.
  void eraseKey(char* row) {
    hashTable_->erase(folly::Range<char**>(&row, 1));
    --numLiveKeyRows_;
  }

  // A freshly inserted key row starts with a zero entry refcount and goes
  // on the dirty list at birth: a key that is probed but never written is
  // reclaimable at the next boundary, exactly like a key whose entries
  // were all removed. groupProbe leaves the new row uninitialized apart
  // from the stored key columns.
  void registerNewRows(const exec::HashLookup& lookup) {
    for (const auto rowNumber : lookup.newGroups) {
      char* row = lookup.hits[rowNumber];
      refCount(row) = 0;
      dirtyRows_.push_back(row);
    }
    numLiveKeyRows_ += lookup.newGroups.size();
  }

  // Direct access to the trailing refcount column of a key row; the column
  // has no null semantics, it is always a live int64. The key hands out a
  // const row pointer; the row memory is this table's own and mutable -
  // every probe hands out the same row as char*.
  int64_t& refCount(const char* row) {
    return *reinterpret_cast<int64_t*>(
        const_cast<char*>(row) + refcountOffset_);
  }

  // The key columns re-packed as a row type (c0..cN over the plan-declared
  // key types): the layout every probe call feeds.
  static RowTypePtr makeKeyRowType(const std::vector<TypePtr>& keyTypes) {
    std::vector<std::string> names;
    names.reserve(keyTypes.size());
    for (auto i = 0; i < keyTypes.size(); ++i) {
      names.push_back("c" + std::to_string(i));
    }
    return ROW(std::move(names), std::vector<TypePtr>(keyTypes));
  }

  // Stable hash chain, independent of the table's hash mode: identical to
  // the chain a restored key is probed through (keySerializer()), so hash
  // and keyGroup agree bit for bit between probe time and restore time.
  // This is deliberately a second hasher set; the table's probe hash
  // values cannot be reused because their meaning changes with the table's
  // hash mode (value IDs in kArray / kNormalizedKey, hashes only in kHash)
  // and the mode changes at runtime.
  void runStableHashChain(
      const RowVector& keyInput,
      const SelectivityVector& activeRows,
      raw_vector<uint64_t>& hashes) {
    hashes.resize(keyInput.size());
    for (auto i = 0; i < stableHashers_.size(); ++i) {
      auto& hasher = *stableHashers_[i];
      auto key = keyInput.childAt(i);
      hasher.decode(*key, activeRows);
      hasher.hash(activeRows, i > 0, hashes);
    }
  }

  const std::vector<TypePtr> keyTypes_;
  const uint32_t maxParallelism_;
  memory::MemoryPool* pool_;
  const RowTypePtr keyRowType_;

  // Built at construction. 'hashTable_' is destroyed before the lookups,
  // which hold references into the table's hashers; it is null in the
  // global mode, where 'globalRows_' holds the one key row instead and the
  // lookups reference the empty 'noHashers_'.
  std::unique_ptr<exec::HashTable<false>> hashTable_;
  std::vector<std::unique_ptr<exec::VectorHasher>> stableHashers_;
  std::vector<std::unique_ptr<exec::VectorHasher>> noHashers_;
  std::unique_ptr<exec::RowContainer> globalRows_;
  char* globalRow_{nullptr};
  int64_t numLiveKeyRows_{0};
  // Declared after the rows it reads; the serializer binds the ops, so
  // it comes last. Both are const for the table's lifetime: ownership here
  // makes it a structural guarantee that no key outlives its ops.
  std::unique_ptr<HeapStateKeyOps> ops_;
  std::shared_ptr<TypeSerializer<StateKeyHandle>> keySerializer_;
  std::unique_ptr<exec::HashLookup> probeKeyLookup_;

  // The heap's per-client probe scratch (see ProbeScratch): the lookup the
  // hash table fills, the stable hashes and the pointer-keyed distinct map.
  struct HeapProbeScratch : public ProbeScratch {
    explicit HeapProbeScratch(const HeapStateKeySpace& table) {
      const auto& hashers =
          table.hashTable_ ? table.hashTable_->hashers() : table.noHashers_;
      lookup = std::make_unique<exec::HashLookup>(hashers, table.pool_);
    }
    std::unique_ptr<exec::HashLookup> lookup;
    raw_vector<uint64_t> stableHashes;
    std::unordered_map<const char*, vector_size_t> rowToDistinct;
  };

  HeapProbeScratch& scratchOf(ProbeResult& out) {
    if (!out.scratch) {
      out.scratch = std::make_shared<HeapProbeScratch>(*this);
    }
    return *static_cast<HeapProbeScratch*>(out.scratch.get());
  }

  // Key-row reclamation state: the offset of the trailing refcount column
  // and the rows that may be unreferenced at the next advance() (born rows
  // and rows whose refcount dropped to zero).
  int32_t refcountOffset_{0};
  std::vector<char*> dirtyRows_;
};

} // namespace facebook::velox::stateful
