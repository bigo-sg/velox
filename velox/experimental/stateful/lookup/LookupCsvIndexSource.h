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

#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "velox/connectors/Connector.h"
#include "velox/core/PlanNode.h"
#include "velox/exec/RowContainer.h"
#include "velox/experimental/stateful/lookup/LookupCsvConnector.h"
#include "velox/type/Type.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::stateful {

/// The index source behind a CSV lookup table. The file is parsed once at
/// construction into a row container and indexed by the key column, so every
/// lookup is an in-memory probe. Results keep the probe order: the output rows
/// of one lookup follow the input row order, and the matches of one input row
/// follow the file order. A null key never matches.
///
/// This first version serves exactly one BIGINT or INTEGER equality key and
/// no extra lookup condition; the planner falls back for the other shapes.
class LookupCsvIndexSource
    : public connector::IndexSource,
      public std::enable_shared_from_this<LookupCsvIndexSource> {
 public:
  class Iterator;

  LookupCsvIndexSource(
      const RowTypePtr& inputType,
      size_t numJoinKeys,
      const std::vector<std::shared_ptr<core::IndexLookupCondition>>&
          joinConditions,
      const RowTypePtr& outputType,
      const std::shared_ptr<connector::ConnectorTableHandle>& tableHandle,
      const std::unordered_map<
          std::string,
          std::shared_ptr<connector::ColumnHandle>>& columnHandles,
      connector::ConnectorQueryCtx* connectorQueryCtx);

  std::shared_ptr<LookupResultIterator> lookup(
      const LookupRequest& request) override;

  std::unordered_map<std::string, RuntimeMetric> runtimeStats() override {
    return {};
  }

  /// Number of rows loaded from the file; for tests and diagnostics.
  uint64_t numRows() const {
    return numRows_;
  }

 private:
  friend class Iterator;

  // Parses the file into 'rows_' and builds 'index_'.
  void load();

  // Resolves the key and output columns of the table from the handle and the
  // column handles; fails loud for unsupported shapes.
  void resolveColumns(
      const RowTypePtr& inputType,
      const RowTypePtr& outputType,
      const std::unordered_map<
          std::string,
          std::shared_ptr<connector::ColumnHandle>>& columnHandles);

  memory::MemoryPool* const pool_;
  const std::string filePath_;
  const RowTypePtr tableType_;
  const std::string keyColumnName_;
  const bool hasHeader_;
  const RowTypePtr outputType_;

  // Key column channel in the table, and the table channel of every output
  // column.
  int32_t keyChannel_{-1};
  std::vector<int32_t> outputChannels_;
  // Whether each table column has at least one null.
  std::vector<bool> columnHasNulls_;

  std::unique_ptr<exec::RowContainer> rows_;
  // Row pointers in file order, indexed by the row numbers the index holds.
  std::vector<const char*> rowPtrs_;
  // Key value -> row numbers in file order.
  std::unordered_map<int64_t, std::vector<uint32_t>> index_;
  uint64_t numRows_{0};
};

/// Serves the hits of one lookup in input order, in batches of at most the
/// size the operator asks for. The matches are produced as they are walked
/// over the probe rows and the key index, so the hits of a probe batch are
/// never materialized as a whole. The lookup is synchronous: 'future' is
/// never set.
class LookupCsvIndexSource::Iterator
    : public connector::IndexSource::LookupResultIterator {
 public:
  Iterator(std::shared_ptr<LookupCsvIndexSource> source, RowVectorPtr input);

  std::optional<std::unique_ptr<LookupResult>> next(
      vector_size_t size,
      velox::ContinueFuture& future) override;

 private:
  // Positions the iterator on the next match at or after probe row 'row':
  // null keys and keys without matches skip their row. When the input is
  // exhausted, 'nextInputRow_' is past its end and no row is open.
  void seekToMatch(vector_size_t row);

  const std::shared_ptr<LookupCsvIndexSource> source_;
  // The probe batch stays alive for the life of the iterator: the output
  // rows reference their probe rows through the input hits.
  const RowVectorPtr input_;
  const std::unique_ptr<DecodedVector> keys_;
  const bool keyIsBigInt_;
  vector_size_t nextInputRow_{0};
  // Whether the current probe row still has matches to serve; a row whose
  // matches span two batches stays open across the calls.
  bool rowOpen_{false};
  // The matches of the open probe row and the next one to serve.
  std::unordered_map<int64_t, std::vector<uint32_t>>::const_iterator hits_;
  size_t nextHit_{0};
};

} // namespace facebook::velox::stateful
