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
#include <vector>

#include "velox/experimental/stateful/KeySelector.h"
#include "velox/experimental/stateful/StatefulOperator.h"
#include "velox/experimental/stateful/rank/DeduplicateRankerBase.h"

namespace facebook::velox::stateful {

/// Operator-owned keyed state wrapper for DeduplicateRanker: builds the typed
/// keyed state backend for the dedup operator at initialize time, probes the
/// input by key, and drives the dedup state machine per batch. Global
/// deduplicate uses the framework's empty-key contract: KeyedStateSpec with no
/// key channels maps every row to the backend's one global key row.
class StreamDeduplicateOperator : public StatefulOperator {
 public:
  StreamDeduplicateOperator(
      std::unique_ptr<DeduplicateRankerBase> ranker,
      std::vector<column_index_t> keyChannels,
      std::vector<TypePtr> keyTypes,
      std::vector<std::unique_ptr<StatefulOperator>> targets);

  void initializeStateBackend(StateBackend* stateBackend) override;

  void initializeState() override;

  void addInput(StreamElementPtr input) override;

  void advance() override;

  void close() override;

 private:
  DeduplicateRankerBase* ranker_;
  const std::vector<column_index_t> keyChannels_;
  const std::vector<TypePtr> keyTypes_;
  std::unique_ptr<KeySelector<RowContainerStateKey>> keySelector_;

  RowVectorPtr input_;
};

} // namespace facebook::velox::stateful
