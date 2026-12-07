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
#include "velox/experimental/stateful/rank/StreamDeduplicateOperator.h"

#include <cstdint>

#include "velox/experimental/stateful/RowKind.h"
#include "velox/experimental/stateful/StateKeySpec.h"
#include "velox/experimental/stateful/StreamElement.h"

namespace facebook::velox::stateful {

StreamDeduplicateOperator::StreamDeduplicateOperator(
    std::unique_ptr<DeduplicateRankerBase> ranker,
    std::vector<column_index_t> keyChannels,
    std::vector<TypePtr> keyTypes,
    std::vector<std::unique_ptr<StatefulOperator>> targets)
    : StatefulOperator(std::move(ranker), std::move(targets)),
      ranker_(static_cast<DeduplicateRankerBase*>(op().get())),
      keyChannels_(std::move(keyChannels)),
      keyTypes_(std::move(keyTypes)) {}

StreamDeduplicateOperator::~StreamDeduplicateOperator() {
  // close() is not guaranteed to run before destruction.
  close();
}

void StreamDeduplicateOperator::initializeStateBackend(
    StateBackend* stateBackend) {
  keyedBackend_ = stateBackend->createKeyedStateBackend(
      StateKeySpec(keyChannels_, keyTypes_), memoryPool());
  keySelector_ =
      std::make_unique<KeySelector>(keyedBackend_->keySpace(), keyChannels_);
  ranker_->open(keyedBackend_.get());
  StatefulOperator::initializeStateBackend(stateBackend);
}

void StreamDeduplicateOperator::addInput(StreamElementPtr input) {
  VELOX_CHECK_NULL(input_);
  auto record = std::static_pointer_cast<StreamRecord>(input);
  // Deduplicate takes INSERT rows only.
  if (!record->appendOnly()) {
    auto* rowKind = record->rowKind().get();
    VELOX_USER_CHECK_NOT_NULL(rowKind);
    for (vector_size_t i = 0; i < rowKind->size(); ++i) {
      VELOX_USER_CHECK(
          rowKind->valueAt(i) == static_cast<int8_t>(RowKind::INSERT),
          "Deduplicate requires append-only (INSERT) input");
    }
  }
  input_ = record->record();
}

void StreamDeduplicateOperator::advance() {
  keySelector_->probe(input_);
  if (auto output = ranker_->processBatch(
          keySelector_->distinctKeys(), keySelector_->distinctOf(), input_)) {
    pushOutput(std::move(output));
  }
  input_.reset();
  keyedBackend_->commit();
  keyedBackend_->reclaim();
}

void StreamDeduplicateOperator::close() {
  StatefulOperator::close();
  keySelector_.reset();
  keyedBackend_.reset();
  input_.reset();
}

} // namespace facebook::velox::stateful
