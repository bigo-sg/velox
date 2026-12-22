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
#include "velox/experimental/stateful/state/heap/HashMapStateBackend.h"

#include "velox/experimental/stateful/state/heap/HeapKeyedStateBackend.h"

namespace facebook::velox::stateful {

HashMapStateBackend::HashMapStateBackend(
    const std::shared_ptr<const KeyedStateBackendParameters> parameters)
    : StateBackend(parameters) {}

std::unique_ptr<KeyedStateBackend>
HashMapStateBackend::doCreateKeyedStateBackend(
    const StateKeySpec& spec,
    memory::MemoryPool* pool,
    std::string_view /*operatorId*/) const {
  return std::make_unique<HeapKeyedStateBackend>(
      spec.keyTypes(),
      parameters_->getMaxParallelism(),
      parameters_->getStartKeyGroup(),
      parameters_->getNumKeyGroups(),
      pool);
}

} // namespace facebook::velox::stateful
