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
#include "velox/experimental/stateful/join/JoinRecordStateViews.h"
#include <cstdint>

namespace facebook::velox::stateful {

// static
JoinRecordStateViewPtr JoinRecordStateViews::create(
    KeyedStateBackend* keyedStateBackend,
    std::string stateName,
    // JoinInputSideSpec inputSideSpec,
    // InternalTypeInfo<RowData> recordType,
    int64_t retentionTime) {
  StateTtlConfig ttlConfig(retentionTime);
  return std::make_unique<InputSideHasNoUniqueKey>(
      keyedStateBackend, stateName, ttlConfig);
}

InputSideHasNoUniqueKey::InputSideHasNoUniqueKey(
    KeyedStateBackend* keyedStateBackend,
    std::string& stateName,
    StateTtlConfig ttlConfig) {
  StateDescriptor recordStateDesc(stateName);
  /**
  if (ttlConfig.isEnabled()) {
    recordStateDesc.enableTimeToLive(ttlConfig);
  }
  */
  recordState_ = keyedStateBackend->getOrCreateMapState(recordStateDesc);
}

void InputSideHasNoUniqueKey::addRecord(uint32_t key, RowVectorPtr record) {
  // A first-seen record counts 0 previous occurrences, a stored one its
  // count; either way the record goes back with one more.
  int cnt = recordState_->get(key, ns_, record).value_or(0) + 1;
  recordState_->put(key, ns_, std::move(record), cnt);
}

std::map<RowVectorPtr, int> InputSideHasNoUniqueKey::records(uint32_t key) {
  return recordState_->entries(key, ns_);
}

void InputSideHasNoUniqueKey::close() {
  recordState_->clear();
  recordState_.reset();
}

} // namespace facebook::velox::stateful
