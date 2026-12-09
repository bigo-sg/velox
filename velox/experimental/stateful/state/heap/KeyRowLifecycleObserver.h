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

#include "velox/experimental/stateful/state/StateKeyHandle.h"

namespace facebook::velox::stateful {

/// Reports (key, namespace) entry existence changes to the owner of the
/// key space. The state tables of a backend notify their observer - the
/// backend's key space - so it can count, per physical key, how many state
/// entries reference it across all states, and reclaim keys that nothing
/// references any more (see HeapStateKeySpace::advance()). An entry overwritten
/// in place is neither added nor removed: the notifications track existence,
/// not writes. Tables without an observer (the default) do no bookkeeping.
class KeyRowLifecycleObserver {
 public:
  virtual ~KeyRowLifecycleObserver() = default;

  /// A (key, namespace) entry went from absent to present.
  virtual void onEntryAdded(const StateKeyHandle& key) = 0;

  /// A (key, namespace) entry that was present was removed.
  virtual void onEntryRemoved(const StateKeyHandle& key) = 0;
};

} // namespace facebook::velox::stateful
