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
#include "velox/experimental/stateful/KeySelector.h"

#include <optional>

#include "velox/exec/HashTable.h"
#include "velox/experimental/stateful/window/WindowPartitionFunction.h"

namespace facebook::velox::stateful {
template <typename K>
KeySelector<K>::~KeySelector() = default;

template <typename K>
KeySelector<K>::KeySelector(
    KeyIndex<K>& keyIndex,
    std::vector<column_index_t> keyChannels)
    : keyIndex_(&keyIndex), keyChannels_(std::move(keyChannels)) {
  VELOX_CHECK_EQ(
      keyChannels_.size(),
      keyIndex.keyTypes().size(),
      "One key channel per key column of the bound key index is required");
}

template <typename K>
void KeySelector<K>::probe(const RowVectorPtr& input) {
  const auto numInput = input->size();
  probed_ = true;
  groupRowsValid_ = false;
  if (numInput == 0) {
    result_.clear();
    keys_.clear();
    return;
  }

  // Key-only view of the input: the bound index reads sequential channels,
  // so every client feeds the same shape.
  std::vector<VectorPtr> keyChildren;
  keyChildren.reserve(keyChannels_.size());
  for (auto channel : keyChannels_) {
    // Loaded through the shared owner: the view's children must be
    // shared_ptr, and a lazy child must be loaded before the probe.
    keyChildren.push_back(
        BaseVector::loadedVectorShared(input->childAt(channel)));
  }
  keyIndex_->probe(numInput, std::move(keyChildren), result_);
  keys_.clear();
  keys_.reserve(numInput);
  for (vector_size_t row = 0; row < numInput; ++row) {
    keys_.push_back(result_.distinctKeys[result_.distinctOf[row]]);
  }
}

template <typename K>
folly::Range<const K*> KeySelector<K>::keys() const {
  VELOX_CHECK(probed_, "probe() must be called before keys()");
  return folly::Range<const K*>(keys_.data(), keys_.size());
}

template <typename K>
folly::Range<const K*> KeySelector<K>::distinctKeys() const {
  VELOX_CHECK(probed_, "probe() must be called before distinctKeys()");
  return folly::Range<const K*>(
      result_.distinctKeys.data(), result_.distinctKeys.size());
}

template <typename K>
folly::Range<const vector_size_t*> KeySelector<K>::distinctOf() const {
  VELOX_CHECK(probed_, "probe() must be called before distinctOf()");
  return folly::Range<const vector_size_t*>(
      result_.distinctOf.data(), result_.distinctOf.size());
}

template <typename K>
folly::Range<const vector_size_t*> KeySelector<K>::repRow() const {
  VELOX_CHECK(probed_, "probe() must be called before repRow()");
  return folly::Range<const vector_size_t*>(
      result_.repRow.data(), result_.repRow.size());
}

template <typename K>
const std::vector<SelectivityVector>& KeySelector<K>::groupRows() const {
  VELOX_CHECK(probed_, "probe() must be called before groupRows()");
  if (!groupRowsValid_) {
    ensureGroupRows();
  }
  return groupRows_;
}

template <typename K>
void KeySelector<K>::ensureGroupRows() const {
  groupRows_.clear();
  groupRows_.assign(
      result_.distinctKeys.size(), SelectivityVector(result_.numInput, false));
  for (vector_size_t row = 0; row < result_.numInput; ++row) {
    groupRows_[result_.distinctOf[row]].setValid(row, true);
  }
  for (auto& rows : groupRows_) {
    rows.updateBounds();
  }
  groupRowsValid_ = true;
}

// -----------------------------------------------------------------------------
// Deprecated partition(): hash-derived partition id as key identity. Removed
// once the stateful operators migrate to probe().
// -----------------------------------------------------------------------------

template <typename K>
KeySelector<K>::KeySelector(
    std::unique_ptr<core::PartitionFunction> partitionFunction,
    memory::MemoryPool* pool,
    int numPartitions)
    : partitionFunction_(std::move(partitionFunction)),
      pool_(pool),
      numPartitions_(numPartitions) {}

template <typename K>
std::map<int64_t, RowVectorPtr> KeySelector<K>::partition(
    const RowVectorPtr& input) {
  if (numPartitions_ == 1) {
    return std::map<int64_t, RowVectorPtr>{{0, input}};
  }
  prepareForInput(input);

  // TODO: The partition function doesn't use max parallelism.
  std::vector<int64_t> partitions(input->size());
  std::optional<int64_t> res;
  auto windowPartitionFunction =
      dynamic_cast<WindowPartitionFunction*>(partitionFunction_.get());
  if (windowPartitionFunction) {
    res = windowPartitionFunction->partition(*input, partitions);
  } else {
    std::vector<uint32_t> tmpPartitions(input->size());
    std::optional<uint32_t> tmpRes =
        partitionFunction_->partition(*input, tmpPartitions);
    if (tmpRes) {
      res = static_cast<int64_t>(*tmpRes);
    }
    for (vector_size_t i = 0; i < tmpPartitions.size(); ++i) {
      partitions[i] = static_cast<int64_t>(tmpPartitions[i]);
    }
  }
  if (res) {
    // TODO: this is a optimization, as the RowVector may have be partitioned in
    // local aggregation, so need not to partition again in global agg, but need
    // to verify whether the judge condition is enough.
    return std::map<int64_t, RowVectorPtr>{{*res, input}};
  }
  const auto numInput = input->size();
  std::map<int64_t, vector_size_t> numOfKeys;
  for (auto i = 0; i < numInput; ++i) {
    if (numOfKeys.count(partitions[i]) == 0) {
      numOfKeys[partitions[i]] = 1;
    } else {
      numOfKeys[partitions[i]] = numOfKeys[partitions[i]] + 1;
    }
  }

  std::map<int64_t, BufferPtr> keyToIndexBuffers;
  std::map<int64_t, vector_size_t*> keyToRawIndices;
  allocateIndexBuffers(numOfKeys, keyToIndexBuffers, keyToRawIndices);

  numOfKeys.clear();
  for (auto i = 0; i < numInput; ++i) {
    auto partition = partitions[i];
    int index = 0;
    if (numOfKeys.count(partition)) {
      index = numOfKeys[partition];
    }
    keyToRawIndices[partition][index] = i;
    numOfKeys[partition] = index + 1;
  }

  std::map<int64_t, RowVectorPtr> results;
  for (auto& [key, partitionSize] : numOfKeys) {
    auto partitionData =
        wrapChildren(input, partitionSize, keyToIndexBuffers[key]);
    results[key] = partitionData;
  }
  return results;
}

// These methods are copied from LocalPartition.cpp, maybe we can refactor
// them to reuse the code in LocalPartition.cpp.
template <typename K>
void KeySelector<K>::prepareForInput(const RowVectorPtr& input) {
  // Lazy vectors must be loaded or processed to ensure the late materialized in
  // order.
  for (auto& child : input->children()) {
    child->loadedVector();
  }
}

template <typename K>
void KeySelector<K>::allocateIndexBuffers(
    const std::map<int64_t, vector_size_t>& numOfKeys,
    std::map<int64_t, BufferPtr>& keyToIndexBuffers,
    std::map<int64_t, vector_size_t*>& keyToRawIndices) {
  for (auto& [key, num] : numOfKeys) {
    keyToIndexBuffers[key] = allocateIndices(num, pool_);
    keyToRawIndices[key] =
        keyToIndexBuffers[key]->template asMutable<vector_size_t>();
  }
}

template <typename K>
RowVectorPtr KeySelector<K>::wrapChildren(
    const RowVectorPtr& input,
    vector_size_t size,
    const BufferPtr& indices) {
  RowVectorPtr result = std::make_shared<RowVector>(
      pool_,
      input->type(),
      nullptr,
      size,
      std::vector<VectorPtr>(input->childrenSize()));

  for (auto i = 0; i < input->childrenSize(); ++i) {
    auto& child = result->childAt(i);
    if (child && child->encoding() == VectorEncoding::Simple::DICTIONARY &&
        child.use_count() == 1) {
      child->BaseVector::resize(size);
      child->setWrapInfo(indices);
      child->setValueVector(input->childAt(i));
    } else {
      child = BaseVector::wrapInDictionary(
          nullptr, indices, size, input->childAt(i));
    }
  }

  result->updateContainsLazyNotLoaded();
  return result;
}

// The stateful operators' key type today; a backend with another key
// representation instantiates the selector for its own K where it is used.
template class KeySelector<RowContainerStateKey>;

} // namespace facebook::velox::stateful
