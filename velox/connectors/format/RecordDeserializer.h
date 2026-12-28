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

#include <vector>

#include "velox/common/memory/MemoryPool.h"
#include "velox/type/Type.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::connector::format {

/// Base class for connector record deserialization.
class RecordDeserializer {
 public:
  /// @param ignoreParseErrors When true, callers that use the 3-arg deserialize
  /// path may return false instead of throwing. Stream JSON also uses this flag
  /// to null out individual fields on Flink-style conversion mismatches while
  /// still emitting the row; only unrecoverable JSON syntax failures increment
  /// deserializeFailed_.
  RecordDeserializer(
      const RowTypePtr& outputType,
      memory::MemoryPool* memoryPool,
      bool ignoreParseErrors = false)
      : outputType_(outputType),
        memoryPool_(memoryPool),
        ignoreParseErrors_(ignoreParseErrors) {
    VELOX_CHECK_GT(
        outputType_->size(),
        0,
        "Output type size of record deserializer must great than 0.");
    VELOX_CHECK_NOT_NULL(
        memoryPool_, "Memory pool of record deserializer must not be null.");
  }

  virtual ~RecordDeserializer() = default;

  uint64_t getDeserializeFailed() const {
    return deserializeFailed_;
  }

  /// Returns false when a malformed message is ignored.
  virtual bool deserialize(
      const std::string& message,
      const size_t index,
      VectorPtr& vec) = 0;

  /// Records the index if an ignored malformed message is encountered.
  virtual void deserialize(
      const std::string& message,
      const size_t index,
      VectorPtr& vec,
      std::vector<vector_size_t>& invalidRows) {
    if (!deserialize(message, index, vec)) {
      invalidRows.push_back(index);
    }
  }

 protected:
  RowTypePtr outputType_;
  memory::MemoryPool* memoryPool_;
  bool ignoreParseErrors_;
  uint64_t deserializeFailed_{0};
};

using RecordDeserializerPtr = std::shared_ptr<RecordDeserializer>;

} // namespace facebook::velox::connector::format
