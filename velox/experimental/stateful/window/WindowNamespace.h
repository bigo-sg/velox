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
#include <sstream>
#include <string>

#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/Namespace.h"
#include "velox/experimental/stateful/state/NamespaceSerializer.h"

namespace facebook::velox::stateful {

/// Namespace for aligned windows (TUMBLE / HOP / CUMULATE): the window is
/// identified by the slice-end epoch-millis, mirroring Flink's Long
/// namespace for slicing window processors. Two slices are equal iff their
/// sliceEnd values are equal.
constexpr uint32_t kSliceEndNamespaceKind = 2;

class SliceEndNs : public Namespace {
 public:
  static constexpr uint32_t kKind = kSliceEndNamespaceKind;

  explicit SliceEndNs(int64_t sliceEnd) : sliceEnd_(sliceEnd) {}

  uint32_t kind() const override {
    return kKind;
  }

  /// An owning immutable copy for a state entry (Namespace contract).
  std::shared_ptr<const Namespace> clone() const override {
    return std::make_shared<SliceEndNs>(*this);
  }

  int64_t sliceEnd() const {
    return sliceEnd_;
  }

  bool equals(const Namespace& other) const override {
    auto* that = dynamic_cast<const SliceEndNs*>(&other);
    return that != nullptr && sliceEnd_ == that->sliceEnd_;
  }

  /// Value equality (timer infrastructure compares namespaces by
  /// operator==, TimerHeapInternalTimer).
  bool operator==(const SliceEndNs& other) const {
    return sliceEnd_ == other.sliceEnd_;
  }

  uint64_t hash() const override {
    // Mix the full 64 bits into the (K, N) composite hash: a plain
    // low-bits identity would collide with the key hash on every probe.
    uint64_t h = static_cast<uint64_t>(sliceEnd_);
    h ^= h >> 33;
    h *= 0xff51afd7ed558ccdULL;
    h ^= h >> 33;
    return h;
  }

 private:
  int64_t sliceEnd_;
};

} // namespace facebook::velox::stateful

namespace facebook::velox::stateful {

/// Serializes SliceEndNs as a fixed-width int64 frame in little-endian
/// order, the byte order of every other fixed-width field in a checkpoint
/// stream, so that a checkpoint stays readable across hosts.
class SliceEndNsSerializer : public TypeSerializer<SliceEndNs> {
 public:
  std::string schemaId() const override {
    return "slice-end";
  }

  std::string serialize(const SliceEndNs& ns) override {
    return littleEndianBytes(ns.sliceEnd());
  }

  SliceEndNs deserialize(std::string_view str) override {
    VELOX_CHECK_EQ(
        str.size(), sizeof(int64_t), "SliceEndNs frame must be 8 bytes");
    return SliceEndNs(littleEndianValue<int64_t>(str));
  }
};

template <>
struct NamespaceSerializerTraits<SliceEndNs> {
  static std::shared_ptr<NamespaceSerializer> create() {
    return std::make_shared<TypedNamespaceSerializer<SliceEndNs>>(
        std::make_shared<SliceEndNsSerializer>());
  }
};

} // namespace facebook::velox::stateful
