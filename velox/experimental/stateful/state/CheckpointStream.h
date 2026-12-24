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
#include <string>
#include <string_view>
#include <utility>

#include <folly/hash/Checksum.h>

#include "velox/common/base/Exceptions.h"
#include "velox/experimental/stateful/state/StateByteStream.h"

namespace facebook::velox::stateful {

/// Magic at the head of every keyed-state checkpoint stream.
constexpr std::string_view kCheckpointMagic = "VSKV";

/// Version of the keyed-state checkpoint byte format. It changes only when
/// the layout described in this header changes; streams of other versions
/// are rejected at restore.
constexpr uint8_t kCheckpointFormatVersion = 1;

/// Bits of the header flags byte.
/// Little-endian: every integer and every length prefix in the stream is
/// little-endian. Always set by this writer — the format has no big-endian
/// variant; the bit makes the byte order explicit on the wire.
constexpr uint8_t kCheckpointFlagLittleEndian = 0x01;
/// The stream ends with a CRC-32 trailer covering every byte before it.
/// Storage layers that verify integrity themselves (HDFS and its .crc side
/// files, for instance) allow the writer to turn the trailer off; the
/// reader honors the flag either way.
constexpr uint8_t kCheckpointFlagCrcTrailer = 0x02;

/// Size of the fixed header: the magic, the version, the flags and the
/// three key-group labels.
constexpr size_t kCheckpointHeaderSize =
    kCheckpointMagic.size() + 2 + 3 * sizeof(uint32_t);

/// CRC-32 (the zlib polynomial) of the given bytes: the value the stream
/// trailer carries. folly::crc32 is the raw chainable register value; the
/// xor finalizes it to the standard checksum ("123456789" hashes to
/// 0xCBF43926).
inline uint32_t checkpointCrc32(std::string_view bytes) {
  return folly::crc32(
             reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size()) ^
      0xFFFFFFFF;
}

/// The fixed header every stream starts with. The three labels describe the
/// writer's key-group space: 'maxParallelism' defines the space (hash %
/// maxParallelism) and stays constant across rescale; 'startKeyGroup' and
/// 'numKeyGroups' describe the sub-range the stream covers.
struct CheckpointHeader {
  uint8_t flags{};
  uint32_t maxParallelism{};
  uint32_t startKeyGroup{};
  uint32_t numKeyGroups{};
};

/// Receives a checkpoint stream as it is produced. snapshot() writes the
/// stream through this interface in write order; a sink may hand the bytes
/// to storage incrementally and must not require them to be buffered in
/// full.
///
/// TODO: reserve a slot for external references. An entry whose state lives
/// outside the stream (an offset into a shared file, for instance) needs a
/// place to register that reference next to its payload frame; the format
/// has no such slot yet, and entries today always inline their payload.
class CheckpointSink {
 public:
  virtual ~CheckpointSink() = default;

  /// Appends the bytes to the stream, in write order.
  virtual void append(std::string_view bytes) = 0;
};

/// Supplies a checkpoint stream as it is read back. restore() consumes the
/// stream through this interface and must not assume the whole stream is
/// buffered; a chunked delivery (a network read, for instance) must work.
class CheckpointSource {
 public:
  virtual ~CheckpointSource() = default;

  /// Returns the next chunk of up to 'maxSize' bytes. The returned bytes
  /// stay valid until the next next() call on the same source; an empty
  /// return value ends the stream. 'maxSize' must be positive: a zero is
  /// not a request for zero bytes, it is indistinguishable from the end of
  /// the stream.
  virtual std::string_view next(size_t maxSize) = 0;
};

/// A CheckpointSink over an in-memory buffer: the whole stream is
/// accumulated and moved out at the end.
class BufferCheckpointSink : public CheckpointSink {
 public:
  void append(std::string_view bytes) override {
    buffer_.append(bytes.data(), bytes.size());
  }

  /// Moves the accumulated stream out; the sink is empty afterwards.
  std::string finish() {
    return std::move(buffer_);
  }

 private:
  std::string buffer_;
};

/// A CheckpointSource over an in-memory buffer, delivering it in chunks of
/// up to the requested size.
class BufferCheckpointSource : public CheckpointSource {
 public:
  explicit BufferCheckpointSource(std::string_view bytes) : bytes_(bytes) {}

  std::string_view next(size_t maxSize) override {
    VELOX_CHECK_GT(
        maxSize,
        0,
        "CheckpointSource::next needs a positive maxSize: an empty return ends the stream");
    const size_t length = std::min(maxSize, bytes_.size() - offset_);
    std::string_view chunk(bytes_.data() + offset_, length);
    offset_ += length;
    return chunk;
  }

 private:
  std::string_view bytes_;
  size_t offset_{0};
};

using CheckpointWriter = StateByteWriter;
using CheckpointReader = StateByteReader;

inline void writeCheckpointHeader(
    CheckpointWriter& writer,
    const CheckpointHeader& header) {
  for (const char c : kCheckpointMagic) {
    writer.writeUInt8(static_cast<uint8_t>(c));
  }
  writer.writeUInt8(kCheckpointFormatVersion);
  writer.writeUInt8(header.flags);
  writer.writeUInt32(header.maxParallelism);
  writer.writeUInt32(header.startKeyGroup);
  writer.writeUInt32(header.numKeyGroups);
}

/// Reads and validates the fixed header — the magic, the version, the
/// little-endian flag; the remaining flags are returned for the caller to
/// act on.
inline CheckpointHeader readCheckpointHeader(CheckpointReader& reader) {
  for (const char c : kCheckpointMagic) {
    VELOX_CHECK_EQ(
        reader.readUInt8(),
        static_cast<uint8_t>(c),
        "Corrupt checkpoint: bad magic, not a keyed-state checkpoint stream");
  }
  VELOX_CHECK_EQ(
      reader.readUInt8(),
      kCheckpointFormatVersion,
      "Unsupported checkpoint format version");
  CheckpointHeader header;
  header.flags = reader.readUInt8();
  VELOX_CHECK(
      (header.flags & kCheckpointFlagLittleEndian) != 0,
      "Corrupt checkpoint: checkpoint streams are little-endian only");
  header.maxParallelism = reader.readUInt32();
  header.startKeyGroup = reader.readUInt32();
  header.numKeyGroups = reader.readUInt32();
  return header;
}

/// One entry is always three length-prefixed frames — namespace, key,
/// payload — whatever the state kind; kind-specific structure lives inside
/// the payload frame. This pair is the single read/write path for entries,
/// shared by parsing and skipping, so the layout has exactly one
/// definition.
inline void writeEntryFrames(
    CheckpointWriter& writer,
    std::string_view ns,
    std::string_view key,
    std::string_view payload) {
  writer.writeBytes(ns);
  writer.writeBytes(key);
  writer.writeBytes(payload);
}

struct CheckpointEntryFrames {
  std::string_view ns;
  std::string_view key;
  std::string_view payload;
};

inline CheckpointEntryFrames readEntryFrames(CheckpointReader& reader) {
  CheckpointEntryFrames frames;
  frames.ns = reader.readBytes();
  frames.key = reader.readBytes();
  frames.payload = reader.readBytes();
  return frames;
}

} // namespace facebook::velox::stateful
