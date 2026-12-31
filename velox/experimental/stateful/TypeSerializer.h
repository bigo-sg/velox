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

#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <sstream>
#include <type_traits>
#include <typeindex>
#include <typeinfo>
#include <vector>
#include "velox/common/memory/MemoryPool.h"
#include "velox/experimental/stateful/state/StateByteStream.h"
#include "velox/serializers/PrestoSerializer.h"
#include "velox/type/FloatingPointUtil.h"
#include "velox/type/HugeInt.h"
#include "velox/type/StringView.h"
#include "velox/type/Timestamp.h"
#include "velox/type/Type.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::stateful {

template <typename T>
struct is_shared_ptr : std::false_type {};
template <typename T>
struct is_shared_ptr<std::shared_ptr<T>> : std::true_type {};
template <typename T>
inline constexpr bool is_shared_ptr_v = is_shared_ptr<T>::value;

template <typename T, typename = void>
struct is_less_comparable : std::false_type {};
template <typename T>
struct is_less_comparable<
    T,
    std::void_t<decltype(std::declval<const T&>() < std::declval<const T&>())>>
    : std::true_type {};

/// Type erasure over the serializer's value type, the way velox's OpaqueType
/// serialization registry does it (type/Type.h): a value travels as a
/// shared_ptr<const void> handle and the typed layer restores the type
/// with a static_pointer_cast, which is exact because the serializer's D is
/// the only type that ever produced the handle. Two producers, two readers:
///
/// - eraseType: the owning form, for a value a storage keeps. A shared_ptr
///   value aliases its pointee (no copy); any other value is boxed into a
///   make_shared<const D> (one copy, one allocation).
/// - viewType: the non-owning form, for a value a storage only compares -
///   a map state's user key in get / remove. No box, no copy: the handle
///   points at the caller's object, which the caller keeps alive for the
///   call. A storage must not keep a view handle past the call.
/// - restoreType: the typed value, for a value the caller takes away. A
///   shared_ptr D is materialized (one refcount bump); any other D is
///   copied.
/// - restoreTypeRef: the read form, for the typed methods' const D& - a
///   shared_ptr D is materialized as above, any other D is referenced in
///   place. No copy in either case.
///
/// These are value semantics: a stored handle is an owning copy or a share
/// of an immutable value, and nothing writes a handle back into a storage.
/// They are not a mutable lease on stored state (no dirty tracking; the
/// const_pointer_cast in restoreType only drops the handle's const for a
/// shared_ptr owner). A write-back backend that wants "borrow, mutate,
/// commit" needs an explicit mutate / commit interface, not these erasers.
template <typename D>
std::shared_ptr<const void> eraseType(const D& value) {
  if constexpr (is_shared_ptr_v<D>) {
    return std::static_pointer_cast<const void>(value);
  } else {
    return std::make_shared<const D>(value);
  }
}

template <typename D>
std::shared_ptr<const void> viewType(const D& value) {
  if constexpr (is_shared_ptr_v<D>) {
    return std::static_pointer_cast<const void>(value);
  } else {
    return std::shared_ptr<const void>(std::shared_ptr<const void>{}, &value);
  }
}

template <typename D>
D restoreType(const std::shared_ptr<const void>& handle) {
  if constexpr (is_shared_ptr_v<D>) {
    // The const is the handle's, not the pointee's: eraseType aliased a
    // non-const shared_ptr<D::element_type>, so handing the value back to
    // its owner drops the nominal const.
    return std::const_pointer_cast<typename D::element_type>(
        std::static_pointer_cast<const typename D::element_type>(handle));
  } else {
    return *std::static_pointer_cast<const D>(handle);
  }
}

template <typename D>
decltype(auto) restoreTypeRef(const std::shared_ptr<const void>& handle) {
  if constexpr (is_shared_ptr_v<D>) {
    return restoreType<D>(handle);
  } else {
    return *std::static_pointer_cast<const D>(handle);
  }
}

class TypeBaseSerializer {
 public:
  TypeBaseSerializer() {}
  virtual ~TypeBaseSerializer() = default;

  /// Identity of the serialized layout: a canonical, host-independent
  /// string naming the type and its encoding (for instance
  /// "timestamp(raw:i64,i32)"). The checkpoint header carries it and
  /// restore cross-checks it against the registered states' serializers.
  /// Serializers without a declared id fail here rather than silently
  /// matching every other undeclared serializer.
  virtual std::string schemaId() const {
    VELOX_NYI("This serializer does not declare a schema id");
  }

  /// The C++ type behind the handles this serializer produces and
  /// consumes (typeid of TypeSerializer<D>'s D): the in-process half of a
  /// state's type identity, compared by the registry on same-name reuse
  /// and never written into a checkpoint.
  virtual std::type_index runtimeType() const {
    VELOX_NYI("This serializer does not declare its runtime type");
  }

  /// The type-erased form of the typed methods TypeSerializer<D> declares
  /// (it implements these through its D): a holder of values as
  /// shared_ptr<void> handles - a storage that does not know D -
  /// serializes, deserializes and orders them through the serializer
  /// object, whose type carries D. lessTypeErased orders two handles as
  /// D's operator< does; it is the map state's user-key order.
  virtual std::string serializeTypeErased(
      const std::shared_ptr<const void>& value) {
    VELOX_NYI("This serializer does not support type-erased serialization");
  }

  virtual std::shared_ptr<const void> deserializeTypeErased(
      std::string_view bytes) {
    VELOX_NYI("This serializer does not support type-erased deserialization");
  }

  /// Decodes bytes produced by serializeCanonicalKey(). Serializers whose
  /// canonical encoding differs from serializeTypeErased() must override this
  /// method so MapState iteration returns the same keys that point lookups use.
  virtual std::shared_ptr<const void> deserializeCanonicalKey(
      std::string_view bytes) {
    return deserializeTypeErased(bytes);
  }

  virtual bool lessTypeErased(
      const std::shared_ptr<const void>& a,
      const std::shared_ptr<const void>& b) {
    VELOX_NYI("This serializer does not order its values");
  }

  /// Whether the serialized bytes identify a key under lessTypeErased.
  /// Equivalent keys must serialize to identical bytes.
  virtual bool hasCanonicalKeyEncoding() const {
    return false;
  }

  virtual std::string serializeCanonicalKey(
      const std::shared_ptr<const void>& key) {
    return serializeTypeErased(key);
  }

  /// Stable identity of the equality induced by lessTypeErased. A serializer
  /// used for persisted MapState keys must version that rule and the
  /// byte representation produced by serializeCanonicalKey, if used.
  virtual std::string keyEqualitySchemaId() const {
    VELOX_UNSUPPORTED(
        "MapState key serializer must declare a key equality schema");
  }
};

using TypeSerializerPtr = std::shared_ptr<TypeBaseSerializer>;

template <typename D>
class TypeSerializer : public TypeBaseSerializer {
 public:
  TypeSerializer() : TypeBaseSerializer() {}
  ~TypeSerializer() override = default;

  std::type_index runtimeType() const override {
    return typeid(D);
  }

  /// Serialize the given value to char array.
  virtual std::string serialize(const D& data) = 0;

  /// Deserialize the given bytes to a value. 'str' is a zero-copy view into
  /// the checkpoint buffer; implementations must not keep the view (or
  /// pointers into it) beyond the returned value's own construction.
  virtual D deserialize(std::string_view str) = 0;

  /// Type-erased serialization over the two methods above; see
  /// TypeBaseSerializer.
  std::string serializeTypeErased(
      const std::shared_ptr<const void>& value) override {
    return serialize(restoreType<D>(value));
  }

  std::shared_ptr<const void> deserializeTypeErased(
      std::string_view bytes) override {
    return eraseType<D>(deserialize(bytes));
  }

  bool lessTypeErased(
      const std::shared_ptr<const void>& a,
      const std::shared_ptr<const void>& b) override {
    if constexpr (std::is_floating_point_v<D>) {
      return util::floating_point::NaNAwareLessThan<D>{}(
          restoreTypeRef<D>(a), restoreTypeRef<D>(b));
    } else if constexpr (is_less_comparable<D>::value) {
      return restoreTypeRef<D>(a) < restoreTypeRef<D>(b);
    } else {
      VELOX_NYI("Values of this type are not ordered");
    }
  }

 protected:
  std::unique_ptr<ByteInputStream> toByteStream(
      const char* data,
      const size_t len) {
    ByteRange byteRange{
        reinterpret_cast<uint8_t*>(const_cast<char*>(data)),
        static_cast<int64_t>(len),
        0};
    return std::make_unique<BufferInputStream>(
        std::vector<ByteRange>{{byteRange}});
  }
};

template <typename D>
class ValueSerializer : public TypeSerializer<D> {
 public:
  ValueSerializer() : TypeSerializer<D>() {}

  bool hasCanonicalKeyEncoding() const override {
    // A derived serializer can change the ordering or the encoding.
    return typeid(*this) == typeid(ValueSerializer<D>) &&
        (std::is_integral_v<D> || std::is_floating_point_v<D> ||
         std::is_same_v<D, std::string> || std::is_same_v<D, Timestamp>);
  }

  std::string serializeCanonicalKey(
      const std::shared_ptr<const void>& key) override {
    if constexpr (std::is_floating_point_v<D>) {
      if (typeid(*this) == typeid(ValueSerializer<D>)) {
        D value = restoreTypeRef<D>(key);
        if (value == 0) {
          value = 0;
        } else if (std::isnan(value)) {
          value = std::numeric_limits<D>::quiet_NaN();
        }
        return serialize(value);
      }
    }
    return this->serializeTypeErased(key);
  }

  std::string keyEqualitySchemaId() const override {
    // A subclass may change lessTypeErased. It must declare its own rule.
    VELOX_CHECK(
        typeid(*this) == typeid(ValueSerializer<D>),
        "MapState key serializer must declare a key equality schema");
    if constexpr (std::is_floating_point_v<D>) {
      return "floating-point-nan-aware-v1";
    }
    return "value-order-v1";
  }

  std::string schemaId() const override {
    if constexpr (std::is_same_v<D, int8_t>) {
      return "i8";
    } else if constexpr (std::is_same_v<D, uint8_t>) {
      return "u8";
    } else if constexpr (std::is_same_v<D, int16_t>) {
      return "i16";
    } else if constexpr (std::is_same_v<D, uint16_t>) {
      return "u16";
    } else if constexpr (std::is_same_v<D, int32_t>) {
      return "i32";
    } else if constexpr (std::is_same_v<D, uint32_t>) {
      return "u32";
    } else if constexpr (std::is_same_v<D, int64_t>) {
      return "i64";
    } else if constexpr (std::is_same_v<D, uint64_t>) {
      return "u64";
    } else if constexpr (std::is_same_v<D, int128_t>) {
      return "i128";
    } else if constexpr (std::is_same_v<D, uint128_t>) {
      return "u128";
    } else if constexpr (std::is_same_v<D, float>) {
      return "f32";
    } else if constexpr (std::is_same_v<D, double>) {
      return "f64";
    } else if constexpr (std::is_same_v<D, bool>) {
      return "bool";
    } else if constexpr (std::is_same_v<D, StringView>) {
      return "varchar";
    } else if constexpr (std::is_same_v<D, Timestamp>) {
      return "timestamp(raw:i64,i32)";
    } else {
      VELOX_FAIL("Type {} is not supported", typeid(D).name());
    }
  }

  std::string serialize(const D& t) override {
    if constexpr (
        std::is_same_v<D, int8_t> || std::is_same_v<D, int16_t> ||
        std::is_same_v<D, int32_t> || std::is_same_v<D, int64_t> ||
        std::is_same_v<D, int128_t> || std::is_same_v<D, uint8_t> ||
        std::is_same_v<D, uint16_t> || std::is_same_v<D, uint32_t> ||
        std::is_same_v<D, uint64_t> || std::is_same_v<D, uint128_t> ||
        std::is_same_v<D, float> || std::is_same_v<D, double>) {
      return littleEndianBytes(t);
    } else if constexpr (std::is_same_v<D, bool>) {
      return std::string(1, t ? '\x01' : '\x00');
    } else if constexpr (std::is_same_v<D, StringView>) {
      return std::string(t.data(), t.size());
    } else if constexpr (std::is_same_v<D, Timestamp>) {
      // The raw (seconds, nanos) pair, little-endian: the full nanosecond
      // precision round-trips, the same raw pair the key path carries.
      return littleEndianBytes(t.getSeconds()) +
          littleEndianBytes(static_cast<uint32_t>(t.getNanos()));
    } else {
      VELOX_FAIL("Type {} is not supported", typeid(D).name());
    }
  }

  D deserialize(std::string_view str) override {
    if constexpr (
        std::is_same_v<D, int8_t> || std::is_same_v<D, int16_t> ||
        std::is_same_v<D, int32_t> || std::is_same_v<D, int64_t> ||
        std::is_same_v<D, int128_t> || std::is_same_v<D, uint8_t> ||
        std::is_same_v<D, uint16_t> || std::is_same_v<D, uint32_t> ||
        std::is_same_v<D, uint64_t> || std::is_same_v<D, uint128_t> ||
        std::is_same_v<D, float> || std::is_same_v<D, double>) {
      return littleEndianValue<D>(str);
    } else if constexpr (std::is_same_v<D, bool>) {
      VELOX_CHECK_EQ(
          str.size(), 1, "Invalid state encoding: truncated boolean value");
      return str[0] != '\x00';
    } else if constexpr (std::is_same_v<D, StringView>) {
      // Borrowed result: the StringView points into 'str'; the caller must
      // copy it (as FlatVector::set does) if it outlives the checkpoint
      // buffer.
      return StringView(str.data(), str.size());
    } else if constexpr (std::is_same_v<D, Timestamp>) {
      VELOX_CHECK_EQ(
          str.size(),
          sizeof(int64_t) + sizeof(uint32_t),
          "Invalid state encoding: truncated timestamp value");
      return Timestamp(
          littleEndianValue<int64_t>(str.substr(0, sizeof(int64_t))),
          littleEndianValue<uint32_t>(str.substr(sizeof(int64_t))));
    } else {
      VELOX_FAIL("Type {} is not supported", typeid(D).name());
    }
  }
};

template <typename D>
class ComplexVectorSerializer : public TypeSerializer<D> {
 public:
  ComplexVectorSerializer(const TypePtr& dataType, memory::MemoryPool* pool)
      : dataType_(dataType),
        pool_(pool),
        serde_(std::make_shared<serializer::presto::PrestoVectorSerde>()) {
    checkTypes();
  }

  std::string schemaId() const override {
    return "presto-lossless:" + dataType_->toString();
  }

  std::string serialize(const D& t) override {
    // A non-null vector always has a Presto column header, even at size zero.
    if (!t) {
      return {};
    }
    std::ostringstream output;
    serde_->serializeSingleColumn(t, &serdeOptions_, pool_, &output);
    return output.str();
  }

  D deserialize(std::string_view str) override {
    if (str.empty()) {
      return nullptr;
    }
    auto byteStream = TypeSerializer<D>::toByteStream(str.data(), str.size());
    VectorPtr vec;
    serde_->deserializeSingleColumn(
        byteStream.get(), pool_, dataType_, &vec, &serdeOptions_);
    if constexpr (std::is_same_v<D, RowVectorPtr>) {
      return std::dynamic_pointer_cast<RowVector>(vec);
    } else if constexpr (std::is_same_v<D, ArrayVectorPtr>) {
      return std::dynamic_pointer_cast<ArrayVector>(vec);
    } else if constexpr (std::is_same_v<D, MapVectorPtr>) {
      return std::dynamic_pointer_cast<MapVector>(vec);
    } else {
      VELOX_FAIL(
          "Vector type not valid, this complex vector seralizer can only suupport rowvector/arrayvector/mapvector.");
    }
  }

  const TypePtr& getDataType() const {
    return dataType_;
  }

 private:
  const TypePtr dataType_;
  memory::MemoryPool* pool_;
  const std::shared_ptr<serializer::presto::PrestoVectorSerde> serde_;
  const serializer::presto::PrestoVectorSerde::PrestoOptions serdeOptions_{
      true,
      common::CompressionKind::CompressionKind_NONE};

  void checkTypes() {
    if (!std::is_same_v<D, RowVectorPtr> &&
        !std::is_same_v<D, ArrayVectorPtr> &&
        !std::is_same_v<D, MapVectorPtr>) {
      VELOX_FAIL(
          "Vector type not valid, this complex vector seralizer can only suupport rowvector/arrayvector/mapvector.");
    }
  }
};

/// Serializes a shared value as a null flag byte followed by the inner
/// serializer's payload, so a null pointee round-trips as nullptr. Used for
/// value-state values, which are nullable pointer types.
template <typename T>
class SharedPtrSerializer : public TypeSerializer<std::shared_ptr<T>> {
 public:
  explicit SharedPtrSerializer(std::shared_ptr<TypeSerializer<T>> inner)
      : inner_(std::move(inner)) {}

  std::string schemaId() const override {
    return "shared_ptr<" + inner_->schemaId() + ">";
  }

  std::string serialize(const std::shared_ptr<T>& value) override {
    if (value == nullptr) {
      return std::string(1, static_cast<char>(0));
    }
    return std::string(1, static_cast<char>(1)) + inner_->serialize(*value);
  }

  std::shared_ptr<T> deserialize(std::string_view str) override {
    VELOX_CHECK(!str.empty(), "Missing null flag in the shared value payload");
    const char flag = str[0];
    VELOX_CHECK(
        flag == 0 || flag == 1,
        "Invalid state encoding: shared value null flag must be 0 or 1, got {}",
        static_cast<int>(flag));
    if (flag == 0) {
      return nullptr;
    }
    // string_view::substr is O(1): the inner serializer reads the payload
    // straight out of the checkpoint buffer.
    return std::make_shared<T>(inner_->deserialize(str.substr(1)));
  }

 private:
  const std::shared_ptr<TypeSerializer<T>> inner_;
};

inline TypeSerializerPtr createSerializer(
    const TypePtr& type,
    const bool isUnsigned = false,
    memory::MemoryPool* pool = nullptr) {
  const TypeKind kind = type->kind();
  if (kind == TypeKind::INTEGER) {
    if (isUnsigned) {
      return std::make_shared<ValueSerializer<uint32_t>>();
    } else {
      return std::make_shared<ValueSerializer<int32_t>>();
    }
  } else if (kind == TypeKind::BIGINT) {
    if (isUnsigned) {
      return std::make_shared<ValueSerializer<uint64_t>>();
    } else {
      return std::make_shared<ValueSerializer<int64_t>>();
    }
  } else if (kind == TypeKind::HUGEINT) {
    if (isUnsigned) {
      return std::make_shared<ValueSerializer<uint128_t>>();
    } else {
      return std::make_shared<ValueSerializer<int128_t>>();
    }
  } else if (kind == TypeKind::SMALLINT) {
    if (isUnsigned) {
      return std::make_shared<ValueSerializer<uint16_t>>();
    } else {
      return std::make_shared<ValueSerializer<int16_t>>();
    }
  } else if (kind == TypeKind::TINYINT) {
    if (isUnsigned) {
      return std::make_shared<ValueSerializer<uint8_t>>();
    } else {
      return std::make_shared<ValueSerializer<int8_t>>();
    }
  } else if (kind == TypeKind::REAL) {
    using T5 = TypeTraits<TypeKind::REAL>::NativeType;
    return std::make_shared<ValueSerializer<T5>>();
  } else if (kind == TypeKind::DOUBLE) {
    using T6 = TypeTraits<TypeKind::DOUBLE>::NativeType;
    return std::make_shared<ValueSerializer<T6>>();
  } else if (kind == TypeKind::BOOLEAN) {
    using T7 = TypeTraits<TypeKind::BOOLEAN>::NativeType;
    return std::make_shared<ValueSerializer<T7>>();
  } else if (kind == TypeKind::VARCHAR) {
    using T8 = TypeTraits<TypeKind::VARCHAR>::NativeType;
    return std::make_shared<ValueSerializer<T8>>();
  } else if (kind == TypeKind::VARBINARY) {
    using T10 = TypeTraits<TypeKind::VARBINARY>::NativeType;
    return std::make_shared<ValueSerializer<T10>>();
  } else if (kind == TypeKind::TIMESTAMP) {
    using T9 = TypeTraits<TypeKind::TIMESTAMP>::NativeType;
    return std::make_shared<ValueSerializer<T9>>();
  } else if (kind == TypeKind::ROW) {
    const std::shared_ptr<const RowType> rowType =
        std::dynamic_pointer_cast<const RowType>(type);
    return std::make_shared<ComplexVectorSerializer<RowVectorPtr>>(
        rowType, pool);
  } else if (kind == TypeKind::ARRAY) {
    const std::shared_ptr<const ArrayType> arrayType =
        std::dynamic_pointer_cast<const ArrayType>(type);
    return std::make_shared<ComplexVectorSerializer<ArrayVectorPtr>>(
        arrayType, pool);
  } else if (kind == TypeKind::MAP) {
    const std::shared_ptr<const MapType> mapType =
        std::dynamic_pointer_cast<const MapType>(type);
    return std::make_shared<ComplexVectorSerializer<MapVectorPtr>>(
        mapType, pool);
  } else {
    VELOX_FAIL("Type {} not supported", type->name());
  }
}
} // namespace facebook::velox::stateful
