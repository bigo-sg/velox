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

#include <memory>
#include <string>
#include <typeindex>
#include <typeinfo>
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/Namespace.h"

namespace facebook::velox::stateful {

/// Serializes VoidNamespace. The namespace is stateless: any payload is
/// empty and all instances are equal.
class VoidNamespaceSerializer : public TypeSerializer<VoidNamespace> {
 public:
  std::string schemaId() const override {
    return "void";
  }

  bool hasCanonicalKeyEncoding() const override {
    return true;
  }

  std::string keyEqualitySchemaId() const override {
    return "void-v1";
  }

  std::string serialize(const VoidNamespace& /* ns */) override {
    return "";
  }

  VoidNamespace deserialize(std::string_view /* str */) override {
    return VoidNamespace{};
  }
};

/// The namespace's runtime carrier across the engine boundary: what a
/// state creation entry receives in place of the static namespace type,
/// in the shape of Flink's createInternalState, which receives the
/// namespace serializer as an argument. Erases the namespace dimension to
/// the Namespace contract; the schema id identifies the namespace type in
/// the registry's name-reuse checks and the checkpoint schema table.
class NamespaceSerializer : public TypeBaseSerializer {
 public:
  /// Serializes 'ns'; all namespaces stored in one state share the type
  /// this serializer was created for.
  virtual std::string serialize(const Namespace& ns) = 0;

  /// Encodes identity for a storage that compares key bytes. Identical
  /// keys must correspond exactly to Namespace::equals().
  virtual std::string serializeKey(const Namespace& ns) = 0;

  /// Returns an owning namespace; implementations must not keep the view
  /// (or pointers into it) beyond the returned value's own construction.
  virtual std::shared_ptr<const Namespace> deserialize(
      std::string_view bytes) = 0;

  /// The namespace kind this serializer serves (Namespace::kind()). A state
  /// admits only namespaces of its serializer's kind, so a namespace of
  /// another kind fails at the state's entry points instead of being probed
  /// with; the schema id above stays for checkpoint metadata.
  virtual uint32_t kind() const = 0;

  /// The entry-point guard every state runs before it probes, updates or
  /// removes with a namespace: a namespace of another kind fails here. One
  /// rule for the aggregating state and the value / list / map storages
  /// alike, so none of them carries its own copy.
  void check(const Namespace& ns) const {
    VELOX_CHECK_EQ(
        ns.kind(),
        kind(),
        "This state holds namespaces of kind {} and cannot take one of kind {}",
        kind(),
        ns.kind());
  }
};

/// The N-typed binding of NamespaceSerializer: wraps a TypeSerializer<N>,
/// upcasting namespaces on serialize and boxing the deserialized value.
template <typename N>
class TypedNamespaceSerializer : public NamespaceSerializer {
 public:
  explicit TypedNamespaceSerializer(
      std::shared_ptr<TypeSerializer<N>> serializer)
      : serializer_(std::move(serializer)) {}

  std::string schemaId() const override {
    return serializer_->schemaId();
  }

  bool hasCanonicalKeyEncoding() const override {
    return serializer_->hasCanonicalKeyEncoding();
  }

  std::string keyEqualitySchemaId() const override {
    return serializer_->keyEqualitySchemaId();
  }

  // The C++ type behind the namespaces this serializer serves: N itself,
  // so a registry can tell two namespace types with one serialized layout
  // apart.
  std::type_index runtimeType() const override {
    return typeid(N);
  }

  // The kind is a property of the type (Namespace::kKind), read without
  // an instance: a namespace type need not be default-constructible - a
  // window namespace has no meaningful default. A type without kKind fails
  // here, at the trait that binds it.
  static_assert(
      N::kKind > 0,
      "Namespace kinds are numbered from 1; 0 is reserved");
  uint32_t kind() const override {
    return N::kKind;
  }

  // The cold path, taken once per entry at snapshot: the kind check is the
  // same one the states run, and the checked narrow behind it catches a
  // namespace whose type claims this kind without being N.
  std::string serialize(const Namespace& ns) override {
    return serializer_->serialize(checkedNamespace(ns));
  }

  std::string serializeKey(const Namespace& ns) override {
    return serializer_->serializeCanonicalKey(viewType(checkedNamespace(ns)));
  }

  std::shared_ptr<const Namespace> deserialize(
      std::string_view bytes) override {
    return std::make_shared<N>(serializer_->deserialize(bytes));
  }

 private:
  const N& checkedNamespace(const Namespace& ns) const {
    check(ns);
    const auto* typed = dynamic_cast<const N*>(&ns);
    VELOX_CHECK_NOT_NULL(
        typed,
        "Namespace kind {} does not belong to namespace type {}",
        N::kKind,
        typeid(N).name());
    return *typed;
  }

  std::shared_ptr<TypeSerializer<N>> serializer_;
};

/// Compile-time binding of a namespace type to its serializer, in the
/// shape of TypeTraits: the primary template is undefined, so a namespace
/// type without a specialization fails to compile where a handle
/// constructs its serializer; a new namespace type plugs in here.
template <typename N>
struct NamespaceSerializerTraits;

template <>
struct NamespaceSerializerTraits<VoidNamespace> {
  static std::shared_ptr<NamespaceSerializer> create() {
    return std::make_shared<TypedNamespaceSerializer<VoidNamespace>>(
        std::make_shared<VoidNamespaceSerializer>());
  }
};

} // namespace facebook::velox::stateful
