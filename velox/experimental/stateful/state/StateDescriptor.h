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

#include <functional>
#include <memory>
#include <string>
#include <vector>
#include "velox/common/base/Exceptions.h"
#include "velox/common/memory/MemoryPool.h"
#include "velox/exec/RowContainer.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/type/Type.h"
#include "velox/vector/BaseVector.h"

namespace facebook::velox::stateful {

// This class is relevant to Flink org.apache.flink.api.common.StateDescriptor.
class StateDescriptor {
 public:
  StateDescriptor(
      const std::string& name,
      const std::string& operatorId = "",
      memory::MemoryPool* pool = nullptr)
      : name_(name), operatorId_(operatorId), pool_(pool) {}

  const std::string name() const {
    return name_;
  }

  const std::string operatorId() const {
    return operatorId_;
  }

  memory::MemoryPool* memoryPool() const {
    return pool_;
  }

 protected:
 private:
  const std::string name_;
  const std::string operatorId_;
  memory::MemoryPool* pool_;
};

// Descriptor of an AggregatingState: the value rows are an accumulator
// layout RowContainer built from 'accumulators' (one entry per aggregate, in
// aggregate order), plus how rows are constructed and merged back from
// intermediate results (operator-registered callbacks wrapping
// Aggregate::initializeNewGroups / addSingleGroupIntermediateResults over the
// operator's own aggregates). Mirrors Flink AggregatingStateDescriptor
// holding createAccumulator. The state layer has zero dependency on
// AggregateInfo: it drives construction and checkpoint round-trips entirely
// through the accumulator array and the two callbacks, and takes the
// aggregate functions themselves ('aggregates') for one purpose only - wiring
// each function to the accumulator layout of the state's value storage, so
// the functions are ready for the first rows() call and the operator never
// touches that storage.
class AggregatingStateDescriptor : public StateDescriptor {
 public:
  // Initializes freshly materialized value rows; invoked by the state once
  // per batch of misses (a single miss arrives as a one-row array). The
  // batch shape matches Aggregate::initializeNewGroups. Operator-supplied so
  // that the state never orchestrates accumulation itself.
  using InitRowsCallback = std::function<void(char** rows, size_t numRows)>;

  // Merges row 0 of 'columns' (one one-row intermediate column per
  // accumulator, in descriptor order; produced by Accumulator::extractForSpill
  // on the snapshot side) into the accumulators of 'row'. Invoked by the state
  // on restore, after 'initializeRows' has constructed the fresh accumulators —
  // the same construct-then-merge sequence velox uses to reload spilled
  // aggregation state. One keyed entry restores one row, so the columns
  // always carry exactly one row.
  using MergeRowCallback =
      std::function<void(char* row, const std::vector<VectorPtr>& columns)>;

  /// 'aggregates' are the aggregate functions behind 'accumulators', one per
  /// accumulator in the same order: the state wires each function (allocator
  /// and row offsets) to its accumulator column when it builds the value
  /// storage.
  AggregatingStateDescriptor(
      const std::string& name,
      std::vector<exec::Aggregate*> aggregates,
      std::vector<exec::Accumulator> accumulators,
      InitRowsCallback initializeRows,
      MergeRowCallback mergeRow,
      memory::MemoryPool* pool = nullptr)
      : StateDescriptor(name, "", pool),
        aggregates_(std::move(aggregates)),
        accumulators_(std::move(accumulators)),
        initializeRows_(std::move(initializeRows)),
        mergeRow_(std::move(mergeRow)) {
    VELOX_CHECK_EQ(
        aggregates_.size(),
        accumulators_.size(),
        "AggregatingStateDescriptor needs one aggregate function per accumulator");
  }

  const std::vector<exec::Aggregate*>& aggregates() const {
    return aggregates_;
  }

  const std::vector<exec::Accumulator>& accumulators() const {
    return accumulators_;
  }

  // The spill type of each accumulator, in descriptor order — the type of the
  // serialized intermediate state the checkpoint stores per accumulator (the
  // same type native spilling keys on; equal to the aggregate's intermediate
  // type for plain aggregates).
  std::vector<TypePtr> spillTypes() const {
    std::vector<TypePtr> types;
    types.reserve(accumulators_.size());
    for (const auto& accumulator : accumulators_) {
      types.push_back(accumulator.spillType());
    }
    return types;
  }

  const InitRowsCallback& initializeRows() const {
    return initializeRows_;
  }

  const MergeRowCallback& mergeRow() const {
    return mergeRow_;
  }

  /// Declares the operator's own plain fixed-width columns, appended after
  /// the accumulators in every state row (the container's dependent
  /// columns): the operator reads and writes them through
  /// AggregatingState::readOperatorColumn / writeOperatorColumn, the state
  /// initializes them with 'initialValues' at row materialization and
  /// carries them through snapshot / restore as raw fixed-width frames.
  /// They never reach the user output. Not wrapped into an Aggregate: an
  /// operator's bookkeeping (a record count, for instance) is not a user
  /// aggregate and must not depend on any aggregate function. BIGINT
  /// columns only for now; the check fails loud here, at declaration.
  AggregatingStateDescriptor& setOperatorColumns(
      std::vector<TypePtr> types,
      std::vector<int64_t> initialValues) {
    VELOX_CHECK_EQ(
        types.size(),
        initialValues.size(),
        "AggregatingStateDescriptor needs one initial value per operator column");
    for (const auto& type : types) {
      VELOX_CHECK(
          type->kind() == TypeKind::BIGINT,
          "Operator columns support BIGINT only for now, got {}",
          type->toString());
    }
    operatorColumnTypes_ = std::move(types);
    operatorColumnInitialValues_ = std::move(initialValues);
    return *this;
  }

  const std::vector<TypePtr>& operatorColumnTypes() const {
    return operatorColumnTypes_;
  }

  const std::vector<int64_t>& operatorColumnInitialValues() const {
    return operatorColumnInitialValues_;
  }

  /// Identifies the Velox accumulator layout across storage backends.
  std::string valueSchemaId() const {
    return "velox-agg:" + valueLayoutSchema();
  }

  /// Accumulator spill types and operator columns, both in descriptor order.
  /// Backends combine this layout with their persisted encoding identifier.
  std::string valueLayoutSchema() const {
    std::string spillSchema;
    for (const auto& spillType : spillTypes()) {
      if (!spillSchema.empty()) {
        spillSchema += ",";
      }
      spillSchema += spillType->toString();
    }
    return "(" + spillSchema + ")" + operatorColumnsSchemaId();
  }

  /// The operator columns' part of the state's value schema id: empty when
  /// none are declared, else "+dependent:" and the column types in order,
  /// so a stream written without them (or with another layout) is rejected
  /// at restore instead of being read as zeros.
  std::string operatorColumnsSchemaId() const {
    if (operatorColumnTypes_.empty()) {
      return "";
    }
    std::string schema = "+dependent:";
    for (const auto& type : operatorColumnTypes_) {
      if (schema.back() != ':') {
        schema += ",";
      }
      schema += type->kindName();
    }
    return schema;
  }

 private:
  // Non-owning: each entry's closures capture the operator's raw Aggregate
  // pointers. The Aggregate objects must outlive every state handle created
  // from this descriptor (the value container destroys accumulators through
  // these closures). One function per accumulator, in the same order, and
  // one function instance per descriptor: the state wires each function to
  // its own storage at construction (string allocator and column offsets),
  // so an instance shared by two states is rewired to the second one and
  // silently redirects the first state's accumulators. That is the
  // caller's contract, not checked at runtime.
  const std::vector<exec::Aggregate*> aggregates_;
  const std::vector<exec::Accumulator> accumulators_;
  const InitRowsCallback initializeRows_;
  const MergeRowCallback mergeRow_;
  // The operator's own columns (see setOperatorColumns); empty unless
  // declared.
  std::vector<TypePtr> operatorColumnTypes_;
  std::vector<int64_t> operatorColumnInitialValues_;
};

// Descriptor of a ValueState: the value type V is serialized with
// 'serializer'. Relevant to Flink ValueStateDescriptor.
template <typename V>
class ValueStateDescriptor : public StateDescriptor {
 public:
  ValueStateDescriptor(
      const std::string& name,
      TypeSerializerPtr serializer,
      memory::MemoryPool* pool = nullptr)
      : StateDescriptor(name, "", pool), serializer_(std::move(serializer)) {}

  const TypeSerializerPtr& serializer() const {
    return serializer_;
  }

 private:
  const TypeSerializerPtr serializer_;
};

// Descriptor of a ListState: elements of type T are serialized with
// 'serializer'. Relevant to Flink ListStateDescriptor.
template <typename T>
class ListStateDescriptor : public StateDescriptor {
 public:
  ListStateDescriptor(
      const std::string& name,
      TypeSerializerPtr serializer,
      memory::MemoryPool* pool = nullptr)
      : StateDescriptor(name, "", pool), serializer_(std::move(serializer)) {}

  const TypeSerializerPtr& serializer() const {
    return serializer_;
  }

 private:
  const TypeSerializerPtr serializer_;
};

// Descriptor of a MapState: user keys of type UK and user values of type UV
// are serialized with the respective serializers. Relevant to Flink
// MapStateDescriptor.
template <typename UK, typename UV>
class MapStateDescriptor : public StateDescriptor {
 public:
  MapStateDescriptor(
      const std::string& name,
      TypeSerializerPtr keySerializer,
      TypeSerializerPtr valueSerializer,
      memory::MemoryPool* pool = nullptr)
      : StateDescriptor(name, "", pool),
        keySerializer_(std::move(keySerializer)),
        valueSerializer_(std::move(valueSerializer)) {}

  const TypeSerializerPtr& keySerializer() const {
    return keySerializer_;
  }

  const TypeSerializerPtr& valueSerializer() const {
    return valueSerializer_;
  }

 private:
  const TypeSerializerPtr keySerializer_;
  const TypeSerializerPtr valueSerializer_;
};

} // namespace facebook::velox::stateful
