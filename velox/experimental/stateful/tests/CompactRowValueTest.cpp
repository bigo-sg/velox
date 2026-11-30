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
#include "velox/experimental/stateful/rank/CompactRowValue.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "velox/common/base/Exceptions.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/core/QueryConfig.h"
#include "velox/experimental/stateful/KeySelector.h"
#include "velox/experimental/stateful/state/Namespace.h"
#include "velox/experimental/stateful/state/StateDescriptor.h"
#include "velox/experimental/stateful/state/heap/HeapKeyedStateBackend.h"
#include "velox/row/CompactRow.h"
#include "velox/type/Type.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::stateful {
namespace {

using namespace facebook::velox;

constexpr uint32_t kMaxParallelism = 128;

// A string past every inline threshold of the vectors, so the encoded row
// carries its content in the variable-width part.
const std::string kLongString = std::string(70'000, 'x') + "-tail";

class CompactRowValueTest : public testing::Test, public test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance({});
  }

  std::unique_ptr<HeapKeyedStateBackend> makeBackend(
      uint32_t maxParallelism = kMaxParallelism,
      uint32_t startKeyGroup = 0,
      uint32_t numKeyGroups = kMaxParallelism) {
    return std::make_unique<HeapKeyedStateBackend>(
        std::vector<TypePtr>{BIGINT()},
        maxParallelism,
        startKeyGroup,
        numKeyGroups,
        pool());
  }

  // Probes 'values' through the production grouping path of 'backend' and
  // returns the per-value state keys (the handles stay valid for the scope
  // they are used in, before any reclaim()).
  std::vector<StateKeyHandle> probeKeys(
      HeapKeyedStateBackend& backend,
      const std::vector<int64_t>& values) {
    KeySelector selector(backend.keySpace(), {0});
    selector.probe(makeRowVector({makeFlatVector<int64_t>(values)}));
    auto keys = selector.keys();
    return std::vector<StateKeyHandle>(keys.begin(), keys.end());
  }

  // Every row of 'input' encoded into a row value.
  std::vector<CompactRowValuePtr> encodeRows(const RowVectorPtr& input) {
    row::CompactRow encoder(input);
    const auto fixedRowSize =
        row::CompactRow::fixedRowSize(asRowType(input->type()));
    std::vector<CompactRowValuePtr> values;
    for (vector_size_t i = 0; i < input->size(); ++i) {
      values.push_back(encodeCompactRow(encoder, fixedRowSize, i));
    }
    return values;
  }

  // The (id, text) batch of the state round trips.
  RowVectorPtr namedRows(const std::vector<std::string>& texts) {
    std::vector<int64_t> ids;
    for (size_t i = 0; i < texts.size(); ++i) {
      ids.push_back(static_cast<int64_t>(i + 1));
    }
    return makeRowVector(
        {makeFlatVector<int64_t>(ids),
         makeNullableFlatVector<std::string>(
             std::vector<std::optional<std::string>>(
                 texts.begin(), texts.end()))});
  }

  static const RowTypePtr& namedRowType() {
    static const RowTypePtr type = ROW({"id", "text"}, {BIGINT(), VARCHAR()});
    return type;
  }

  const VoidNamespace ns_{};
};

// The row value is the CompactRow encoding of the full input schema: every
// column type the translation lets through to a rank operator round-trips
// value for value, nulls included and strings of every length self-contained
// in the bytes. The one lossy column is TIMESTAMP, which the format stores
// as micros.
TEST_F(CompactRowValueTest, encodeDecodeRoundTripAllTypes) {
  const std::string longBinary(70'000, '\x01');
  auto input = makeRowVector({
      makeNullableFlatVector<bool>(
          {true, std::nullopt, false, std::nullopt, true}),
      makeNullableFlatVector<int8_t>({1, std::nullopt, -1, std::nullopt, 127}),
      makeNullableFlatVector<int16_t>(
          {300, std::nullopt, -300, std::nullopt, 32767}),
      makeNullableFlatVector<int32_t>(
          {70000, std::nullopt, -70000, std::nullopt, 2147483647}),
      makeNullableFlatVector<int64_t>(
          {1'000'000'000'000LL,
           std::nullopt,
           -1,
           std::nullopt,
           9'223'372'036'854'775'807LL}),
      makeNullableFlatVector<float>(
          {1.5f, std::nullopt, -2.25f, std::nullopt, 0.0f}),
      makeNullableFlatVector<double>(
          {3.25, std::nullopt, -7.5, std::nullopt, 1e300}),
      makeNullableFlatVector<int128_t>(
          {int128_t(1) << 100, std::nullopt, -1, std::nullopt, 1}),
      makeNullableFlatVector<int64_t>(
          {575, std::nullopt, -1050, std::nullopt, 1}, DECIMAL(10, 2)),
      makeNullableFlatVector<int128_t>(
          {(int128_t(575) << 100), std::nullopt, -1, std::nullopt, 1},
          DECIMAL(30, 2)),
      makeNullableFlatVector<int32_t>(
          {19450, std::nullopt, 0, std::nullopt, -1}, DATE()),
      makeNullableFlatVector<Timestamp>(
          {Timestamp(1765000000, 123456789),
           std::nullopt,
           Timestamp(0, 0),
           std::nullopt,
           Timestamp(1765000003, 999999999)}),
      makeNullableFlatVector<std::string>(
          {"row zero",
           std::nullopt,
           "",
           std::nullopt,
           std::optional<std::string>{kLongString}}),
      makeNullableFlatVector<StringView>(
          {StringView("binary zero"),
           std::nullopt,
           StringView(""),
           std::nullopt,
           StringView(longBinary)},
          VARBINARY()),
  });

  const auto values = encodeRows(input);
  ASSERT_EQ(5, values.size());
  const auto decoded =
      decodeCompactRows(values, asRowType(input->type()), pool());

  // The same batch with its timestamps truncated to the micros the row
  // value carries.
  auto expected = makeRowVector({
      input->childAt(0),
      input->childAt(1),
      input->childAt(2),
      input->childAt(3),
      input->childAt(4),
      input->childAt(5),
      input->childAt(6),
      input->childAt(7),
      input->childAt(8),
      input->childAt(9),
      input->childAt(10),
      makeNullableFlatVector<Timestamp>(
          {Timestamp(1765000000, 123456000),
           std::nullopt,
           Timestamp(0, 0),
           std::nullopt,
           Timestamp(1765000003, 999999000)}),
      input->childAt(12),
      input->childAt(13),
  });
  test::assertEqualVectors(expected, decoded);
}

// The buffer of a row value is sized by the encoder's rowSize when the row
// type has a variable-width column, and by the one fixedRowSize otherwise.
TEST_F(CompactRowValueTest, bufferSizingFollowsRowSizeAndFixedRowSize) {
  // Variable-width: a string column sizes every row on its own.
  const auto variable = makeRowVector({
      makeFlatVector<int64_t>({1, 2, 3}),
      makeNullableFlatVector<std::string>(
          {std::optional<std::string>{"short"},
           std::optional<std::string>{kLongString},
           std::nullopt}),
  });
  row::CompactRow variableEncoder(variable);
  ASSERT_FALSE(
      row::CompactRow::fixedRowSize(asRowType(variable->type())).has_value());
  const auto variableValues = encodeRows(variable);
  ASSERT_EQ(3, variableValues.size());
  for (vector_size_t i = 0; i < 3; ++i) {
    EXPECT_EQ(variableEncoder.rowSize(i), variableValues[i]->bytes.size())
        << "row " << i;
  }
  EXPECT_LT(variableValues[0]->bytes.size(), variableValues[1]->bytes.size());
  // A null string takes no variable-width bytes.
  EXPECT_LT(variableValues[2]->bytes.size(), variableValues[0]->bytes.size());

  // Fixed-width: every row takes the one fixed size.
  const auto fixed = makeRowVector({
      makeFlatVector<int64_t>({1, 2}),
      makeNullableFlatVector<Timestamp>(
          {Timestamp(1765000000, 0), std::nullopt}),
      makeNullableFlatVector<bool>({true, std::nullopt}),
  });
  row::CompactRow fixedEncoder(fixed);
  const auto fixedRowSize =
      row::CompactRow::fixedRowSize(asRowType(fixed->type()));
  ASSERT_TRUE(fixedRowSize.has_value());
  const auto fixedValues = encodeRows(fixed);
  ASSERT_EQ(2, fixedValues.size());
  for (const auto& value : fixedValues) {
    EXPECT_EQ(*fixedRowSize, value->bytes.size());
  }
}

// The serializer writes a row value as its own bytes and reads the bytes
// back into another value of the same content, zero bytes included: the
// payload leads with one and carries another one in the middle.
TEST_F(CompactRowValueTest, serializerRoundTripsBytesVerbatim) {
  const auto serializer =
      std::make_shared<CompactRowValueSerializer>(namedRowType());
  // Octal escapes end after three digits, so each "\000" stays one byte even
  // before the hex digit 'b', which "\x00" would take in. The length is
  // passed explicitly: the pointer-only constructors stop at the leading
  // zero.
  constexpr char kPayload[] = "\000\001\377middle\000bytes";
  const CompactRowValue value{std::string(kPayload, sizeof(kPayload) - 1)};
  // Precondition: the payload is whole, both zero bytes included.
  ASSERT_FALSE(value.bytes.empty());
  ASSERT_EQ(15, value.bytes.size());
  ASSERT_EQ('\0', value.bytes.front());
  ASSERT_EQ('\0', value.bytes[9]);

  EXPECT_EQ(value.bytes, serializer->serialize(value));

  const auto restored = serializer->deserialize(serializer->serialize(value));
  EXPECT_EQ(value.bytes, restored.bytes);
  EXPECT_NE(value.bytes.data(), restored.bytes.data());
}

// The schema id of the serializer carries the format version and every
// column type: two row types never share one.
TEST_F(CompactRowValueTest, serializerSchemaIdIncludesRowType) {
  EXPECT_EQ(
      "compact-row:v1:(BIGINT,BIGINT)",
      CompactRowValueSerializer(ROW({"a", "b"}, {BIGINT(), BIGINT()}))
          .schemaId());
  EXPECT_EQ(
      "compact-row:v1:(BIGINT,VARCHAR)",
      CompactRowValueSerializer(namedRowType()).schemaId());
  // The state serializer is the shared-pointer envelope over it.
  EXPECT_EQ(
      "shared_ptr<compact-row:v1:(BIGINT,BIGINT)>",
      makeCompactRowValueSerializer(ROW({"a", "b"}, {BIGINT(), BIGINT()}))
          ->schemaId());
}

// The shared-pointer envelope keeps a null pointer null through a
// round trip, and a row value byte-exact.
TEST_F(CompactRowValueTest, sharedPtrSerializerRoundTripsNull) {
  const auto serializer = makeCompactRowValueSerializer(namedRowType());

  const CompactRowValuePtr null;
  EXPECT_EQ(std::string(1, '\0'), serializer->serialize(null));
  EXPECT_EQ(nullptr, serializer->deserialize(serializer->serialize(null)));

  const auto value = encodeRows(namedRows({"one"}))[0];
  const auto restored = serializer->deserialize(serializer->serialize(value));
  ASSERT_NE(nullptr, restored);
  EXPECT_EQ(value->bytes, restored->bytes);
  EXPECT_NE(value.get(), restored.get());
}

// The "rank-top-1" value state of row values round-trips through a
// checkpoint: a stored row comes back byte-exact, an entry removed by a null
// update stays absent.
TEST_F(CompactRowValueTest, valueStateRoundTripsRowValue) {
  auto backendA = makeBackend();
  const auto keysA = probeKeys(*backendA, {10, 20});
  auto stateA =
      backendA->getOrCreateValueState<VoidNamespace, CompactRowValuePtr>(
          ValueStateDescriptor<CompactRowValuePtr>(
              "rank-top-1",
              makeCompactRowValueSerializer(namedRowType()),
              pool()));
  const auto values = encodeRows(namedRows({"ten", "twenty"}));
  EXPECT_EQ(std::nullopt, stateA->value(keysA[0], ns_));
  stateA->update(keysA[0], ns_, values[0]);
  stateA->update(keysA[1], ns_, values[1]);
  // A null pointer update removes the entry.
  stateA->update(keysA[1], ns_, nullptr);
  EXPECT_EQ(std::nullopt, stateA->value(keysA[1], ns_));
  const auto bytes = backendA->snapshotBytes();

  auto backendB = makeBackend();
  auto stateB =
      backendB->getOrCreateValueState<VoidNamespace, CompactRowValuePtr>(
          ValueStateDescriptor<CompactRowValuePtr>(
              "rank-top-1",
              makeCompactRowValueSerializer(namedRowType()),
              pool()));
  backendB->restoreBytes(bytes);
  const auto keysB = probeKeys(*backendB, {10, 20});
  const auto restored = stateB->value(keysB[0], ns_);
  ASSERT_TRUE(restored.has_value());
  ASSERT_NE(nullptr, *restored);
  EXPECT_EQ(values[0]->bytes, (*restored)->bytes);
  EXPECT_EQ(std::nullopt, stateB->value(keysB[1], ns_));
}

// The "rank-top-n" list state round-trips its row values in order and the
// restored list keeps taking appends.
TEST_F(CompactRowValueTest, listStateRoundTripsRowValuesInOrder) {
  auto backendA = makeBackend();
  const auto keysA = probeKeys(*backendA, {7});
  auto stateA =
      backendA->getOrCreateListState<VoidNamespace, CompactRowValuePtr>(
          ListStateDescriptor<CompactRowValuePtr>(
              "rank-top-n",
              makeCompactRowValueSerializer(namedRowType()),
              pool()));
  const auto values = encodeRows(namedRows({"first", "second", "third"}));
  for (const auto& value : values) {
    stateA->add(keysA[0], ns_, value);
  }
  const auto bytes = backendA->snapshotBytes();

  auto backendB = makeBackend();
  auto stateB =
      backendB->getOrCreateListState<VoidNamespace, CompactRowValuePtr>(
          ListStateDescriptor<CompactRowValuePtr>(
              "rank-top-n",
              makeCompactRowValueSerializer(namedRowType()),
              pool()));
  backendB->restoreBytes(bytes);
  const auto keysB = probeKeys(*backendB, {7});
  const auto restored = stateB->get(keysB[0], ns_);
  ASSERT_EQ(3, restored.size());
  for (size_t i = 0; i < values.size(); ++i) {
    ASSERT_NE(nullptr, restored[i]);
    EXPECT_EQ(values[i]->bytes, restored[i]->bytes) << "element " << i;
  }

  // The restored list is live state: an append lands after the restored
  // elements and reads back with them.
  const auto fourth = encodeRows(namedRows({"fourth"}))[0];
  stateB->add(keysB[0], ns_, fourth);
  const auto extended = stateB->get(keysB[0], ns_);
  ASSERT_EQ(4, extended.size());
  EXPECT_EQ(values[2]->bytes, extended[2]->bytes);
  EXPECT_EQ(fourth->bytes, extended[3]->bytes);
}

// A checkpoint written for another row type is refused before any entry is
// read: the value schema of the state names the row type.
TEST_F(CompactRowValueTest, restoreRejectsAnotherRowType) {
  auto backendA = makeBackend();
  const auto keysA = probeKeys(*backendA, {7});
  {
    auto stateA =
        backendA->getOrCreateListState<VoidNamespace, CompactRowValuePtr>(
            ListStateDescriptor<CompactRowValuePtr>(
                "rank-top-n",
                makeCompactRowValueSerializer(namedRowType()),
                pool()));
    stateA->add(keysA[0], ns_, encodeRows(namedRows({"written"}))[0]);
  }
  const auto bytes = backendA->snapshotBytes();

  auto backendB = makeBackend();
  backendB->getOrCreateListState<VoidNamespace, CompactRowValuePtr>(
      ListStateDescriptor<CompactRowValuePtr>(
          "rank-top-n",
          makeCompactRowValueSerializer(
              ROW({"id", "count"}, {BIGINT(), BIGINT()})),
          pool()));
  VELOX_ASSERT_THROW(
      backendB->restoreBytes(bytes),
      "Value schema of state 'rank-top-n' changed since the checkpoint");
}

// Rescale: a stream written by the backend of key groups [0,4) restores
// into the backend of [1,2) - only the entries of key group 1 land, a key
// of another group is not this backend's to serve, and the stream overlaps
// the range so it is not skipped as a whole.
TEST_F(CompactRowValueTest, rescaleRestoreKeepsOnlyOwnKeyGroups) {
  constexpr uint32_t kGroups = 4;
  std::vector<int64_t> values(64);
  for (int64_t v = 0; v < 64; ++v) {
    values[v] = v;
  }
  auto backendA = makeBackend(kGroups, 0, kGroups);
  const auto keysA = probeKeys(*backendA, values);
  std::vector<size_t> mine;
  std::vector<size_t> foreign;
  for (size_t i = 0; i < keysA.size(); ++i) {
    (keysA[i].keyGroup() == 1 ? mine : foreign).push_back(i);
  }
  ASSERT_GE(mine.size(), 2);
  ASSERT_GE(foreign.size(), 2);
  auto stateA =
      backendA->getOrCreateListState<VoidNamespace, CompactRowValuePtr>(
          ListStateDescriptor<CompactRowValuePtr>(
              "rank-top-n",
              makeCompactRowValueSerializer(namedRowType()),
              pool()));
  const auto rows = encodeRows(namedRows({"zero", "one", "two", "three"}));
  for (size_t i = 0; i < keysA.size(); ++i) {
    stateA->add(keysA[i], ns_, rows[i % rows.size()]);
  }
  const auto bytes = backendA->snapshotBytes();

  auto backendB = makeBackend(kGroups, 1, 1);
  auto stateB =
      backendB->getOrCreateListState<VoidNamespace, CompactRowValuePtr>(
          ListStateDescriptor<CompactRowValuePtr>(
              "rank-top-n",
              makeCompactRowValueSerializer(namedRowType()),
              pool()));
  backendB->restoreBytes(bytes);
  EXPECT_EQ(0, backendB->skippedNonOverlappingStreams());

  // The snapshot ran a reclaim(): probe the keys of A again past it.
  const auto keysA2 = probeKeys(*backendA, values);
  const auto keysB = probeKeys(*backendB, values);
  for (const auto i : mine) {
    const auto restored = stateB->get(keysB[i], ns_);
    ASSERT_EQ(1, restored.size());
    const auto expected = stateA->get(keysA2[i], ns_);
    ASSERT_EQ(1, expected.size());
    EXPECT_EQ(expected[0]->bytes, restored[0]->bytes) << "value " << i;
  }
  for (const auto i : foreign) {
    EXPECT_THROW(stateB->get(keysB[i], ns_), VeloxException) << "value " << i;
  }
}

// Sort-key comparison helpers over one channel.
namespace {

// Compares two one-channel sort keys under one flag set.
int compareUnder(
    const SortKey& lhs,
    const SortKey& rhs,
    const TypePtr& type,
    bool ascending = true,
    bool nullsFirst = true) {
  CompareFlags flags;
  flags.ascending = ascending;
  flags.nullsFirst = nullsFirst;
  return compareSortKeys(lhs, rhs, {type}, {flags});
}

} // namespace

// REAL and DOUBLE sort keys compare the way Flink's generated comparator
// does (GenerateUtils: `left > right ? 1 : left < right ? -1 : 0`, one
// case for FLOAT and DOUBLE): a NaN is equal to every value - another NaN
// and any ordinary number - instead of sorting above the numbers the way
// SimpleVector::comparePrimitiveAsc orders it. Ordinary values keep their
// natural order and a descending channel negates the result.
TEST_F(CompactRowValueTest, compareSortKeysFloatsMatchFlinkComparator) {
  const std::vector<TypePtr> floatTypes{REAL(), DOUBLE()};
  for (const auto& type : floatTypes) {
    const auto nan = std::numeric_limits<double>::quiet_NaN();
    const auto keys =
        [this, &type](const std::vector<std::optional<double>>& values) {
          std::vector<SortKey> keys;
          if (type->kind() == TypeKind::REAL) {
            auto rows = makeRowVector({makeNullableFlatVector<float>(
                std::vector<std::optional<float>>(values.begin(), values.end()),
                REAL())});
            keys = extractSortKeys(rows, {0});
          } else {
            auto rows = makeRowVector({makeNullableFlatVector<double>(values)});
            keys = extractSortKeys(rows, {0});
          }
          return keys;
        };
    const auto k = keys({1.0, nan, 2.0, nan, std::nullopt});
    ASSERT_EQ(5, k.size());
    const std::string label = type->toString();
    EXPECT_EQ(0, compareUnder(k[0], k[1], type))
        << label << ": a NaN equals an ordinary number";
    EXPECT_EQ(0, compareUnder(k[1], k[0], type))
        << label << ": ... in both directions";
    EXPECT_EQ(0, compareUnder(k[1], k[3], type)) << label << ": NaN equals NaN";
    EXPECT_EQ(-1, compareUnder(k[0], k[2], type)) << label << ": 1.0 < 2.0";
    EXPECT_EQ(1, compareUnder(k[2], k[0], type)) << label << ": 2.0 > 1.0";
    // A descending channel negates the value order; a NaN stays equal.
    EXPECT_EQ(1, compareUnder(k[0], k[2], type, /*ascending=*/false));
    EXPECT_EQ(0, compareUnder(k[2], k[3], type, /*ascending=*/false));
    // The top-level null keeps the channel's nullsFirst flag.
    EXPECT_EQ(-1, compareUnder(k[4], k[0], type));
    EXPECT_EQ(
        1,
        compareUnder(
            k[4], k[0], type, /*ascending=*/true, /*nullsFirst=*/false));
    EXPECT_EQ(0, compareUnder(k[4], k[4], type));
    // Zero of either sign is one value, as in Flink.
    const auto z = keys({0.0, -0.0});
    EXPECT_EQ(0, compareUnder(z[0], z[1], type)) << label << ": 0.0 == -0.0";
  }
}

// A ROW sort key compares through Flink's nested convention: the fields in
// field order, every nested level ascending with the default null
// direction (nulls first - NullCollation.LOW under the ascending nested
// sort spec GenerateUtils builds for a ROW), whatever the channel's own
// flags. The channel's flags order the top-level null and a descending
// channel negates the nested result.
TEST_F(CompactRowValueTest, compareSortKeysRowUsesFlinkNestedConvention) {
  const auto type = ROW({"a", "b"}, {BIGINT(), BIGINT()});
  auto column = std::make_shared<RowVector>(
      pool(),
      type,
      BufferPtr(nullptr),
      6,
      std::vector<VectorPtr>{
          makeNullableFlatVector<int64_t>(
              {std::optional<int64_t>(1), std::nullopt, 1, 1, 2, 9}),
          makeNullableFlatVector<int64_t>(
              {std::optional<int64_t>(1),
               std::nullopt,
               std::nullopt,
               2,
               9,
               0})});
  setNulls(column, [](vector_size_t row) { return row == 5; });
  const auto k = extractSortKeys(makeRowVector({column}), {0});
  ASSERT_EQ(6, k.size());
  // ROW(1, NULL) sorts before ROW(1, 1): the nested null is first even
  // under a NULLS LAST channel.
  EXPECT_EQ(
      -1,
      compareUnder(k[2], k[0], type, /*ascending=*/true, /*nullsFirst=*/false))
      << "the nested null is first under the nested convention";
  EXPECT_EQ(
      1,
      compareUnder(k[0], k[2], type, /*ascending=*/true, /*nullsFirst=*/false));
  EXPECT_EQ(-1, compareUnder(k[0], k[3], type)) << "ROW(1, 1) < ROW(1, 2)";
  EXPECT_EQ(0, compareUnder(k[0], k[0], type));
  EXPECT_EQ(0, compareUnder(k[2], k[2], type));
  // Descending negates the nested (ascending) order.
  EXPECT_EQ(1, compareUnder(k[2], k[0], type, /*ascending=*/false));
  // The top-level null follows the channel's flags.
  EXPECT_EQ(
      1,
      compareUnder(k[5], k[4], type, /*ascending=*/true, /*nullsFirst=*/false))
      << "a null row is last under NULLS LAST";
  EXPECT_EQ(
      -1,
      compareUnder(k[5], k[4], type, /*ascending=*/true, /*nullsFirst=*/true))
      << "... and first under NULLS FIRST";
  EXPECT_EQ(0, compareUnder(k[5], k[5], type));
  // The field order decides before the second field: ROW(2, 9) > ROW(1, 2).
  EXPECT_EQ(1, compareUnder(k[4], k[3], type));
}

// An ARRAY sort key compares through the same nested convention: the
// elements in index order (a null element first), then the length - the
// shorter array first - the way Flink's generateArrayCompare does; an
// ARRAY inside a ROW nests the rule recursively.
TEST_F(CompactRowValueTest, compareSortKeysArrayUsesFlinkNestedConvention) {
  const auto type = ARRAY(BIGINT());
  auto column = makeNullableArrayVector<int64_t>({
      {std::optional<int64_t>(1), 2},
      {std::optional<int64_t>(1), std::nullopt},
      {std::optional<int64_t>(1)},
      {std::optional<int64_t>(2)},
      {},
  });
  const auto k = extractSortKeys(makeRowVector({column}), {0});
  ASSERT_EQ(5, k.size());
  // [1, NULL] sorts before [1, 2]: the null element is first.
  EXPECT_EQ(
      -1,
      compareUnder(k[1], k[0], type, /*ascending=*/true, /*nullsFirst=*/false));
  EXPECT_EQ(1, compareUnder(k[0], k[1], type));
  // [1] < [1, 2]: equal up to the shorter length, then the shorter first.
  EXPECT_EQ(-1, compareUnder(k[2], k[0], type));
  EXPECT_EQ(1, compareUnder(k[0], k[2], type));
  // [] < [1] < [2].
  EXPECT_EQ(-1, compareUnder(k[4], k[2], type));
  EXPECT_EQ(-1, compareUnder(k[2], k[3], type));
  EXPECT_EQ(0, compareUnder(k[4], k[4], type));
  EXPECT_EQ(-1, compareUnder(k[3], k[4], type, /*ascending=*/false));

  // A null ARRAY at the top level follows the channel's flags.
  auto withNull = makeArrayVector(
      std::vector<vector_size_t>{0, 2},
      makeArrayVector<int64_t>({{1, 2}})->elements(),
      /*nulls=*/{1});
  const auto n = extractSortKeys(makeRowVector({withNull}), {0});
  ASSERT_EQ(2, n.size());
  EXPECT_EQ(
      1,
      compareUnder(n[1], n[0], type, /*ascending=*/true, /*nullsFirst=*/false));
  EXPECT_EQ(-1, compareUnder(n[1], n[0], type));

  // ROW(ARRAY): the nested rule applies recursively - the array field is
  // compared with the array rule under an ascending channel.
  const auto rowOfArrayType = ROW({"arr"}, {ARRAY(BIGINT())});
  auto arrayField = makeNullableArrayVector<int64_t>({
      {std::optional<int64_t>(1), 2},
      {std::optional<int64_t>(1), std::nullopt},
  });
  auto rowColumn = std::make_shared<RowVector>(
      pool(),
      rowOfArrayType,
      BufferPtr(nullptr),
      2,
      std::vector<VectorPtr>{arrayField});
  const auto r = extractSortKeys(makeRowVector({rowColumn}), {0});
  ASSERT_EQ(2, r.size());
  EXPECT_EQ(-1, compareUnder(r[1], r[0], rowOfArrayType))
      << "ROW([1, NULL]) < ROW([1, 2]) under the nested convention";
  EXPECT_EQ(1, compareUnder(r[1], r[0], rowOfArrayType, /*ascending=*/false));

  // A MAP is not orderable in Flink (the generated comparator refuses
  // it): two non-null MAP sort key values fail loud at the compare.
  SortKeyValue mapValue;
  mapValue.isNull = false;
  VELOX_ASSERT_UNSUPPORTED_THROW(
      compareSortKeys(
          SortKey{mapValue},
          SortKey{mapValue},
          {MAP(BIGINT(), BIGINT())},
          {CompareFlags{}}),
      "Unsupported sort key type kind: MAP");
}

// The one extraction rule holds for the nested and the floating-point
// channels: the sort key read off the input row equals the one read off
// the same row after it went through the row value (encode then decode).
TEST_F(CompactRowValueTest, sortKeyExtractionAgreesOnInputAndStoredSides) {
  const double nan = std::numeric_limits<double>::quiet_NaN();
  auto rowField = std::make_shared<RowVector>(
      pool(),
      ROW({"x"}, {BIGINT()}),
      BufferPtr(nullptr),
      3,
      std::vector<VectorPtr>{makeNullableFlatVector<int64_t>(
          {std::optional<int64_t>(1), std::nullopt, 3})});
  auto input = makeRowVector(std::vector<VectorPtr>{
      rowField,
      makeNullableArrayVector<int64_t>({
          {std::optional<int64_t>(1), 2},
          {std::optional<int64_t>(std::nullopt)},
          {},
      }),
      makeNullableFlatVector<double>({1.5, nan, std::nullopt})});
  const auto& rowType = asRowType(input->type());

  std::vector<DecodedVector> columns(3);
  for (column_index_t c = 0; c < 3; ++c) {
    columns[c].decode(*input->childAt(c));
  }
  const auto stored = decodeCompactRows(encodeRows(input), rowType, pool());
  const auto storedKeys = extractSortKeys(stored, {0, 1, 2});
  ASSERT_EQ(3, storedKeys.size());
  const std::vector<TypePtr> types = rowType->children();
  const std::vector<CompareFlags> flags(3);
  for (vector_size_t row = 0; row < 3; ++row) {
    const auto inputKey = extractSortKey(columns, {0, 1, 2}, row);
    EXPECT_EQ(0, compareSortKeys(inputKey, storedKeys[row], types, flags))
        << "row " << row;
  }
}

} // namespace
} // namespace facebook::velox::stateful
