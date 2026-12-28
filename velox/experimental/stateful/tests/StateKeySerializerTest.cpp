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
#include <gtest/gtest.h>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/exec/VectorHasher.h"
#include "velox/experimental/stateful/KeySelector.h"
#include "velox/experimental/stateful/state/Namespace.h"
#include "velox/experimental/stateful/state/NamespaceSerializer.h"
#include "velox/experimental/stateful/state/State.h"
#include "velox/experimental/stateful/state/StateKeyHandle.h"
#include "velox/experimental/stateful/state/heap/HeapStateKeySpace.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/SelectivityVector.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::stateful::test {
namespace {

class StateKeySerializerTestBase : public testing::Test,
                                   public velox::test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance({});
  }
};

TEST(VoidNamespaceTest, singleton) {
  EXPECT_EQ(&VoidNamespace::instance(), &VoidNamespace::instance());
  EXPECT_EQ(VoidNamespace::instance().hash(), 0);
  EXPECT_EQ(kVoidNamespaceKind, VoidNamespace::instance().kind());
  EXPECT_TRUE(VoidNamespace::instance().equals(VoidNamespace::instance()));
}

// A namespace of another kind, as a window namespace will be: equality
// goes through kind(), so the void namespace tells it apart without knowing
// its type, and namespaces of one kind compare their own payload.
namespace {
struct WindowNamespaceForTest : Namespace {
  explicit WindowNamespaceForTest(int64_t window) : window(window) {}

  bool equals(const Namespace& other) const override {
    return other.kind() == kind() &&
        static_cast<const WindowNamespaceForTest&>(other).window == window;
  }

  uint64_t hash() const override {
    return static_cast<uint64_t>(window);
  }

  uint32_t kind() const override {
    return kKind;
  }

  std::shared_ptr<const Namespace> clone() const override {
    return std::make_shared<WindowNamespaceForTest>(window);
  }

  static constexpr uint32_t kKind = 2;
  int64_t window;
};
} // namespace

TEST(VoidNamespaceTest, equalityIsByKind) {
  const VoidNamespace& voidNs = VoidNamespace::instance();
  const WindowNamespaceForTest window7(7);
  EXPECT_NE(voidNs.kind(), window7.kind());
  EXPECT_FALSE(voidNs.equals(window7));
  EXPECT_FALSE(window7.equals(voidNs));
  EXPECT_TRUE(window7.equals(WindowNamespaceForTest(7)));
  EXPECT_FALSE(window7.equals(WindowNamespaceForTest(8)));
}

class KeySerializerTest : public StateKeySerializerTestBase {};

// Every round trip goes through the owning heap key space: serialize() writes
// the column values, deserialize() reassembles them and probes them back
// through the table, so a restored key must land on the very row it had at
// probe time, with the same hash and key group.
TEST_F(KeySerializerTest, bigintRoundtrip) {
  HeapStateKeySpace keySpace({BIGINT()}, 128, pool());
  KeySelector selector(keySpace, {0});
  selector.probe(
      makeRowVector({makeNullableFlatVector<int64_t>({391, 32728, -1, 0})}));
  auto serializer = selector.keySerializer();
  for (const auto& key : selector.keys()) {
    auto restored = serializer->deserialize(serializer->serialize(key));
    EXPECT_EQ(key.handle(), restored.handle());
    EXPECT_TRUE(restored.equals(key));
    EXPECT_EQ(restored.hash(), key.hash());
    EXPECT_EQ(restored.keyGroup(), key.keyGroup());
  }
}

TEST_F(KeySerializerTest, collisionPairRoundtrip) {
  HeapStateKeySpace keySpace({BIGINT()}, 128, pool());
  KeySelector selector(keySpace, {0});
  selector.probe(
      makeRowVector({makeNullableFlatVector<int64_t>({391, 32728})}));
  auto keys = selector.keys();
  auto serializer = selector.keySerializer();

  auto restored391 = serializer->deserialize(serializer->serialize(keys[0]));
  auto restored32728 = serializer->deserialize(serializer->serialize(keys[1]));

  // The restored keys stay distinct: the collision pair must not collapse
  // through the snapshot / restore path either.
  EXPECT_FALSE(restored391.equals(restored32728));
  EXPECT_NE(restored391.hash(), restored32728.hash());
  EXPECT_NE(restored391.handle(), restored32728.handle());
}

TEST_F(KeySerializerTest, varcharRoundtrip) {
  HeapStateKeySpace keySpace({VARCHAR()}, 128, pool());
  KeySelector selector(keySpace, {0});
  selector.probe(makeRowVector({makeNullableFlatVector<std::string>(
      {"", "a", "hello world", std::string(500, 'x')})}));
  auto serializer = selector.keySerializer();
  for (const auto& key : selector.keys()) {
    auto restored = serializer->deserialize(serializer->serialize(key));
    EXPECT_EQ(key.handle(), restored.handle());
    EXPECT_TRUE(restored.equals(key));
    EXPECT_EQ(restored.hash(), key.hash());
    EXPECT_EQ(restored.keyGroup(), key.keyGroup());
  }
}

TEST_F(KeySerializerTest, nullColumnRoundtrip) {
  HeapStateKeySpace keySpace({BIGINT()}, 128, pool());
  KeySelector selector(keySpace, {0});
  selector.probe(
      makeRowVector({makeNullableFlatVector<int64_t>({std::nullopt, 5})}));
  auto keys = selector.keys();
  ASSERT_EQ(2, keys.size());
  auto serializer = selector.keySerializer();

  // The null column round-trips through its null flag alone; null equals
  // null at probe time, so the restored key lands on the null group's row.
  auto restoredNull = serializer->deserialize(serializer->serialize(keys[0]));
  EXPECT_EQ(keys[0].handle(), restoredNull.handle());
  EXPECT_TRUE(restoredNull.equals(keys[0]));
  EXPECT_EQ(restoredNull.hash(), keys[0].hash());
  EXPECT_FALSE(restoredNull.equals(keys[1]));
}

TEST_F(KeySerializerTest, multiColumnRoundtrip) {
  HeapStateKeySpace keySpace({BIGINT(), VARCHAR()}, 64, pool());
  KeySelector selector(keySpace, {0, 1});
  selector.probe(makeRowVector(
      {makeNullableFlatVector<int64_t>({3}),
       makeNullableFlatVector<std::string>({"k"})}));
  auto keys = selector.keys();
  ASSERT_EQ(1, keys.size());
  auto serializer = selector.keySerializer();
  auto restored = serializer->deserialize(serializer->serialize(keys[0]));

  EXPECT_EQ(keys[0].handle(), restored.handle());
  EXPECT_TRUE(restored.equals(keys[0]));
  EXPECT_EQ(restored.hash(), keys[0].hash());
  EXPECT_EQ(restored.keyGroup(), keys[0].keyGroup());
}

// The decode side of the codec is strict about its framing: the bytes come
// out of a checkpoint, and corrupt bytes must fail loud instead of
// resolving to some other key. Each case starts from a real key's bytes and
// breaks exactly one thing. A BIGINT key encodes as [length 9][flag 1][8
// bytes]; the flag sits at offset 4.
class KeySerializerCorruptionTest : public StateKeySerializerTestBase {
 protected:
  std::string bigintKeyBytes(KeySelector& selector, int64_t value) {
    selector.probe(makeRowVector({makeNullableFlatVector<int64_t>({value})}));
    return selector.keySerializer()->serialize(selector.keys()[0]);
  }

  // Writes a little-endian u32 at 'offset' (the component length prefix).
  static void patchLength(std::string& bytes, uint32_t length) {
    for (auto i = 0; i < 4; ++i) {
      bytes[static_cast<size_t>(i)] =
          static_cast<char>((length >> (8 * i)) & 0xff);
    }
  }

  void expectDeserializeThrows(
      KeySelector& selector,
      const std::string& bytes,
      const std::string& message) {
    VELOX_ASSERT_THROW(
        selector.keySerializer()->deserialize(bytes), message.c_str());
  }
};

TEST_F(KeySerializerCorruptionTest, unknownNullFlagIsRefused) {
  HeapStateKeySpace keySpace({BIGINT()}, 128, pool());
  KeySelector selector(keySpace, {0});
  for (const char flag : {static_cast<char>(2), static_cast<char>(0xff)}) {
    auto bytes = bigintKeyBytes(selector, 391);
    bytes[4] = flag;
    expectDeserializeThrows(selector, bytes, "null flag must be 0 or 1");
  }
}

TEST_F(KeySerializerCorruptionTest, payloadAfterNullFlagIsRefused) {
  HeapStateKeySpace keySpace({BIGINT()}, 128, pool());
  KeySelector selector(keySpace, {0});
  auto bytes = bigintKeyBytes(selector, 391);
  bytes[4] = 0;
  // The component still announces the 8-byte payload behind the null flag.
  expectDeserializeThrows(selector, bytes, "follow a null key column flag");
}

TEST_F(KeySerializerCorruptionTest, wrongFixedWidthPayloadIsRefused) {
  HeapStateKeySpace keySpace({BIGINT()}, 128, pool());
  KeySelector selector(keySpace, {0});
  const auto good = bigintKeyBytes(selector, 391);

  // Truncated payload: the component announces 8 bytes in total.
  auto shortBytes = good;
  patchLength(shortBytes, 8);
  shortBytes.pop_back();
  expectDeserializeThrows(selector, shortBytes, "payload of 8 bytes, got 7");

  // Extended payload: 9 bytes behind the flag; the extra byte is not
  // silently ignored as trailing data.
  auto longBytes = good;
  patchLength(longBytes, 10);
  longBytes.push_back('\0');
  expectDeserializeThrows(selector, longBytes, "payload of 8 bytes, got 9");

  // Missing payload altogether: a non-null flag with nothing behind it.
  auto bare = good;
  patchLength(bare, 1);
  bare.resize(5);
  expectDeserializeThrows(selector, bare, "payload of 8 bytes, got 0");
}

TEST_F(KeySerializerCorruptionTest, trailingBytesAfterKeyAreRefused) {
  HeapStateKeySpace keySpace({BIGINT()}, 128, pool());
  KeySelector selector(keySpace, {0});
  auto bytes = bigintKeyBytes(selector, 391);
  bytes.append(std::string(4, '\0'));
  expectDeserializeThrows(selector, bytes, "trailing bytes in a key");
}

TEST_F(KeySerializerCorruptionTest, corruptSecondColumnIsRefused) {
  HeapStateKeySpace keySpace({BIGINT(), VARCHAR()}, 128, pool());
  KeySelector selector(keySpace, {0, 1});
  selector.probe(makeRowVector(
      {makeNullableFlatVector<int64_t>({391}),
       makeNullableFlatVector<std::string>({"k"})}));
  auto bytes = selector.keySerializer()->serialize(selector.keys()[0]);
  // The second component starts after the first (4 + 9 bytes); its flag
  // is the first byte of its payload.
  bytes[13 + 4] = 2;
  expectDeserializeThrows(selector, bytes, "null flag must be 0 or 1");
}

class NamespaceSerializerTest : public StateKeySerializerTestBase {};

TEST_F(NamespaceSerializerTest, voidRoundtrip) {
  VoidNamespaceSerializer serializer;
  EXPECT_TRUE(serializer.serialize(VoidNamespace::instance()).empty());
  EXPECT_TRUE(serializer.deserialize("").equals(VoidNamespace::instance()));
}

// Minimal in-memory implementations exercising the explicit (key, namespace,
// element) API of the state interfaces: state must be addressable per (K, N)
// pair without the namespace leaking into the key.
template <typename K, typename N, typename V>
class FakeValueState : public ValueState<K, N, V> {
 public:
  V value(const K& key, const N& ns) override {
    return map_[{key, ns}];
  }

  void update(const K& key, const N& ns, const V& value) override {
    map_[{key, ns}] = value;
  }

  void remove(const K& key, const N& ns) override {
    map_.erase({key, ns});
  }

  void clear() override {
    map_.clear();
  }

 private:
  std::map<std::pair<K, N>, V> map_;
};

template <typename K, typename N, typename S>
class FakeListState : public ListState<K, N, S> {
 public:
  std::vector<S> get(const K& key, const N& ns) override {
    return map_[{key, ns}];
  }

  void add(const K& key, const N& ns, const S& value) override {
    map_[{key, ns}].push_back(value);
  }

  void remove(const K& key, const N& ns) override {
    map_.erase({key, ns});
  }

  void clear() override {
    map_.clear();
  }

 private:
  std::map<std::pair<K, N>, std::vector<S>> map_;
};

template <typename K, typename N, typename UK, typename UV>
class FakeMapState : public MapState<K, N, UK, UV> {
 public:
  std::optional<UV> get(const K& key, const N& ns, const UK& userKey) override {
    auto entry = map_.find({key, ns});
    if (entry == map_.end()) {
      return std::nullopt;
    }
    auto userValue = entry->second.find(userKey);
    return userValue == entry->second.end()
        ? std::nullopt
        : std::optional<UV>(userValue->second);
  }

  void put(const K& key, const N& ns, const UK& userKey, const UV& value)
      override {
    map_[{key, ns}][userKey] = value;
  }

  std::map<UK, UV> entries(const K& key, const N& ns) override {
    return map_[{key, ns}];
  }

  void remove(const K& key, const N& ns, const UK& userKey) override {
    map_[{key, ns}].erase(userKey);
  }

  void clear() override {
    map_.clear();
  }

 private:
  std::map<std::pair<K, N>, std::map<UK, UV>> map_;
};

// The legacy ValueState's V is a nullable pointer (a miss reads as the
// null pointer); the fake uses a shared_ptr string, as the production
// callers use RowVectorPtr.
TEST(StateApiTest, valueStateExplicitKeyAndNamespace) {
  FakeValueState<int64_t, int64_t, std::shared_ptr<std::string>> state;
  state.update(1, 100, std::make_shared<std::string>("one-ns100"));
  state.update(1, 200, std::make_shared<std::string>("one-ns200"));
  state.update(2, 100, std::make_shared<std::string>("two-ns100"));

  EXPECT_EQ("one-ns100", *state.value(1, 100));
  EXPECT_EQ("one-ns200", *state.value(1, 200));
  EXPECT_EQ("two-ns100", *state.value(2, 100));

  state.remove(1, 100);
  EXPECT_EQ(nullptr, state.value(1, 100));
  EXPECT_EQ("one-ns200", *state.value(1, 200));
  state.clear();
  EXPECT_EQ(nullptr, state.value(1, 200));
}

TEST(StateApiTest, listStateExplicitKeyAndNamespace) {
  FakeListState<int64_t, int64_t, int32_t> state;
  state.add(1, 100, 1);
  state.add(1, 100, 2);
  state.add(1, 200, 3);

  EXPECT_EQ(state.get(1, 100), (std::vector<int32_t>{1, 2}));
  EXPECT_EQ(state.get(1, 200), (std::vector<int32_t>{3}));
  EXPECT_TRUE(state.get(2, 100).empty());

  state.remove(1, 100);
  EXPECT_TRUE(state.get(1, 100).empty());
  EXPECT_EQ(state.get(1, 200), (std::vector<int32_t>{3}));
}

TEST(StateApiTest, mapStateExplicitKeyNamespaceAndUserKey) {
  FakeMapState<int64_t, int64_t, std::string, int64_t> state;
  state.put(1, 100, "a", 1);
  state.put(1, 100, "b", 2);
  state.put(1, 200, "a", 3);

  EXPECT_EQ(state.get(1, 100, "a"), 1);
  EXPECT_EQ(state.get(1, 100, "b"), 2);
  EXPECT_EQ(state.get(1, 200, "a"), 3);

  auto entries = state.entries(1, 100);
  EXPECT_EQ(entries.size(), 2);
  EXPECT_EQ(entries.at("a"), 1);
  EXPECT_EQ(entries.at("b"), 2);

  state.remove(1, 100, "a");
  EXPECT_EQ(state.get(1, 100, "a"), std::nullopt);
  EXPECT_EQ(state.get(1, 100, "b"), 2);
  EXPECT_EQ(state.get(1, 200, "a"), 3);
}

} // namespace
} // namespace facebook::velox::stateful::test
