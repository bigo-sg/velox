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

#include <algorithm>
#include <memory>
#include <string>
#include <string_view>
#include "velox/common/base/BitUtil.h"
#include "velox/common/base/Exceptions.h"
#include "velox/experimental/stateful/TypeSerializer.h"
#include "velox/experimental/stateful/state/CheckpointStream.h"
#include "velox/experimental/stateful/state/Namespace.h"

namespace facebook::velox::stateful {

enum class WindowType : int { HOP = 0, TUMBLE, SESSION, CUMULATIVE };

// This class is relevant to Flink WindowBuffer.
class Window {
 public:
  virtual int64_t maxTimestamp() = 0;

  virtual bool operator<(const Window& other) const = 0;

  virtual std::string toString() const = 0;

  static WindowType getType(const int32_t t) {
    if (t >= 0 && t <= 3) {
      return static_cast<WindowType>(t);
    } else {
      VELOX_FAIL(
          "Window type value {} is illegal, it is not between 0 and 3", t);
    }
  }
};

/// A time window: [start, end) in epoch milliseconds. Also carries the
/// window-namespace identity of the typed keyed state.
///
/// [group-window-agg 代码标注] 这里改了什么：TimeWindow 从只继承 Window
/// 改为同时继承 Window 和 Namespace 两个基类。
/// 干什么的：窗口算子的状态是 (key, 窗口) 二维的——在类型化状态框架里第二
/// 维就是 Namespace（命名空间）基类，窗口对象要作为状态寻址的第二个维度就
/// 必须实现 Namespace 接口（equals/hash 两个虚函数）。
/// 为什么用双继承而不是包装类：TimeWindow 已经有完整的 (start, end) 值语义
/// （operator==、hashCode），继承 Namespace 只需要把这两个既有实现转发成
/// Namespace 接口——加法式扩展，一行实际逻辑不加。包装类方案（新建一个
/// WindowNamespace 包住 TimeWindow）会导致两套窗口概念并存，状态和算子两侧
/// 要互转，代码翻倍。Flink 官方也是同一个对象 TimeWindow 既是窗口又是命名
/// 空间（TimeWindow.Serializer 同时是 namespace serializer）。
/// 与框架约束的关系：这是在算子自己的窗口类型上加接口（不是改框架文件），
/// 属于算子侧扩展——Namespace 基类的设计意图就是让算子的领域类型实现它。
/// 不继承的限制：窗口无法作为 Namespace 进类型化状态框架，二维状态寻址
/// 不成立。
class TimeWindow : public Window, public Namespace {
 public:
  TimeWindow() : start_(-1), end_(-1) {}

  TimeWindow(int64_t start, int64_t end) : start_(start), end_(end) {}

  int64_t maxTimestamp() override {
    return end_ - 1;
  }

  int64_t start() const {
    return start_;
  }

  int64_t end() const {
    return end_;
  }

  bool intersects(const TimeWindow& other) const {
    return start_ <= other.end() && end() >= other.start_;
  }

  TimeWindow cover(const TimeWindow& other) const {
    return TimeWindow(
        std::min(start_, other.start()), std::max(end_, other.end()));
  }

  bool operator<(const Window& other) const override {
    const TimeWindow& otherTimeWindow = static_cast<const TimeWindow&>(other);
    return start_ < otherTimeWindow.start_ ||
        (start_ == otherTimeWindow.start_ && end_ < otherTimeWindow.end_);
  }

  bool operator==(const Window& other) const {
    const TimeWindow& otherTimeWindow = static_cast<const TimeWindow&>(other);
    return (start_ == otherTimeWindow.start_ && end_ == otherTimeWindow.end_);
  }

  std::string toString() const override {
    return "Window[start=" + std::to_string(start_) +
        ", end=" + std::to_string(end_) + "]";
  }

  // Add for checking whether the window is in state.
  bool valid() const {
    return start_ >= 0 && end_ >= start_;
  }

  uint64_t hashCode() const {
    return bits::hashMix(end_, start_);
  }

  /// Namespace identity of the typed keyed state: forwards to the existing
  /// value equality / hash over (start, end).
  bool equals(const Namespace& other) const override {
    auto* otherWindow = dynamic_cast<const TimeWindow*>(&other);
    return otherWindow != nullptr && start_ == otherWindow->start_ &&
        end_ == otherWindow->end_;
  }

  uint64_t hash() const override {
    return hashCode();
  }

 private:
  int64_t start_;
  int64_t end_;
};

/// [group-window-agg 代码标注] TimeWindow（会话/滚动/滑动窗口的时间区
/// 间对象）的序列化器：16 字节定长——起始时间戳和结束时间戳各占 8 字节，
/// 小端序，布局和 Flink 官方的 TimeWindow.Serializer 一一对应。
///
/// 这里改了什么：新增这个序列化器，以及下方 NamespaceSerializerTraits<
/// TimeWindow> 的模板特化。上游原来只有 VoidNamespace（"空命名空间"）
/// 一种序列化器。
///
/// 为什么要改：窗口算子的状态是二维的——(key, 窗口) 每一对指向一份各自
/// 的累加器。在类型化状态框架里，第二维就是模板参数 N（命名空间），而框
/// 架要求每个命名空间类型配一个序列化器，才能建立状态句柄、才能通过
/// checkpoint 写入和恢复。上游只有 VoidNamespace 意味着上游的世界是"一个
/// key 一份状态"的一维世界（普通分组聚合的样子）；没有 TimeWindow 的序列
/// 化器，窗口算子在类型化框架上根本没有办法创建自己的状态。
///
/// 与"框架不改"约束的关系（边界裁决 2026-11-28：原框架文件能不动就不动）：
/// 这里走的是上游预留的模板特化扩展点——NamespaceSerializerTraits 本来
/// 就是设计成让新命名空间类型通过特化接入的（和给新的 key 类型写 hash 特
/// 化是同一种机制），对上游已有的任何消费者零影响。特化跟随类型走：放在
/// TimeWindow 自己的头文件里（算子文件），而不是 NamespaceSerializer.h
/// （框架文件）里——C++ 允许特化声明在主模板声明之后的任何位置，且任何
/// 想用 TimeWindow 的翻译单元必然先包含本头文件，特化总是先于实例化可
/// 见。不改的代价：整个窗口算子无法存在，这不是可以妥协的优化项，而是
/// 算子的根基。
class TimeWindowSerializer : public TypeSerializer<TimeWindow> {
 public:
  std::string schemaId() const override {
    return "time-window";
  }

  std::string serialize(const TimeWindow& window) override {
    return littleEndianBytes(window.start()) + littleEndianBytes(window.end());
  }

  TimeWindow deserialize(std::string_view str) override {
    VELOX_CHECK_EQ(
        str.size(),
        sizeof(int64_t) + sizeof(int64_t),
        "Corrupt checkpoint: truncated time-window namespace (expected 16 bytes of start/end)");
    return TimeWindow(
        littleEndianValue<int64_t>(str.substr(0, sizeof(int64_t))),
        littleEndianValue<int64_t>(str.substr(sizeof(int64_t))));
  }
};

/// Primary template declaration (defined in state/NamespaceSerializer.h):
/// a namespace type without a specialization fails to compile where a
/// state handle constructs its serializer. Declared here so the
/// TimeWindow specialization below is well-formed in this header.
template <typename N>
struct NamespaceSerializerTraits;

template <>
struct NamespaceSerializerTraits<TimeWindow> {
  static std::shared_ptr<TypeSerializer<TimeWindow>> create() {
    return std::make_shared<TimeWindowSerializer>();
  }
};

} // namespace facebook::velox::stateful

namespace std {
template <>
struct hash<facebook::velox::stateful::TimeWindow> {
  size_t operator()(const facebook::velox::stateful::TimeWindow& w) const {
    // TODO: verify it.
    return hash<int64_t>()(w.start()) ^ (hash<int64_t>()(w.end()) << 1);
  }
};
} // namespace std
