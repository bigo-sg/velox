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
#include <type_traits>
#include <vector>
#include "velox/exec/Operator.h"
#include "velox/experimental/stateful/state/NamespaceSerializer.h"
#include "velox/experimental/stateful/state/State.h"
#include "velox/experimental/stateful/state/StateDescriptor.h"
#include "velox/experimental/stateful/state/StateKey.h"
#include "velox/experimental/stateful/window/GroupWindowAssigner.h"
#include "velox/experimental/stateful/window/TimeWindowUtil.h"
#include "velox/experimental/stateful/window/Window.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::stateful {

class GroupWindowAggsHandler;
class MergingWindowSet;
class MergingFunction;

// This class is relevant to Flink InternalWindowProcessFunction::Context.
// [group-window-agg 代码标注] 这里改了什么（对原 API 的三个改动）：
// 1. currentKey() 从返回 uint32_t 改成返回 RowContainerStateKey——
//    原因：上游的 key 必须是"key 行视图"才能在类型化状态表里寻址条目，
//    一个 32 位整数没有对应的 key 行，状态表定位不了任何条目。
// 2. getPartitionedState(StateDescriptor) 整个删除——原因：它走的是旧
//    的 stateHandler 平面（上游已经迁到类型化后端，那个平面不存在了），
//    替代方式是算子在初始化时直接把类型化的状态句柄注入进来（构造函数
//    参数），对应 Flink 里 codegen 生成 handler 后注入的形态。
// 3. assignWindows 的 RowVectorPtr element 参数删除——原因：Flink 的
//    assignWindows 只接 timestamp（element 不参与任何窗口代数计算），
//    上游带这个参数但所有实现都忽略它。
// getWindowAccumulators 是存在性读取（miss 返回 nullptr 不创建，对位
// Flink 的 acc == null 探测），getOrCreateWindowAccumulators 是 miss 时
// 经初始化回调物化新行。
// The accumulator access is row-based over the typed AggregatingState
// (char* accumulator rows in the value RowContainer): getWindowAccumulators
// is the non-materializing existence read (nullptr on a miss, the Flink
// acc == null probe), getOrCreateWindowAccumulators materializes a fresh row
// through the descriptor init callback on a miss. The pre-generic
// getPartitionedState entry of the old stateHandler plane is gone: the
// operator injects the typed handles directly.
template <typename W, typename = std::enable_if_t<std::is_base_of_v<Window, W>>>
class FunctionContext {
 public:
  virtual ~FunctionContext() = default;

  virtual const RowContainerStateKey& currentKey() = 0;

  virtual int64_t currentProcessingTime() = 0;

  /// The last watermark the operator has advanced through (C5: not the
  /// timer service's earliest-pending-timer view).
  virtual int64_t currentWatermark() = 0;

  virtual int getShiftTimeZone() = 0;

  /// [group-window-agg 标注] 签名改动 ①：getWindowAccumulators 的返回类型
  /// 从 RowVectorPtr（向量指针）改为 char*（行指针）——状态值在类型化框架里
  /// 存的是 RowContainer 里的一行 char*（不是整向量），算子拿行指针直接交给
  /// velox 聚合函数的 addRawInput（按行偏移寻址）。setWindowAccumulators
  /// 删除（没有"写回整向量"的语义了——写行就地发生在 addRawInput 里）。
  /// 新增 getOrCreateWindowAccumulators（miss 时经初始化回调物化新行并返回）。
  virtual char* getWindowAccumulators(W window) = 0;

  /// [group-window-agg 标注] 签名改动 ②：新增方法。对应 Flink 的
  /// acc == null 时先创建 accumulator 的路径（AggregateWindowOperator 每次窗口
  /// 首见事件时调 getAccumulators 然后判空创建）。上游接口没有"创建"这个
  /// 读法，只有一个"set 整向量"的写法——类型化框架下行是逐个创建的，不能
  /// "set"一行。
  virtual char* getOrCreateWindowAccumulators(W window) = 0;

  virtual void clearWindowState(W window) = 0;

  virtual void clearPreviousState(W window) = 0;

  virtual void clearTrigger(W window) = 0;

  virtual void onMerge(W newWindow, std::vector<W>& mergedWindows) = 0;

  virtual void deleteCleanupTimer(W window) = 0;
};

// This class is relevant to Flink InternalWindowProcessFunction.
template <typename W, typename = std::enable_if_t<std::is_base_of_v<Window, W>>>
class WindowProcessFunction {
 public:
  WindowProcessFunction(
      std::shared_ptr<GroupWindowAssigner<W>> windowAssigner,
      GroupWindowAggsHandler* windowAggregator,
      int64_t allowedLateness)
      : windowAssigner_(std::move(windowAssigner)),
        windowAggregator_(windowAggregator),
        allowedLateness_(allowedLateness) {}

  virtual ~WindowProcessFunction() = default;

  virtual void open(std::shared_ptr<FunctionContext<W>> ctx) {
    ctx_ = std::move(ctx);
  }

  /// Assigns the state namespace of one input row: the merging family merges
  /// the row's window into the in-flight set (mapping mutations and
  /// accumulator merges happen here) and reports the state windows the row's
  /// actual windows resolve to. Returns the state windows in the same order
  /// as assignActualWindows() reports the actual windows.
  virtual std::vector<W> assignStateNamespace(
      const RowContainerStateKey& key,
      int64_t timestamp) = 0;

  /// The actual (merged-result) windows of the row assigned by the last
  /// assignStateNamespace call.
  /// [group-window-agg 标注] 签名改动 ③：assignActualWindows 的参数
  /// (RowVectorPtr inputRow, int64_t timestamp) 改为无参。原因：窗口归属
  /// 在上一步 assignStateNamespace(key, timestamp) 已经算完了，实际窗口列表
  /// 存在本类成员 reuseActualWindows_ 里返回——Flink 也是先 assign 再取结果
  /// 的两步法，原上游把输入行传两次没有意义（实现里也没人读它）。
  virtual std::vector<W> assignActualWindows() = 0;

  /// Resolves the state window the actual 'window' maps to and reads its
  /// accumulator row without materializing one: nullptr when the window
  /// has no state (the empty-window suppression probe).
  /// [group-window-agg 标注] 签名改动 ④：prepareAggregateAccumulatorForEmit
  /// 从 void（原来什么都不做、注释里就写着 TODO）改为返回 char*——发射窗口结果
  /// 前的"存在性探测"：返回该窗口的累加器行（null 表示空窗不发射）。为什么需要
  /// 这个返回值：Flink 发射前 probe acc == null（空窗口抑制），没有返回值算子
  /// 就无法判断。key 类型从 uint32_t 改为 RowContainerStateKey（同上 typed 框架
  /// 寻址要求）。
  virtual char* prepareAggregateAccumulatorForEmit(
      const RowContainerStateKey& key,
      W window) = 0;

  virtual void cleanWindowIfNeeded(W window, int64_t currentTime) = 0;

  /// Drops the per-key in-flight window cache at the batch boundary: the
  /// cached keys are row views into the backend's key table, and a key whose
  /// last state entry is gone may have its row reclaimed by advance(); the
  /// mapping state is the source of truth either way.
  /// [group-window-agg 标注] 签名改动 ⑤：新增 clearCache 钩子（默认空实现）。
  /// 为什么需要：MergingWindowSet 缓存的 key 是"行视图"（指向 key 表里某行的
  /// 临时指针），行视图的生命周期只到本批结束（批边界算子会回收 key 行）——
  /// 跨批持有就是悬垂指针。算子在批边界调这个钩子把缓存清掉。GeneralWindow
  /// ProcessFunction 不需要缓存所以不覆写（默认空）。
  virtual void clearCache() {}

  virtual void close() {}

 protected:
  bool isWindowLate(W window) {
    return (
        windowAssigner_->isEventTime() &&
        (TimeWindowUtil::toEpochMillsForTimer(
             TimeWindowUtil::cleanupTime(
                 window.maxTimestamp(),
                 allowedLateness_,
                 windowAssigner_->isEventTime()),
             ctx_->getShiftTimeZone()) <= ctx_->currentWatermark()));
  }

  bool isCleanupTime(W window, int64_t time) {
    return time ==
        TimeWindowUtil::toEpochMillsForTimer(
               TimeWindowUtil::cleanupTime(
                   window.maxTimestamp(),
                   allowedLateness_,
                   windowAssigner_->isEventTime()),
               ctx_->getShiftTimeZone());
  }

  std::shared_ptr<GroupWindowAssigner<W>> windowAssigner_;
  GroupWindowAggsHandler* windowAggregator_;
  int64_t allowedLateness_;
  std::shared_ptr<FunctionContext<W>> ctx_;
};

using WindowProcessFunctionPtr =
    std::shared_ptr<WindowProcessFunction<TimeWindow>>;

/// The typed mapping handle of the session-window in-flight set: one map of
/// actual window -> state window per key, under the fixed VoidNamespace (the
/// map is the per-key window table, not a window-indexed state - the state
/// windows live under the TimeWindow namespace of the aggregating state).
using SessionWindowMappingState =
    MapState<RowContainerStateKey, VoidNamespace, TimeWindow, TimeWindow>;

// This class is relevant to Flink MergingWindowProcessFunction.
// [group-window-agg 标注] 合并路径进程函数（SESSION 专用）——对应 Flink
// InternalWindowProcessFunction 的 MergingWindowProcessFunction 分支。改了什么：
// 1. 构造从"接 exec::Operator* windowAggregator"（旧接口，传算子引用然后
//    在 cpp 里 dynamic_cast 到 GroupWindowAggsHandler*）改为直接接
//    "GroupWindowAggsHandler* windowAggregator, SessionWindowMappingState mapping"
//    ——强类型注入，去掉旧接口的 dynamic_cast 依赖。
// 2. mapping 句柄从算子构造时注入（原来的 getPartitionedState 按名查找路径
//    不存在了——typed 框架的句柄是算子在 initializeStateBackend 建好后直接
//    传给进程函数的）。MergingWindowSet 在 open() 时建起来，用它做合并。
// 3. assignStateNamespace 的 key 参数从 uint32_t 改为 RowContainerStateKey
//    （typed 框架寻址要求，FunctionContext 标注已说明）。
class MergingWindowProcessFunction : public WindowProcessFunction<TimeWindow> {
 public:
  MergingWindowProcessFunction(
      std::shared_ptr<MergingWindowAssigner> windowAssigner,
      GroupWindowAggsHandler* windowAggregator,
      int64_t allowedLateness,
      std::shared_ptr<SessionWindowMappingState> mapping);

  void open(std::shared_ptr<FunctionContext<TimeWindow>> ctx) override;

  std::vector<TimeWindow> assignStateNamespace(
      const RowContainerStateKey& key,
      int64_t timestamp) override;

  std::vector<TimeWindow> assignActualWindows() override;

  void cleanWindowIfNeeded(TimeWindow window, int64_t currentTime) override;

  char* prepareAggregateAccumulatorForEmit(
      const RowContainerStateKey& key,
      TimeWindow window) override;

  void clearCache() override;

  void close() override;

 private:
  using WindowProcessFunction<TimeWindow>::windowAssigner_;
  using WindowProcessFunction<TimeWindow>::windowAggregator_;
  using WindowProcessFunction<TimeWindow>::ctx_;
  std::shared_ptr<SessionWindowMappingState> mapping_;
  std::shared_ptr<MergingWindowSet> mergingWindows_;
  std::shared_ptr<MergingFunction> mergingFunction_;
  std::vector<TimeWindow> reuseActualWindows_;
};

// This class is relevant to Flink MergingWindowProcessFunction's
// DefaultAccMergingConsumer: merges the accumulator rows of the merged state
// windows into the merge result's state window.
class DefaultAccMergingConsumer {
 public:
  DefaultAccMergingConsumer(
      std::shared_ptr<FunctionContext<TimeWindow>> ctx,
      GroupWindowAggsHandler* windowAggregator);

  void accept(
      TimeWindow stateWindowResult,
      std::vector<TimeWindow> stateWindowsToBeMerged);

 private:
  std::shared_ptr<FunctionContext<TimeWindow>> ctx_;
  GroupWindowAggsHandler* windowAggregator_;
};
} // namespace facebook::velox::stateful
