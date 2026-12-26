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
#include "velox/experimental/stateful/StatefulPlanner.h"
#include <algorithm>
#include "velox/core/PlanFragment.h"
#include "velox/exec/AssignUniqueId.h"
#include "velox/exec/EnforceSingleRow.h"
#include "velox/exec/Expand.h"
#include "velox/exec/FilterProject.h"
#include "velox/exec/GroupId.h"
#include "velox/exec/HashAggregation.h"
#include "velox/exec/HashProbe.h"
#include "velox/exec/IndexLookupJoin.h"
#include "velox/exec/Limit.h"
#include "velox/exec/MarkDistinct.h"
#include "velox/exec/MergeJoin.h"
#include "velox/exec/NestedLoopJoinProbe.h"
#include "velox/exec/OrderBy.h"
#include "velox/exec/RowNumber.h"
#include "velox/exec/StreamingAggregation.h"
#include "velox/exec/TableScan.h"
#include "velox/exec/TableWriteMerge.h"
#include "velox/exec/TableWriter.h"
#include "velox/exec/Task.h"
#include "velox/exec/TopN.h"
#include "velox/exec/TopNRowNumber.h"
#include "velox/exec/Unnest.h"
#include "velox/exec/Values.h"
#include "velox/exec/Window.h"
#include "velox/experimental/stateful/EmptyOperator.h"
#include "velox/experimental/stateful/GroupWindowAggregator.h"
#include "velox/experimental/stateful/KeySelector.h"
#include "velox/experimental/stateful/LocalWindowAggregator.h"
#include "velox/experimental/stateful/RowKind.h"
#include "velox/experimental/stateful/SchemaWithRowKindNode.h"
#include "velox/experimental/stateful/StatefulCalcOperator.h"
#include "velox/experimental/stateful/StatefulPlanNode.h"
#include "velox/experimental/stateful/StatefulSinkOperator.h"
#include "velox/experimental/stateful/StatefulSourceOperator.h"
#include "velox/experimental/stateful/StreamJoin.h"
#include "velox/experimental/stateful/StreamKeyedOperator.h"
#include "velox/experimental/stateful/StreamPartition.h"
#include "velox/experimental/stateful/StreamRecordTimestampInserter.h"
#include "velox/experimental/stateful/WatermarkAssigner.h"
#include "velox/experimental/stateful/WatermarkGenerator.h"
#include "velox/experimental/stateful/WatermarkSource.h"
#include "velox/experimental/stateful/WindowAggregator.h"
#include "velox/experimental/stateful/WindowJoin.h"
#include "velox/experimental/stateful/agg/AggsHandleFunction.h"
#include "velox/experimental/stateful/agg/GroupAggregator.h"
#include "velox/experimental/stateful/rank/AppendOnlyTopNRanker.h"
#include "velox/experimental/stateful/rank/RowTimeDeduplicateRanker.h"
#include "velox/experimental/stateful/rank/StreamDeduplicateOperator.h"
#include "velox/experimental/stateful/window/GroupWindowAggsHandler.h"

namespace facebook::velox::stateful {

static int nextOperatorId() {
  static std::atomic<int> opId = 0;
  return opId.fetch_add(1);
}

namespace {

// Returns a new TableWriteNode identical to 'node' but with columns and the
// source outputType extended by a trailing $row_kind TINYINT column. Lets
// the underlying exec::TableWriter's name-based inputMapping_ pick up
// $row_kind so per-row RowKind flows into the connector DataSink.
// StatefulSinkOperator::addInput re-merges $row_kind into the RowVector on the
// sink path via StreamRecord::toMergedRowVector. Only invoked when the sink's
// ConnectorInsertTableHandle declares supportsRowKind().
std::shared_ptr<const core::TableWriteNode> augmentTableWriteForRowKind(
    const std::shared_ptr<const core::TableWriteNode>& node) {
  auto oldColumns = node->columns();
  std::vector<std::string> names = oldColumns->names();
  std::vector<TypePtr> types = oldColumns->children();
  names.emplace_back(std::string(kRowKindColumnName));
  types.emplace_back(TINYINT());
  auto augmentedColumns = ROW(std::move(names), std::move(types));

  // columnNames() are the names written through to the connector
  // (TableWriter builds the sink input type from them) and may differ from
  // the source column names, so preserve them and only append $row_kind
  // instead of reusing the augmented source-column names.
  auto writeNames = node->columnNames();
  writeNames.emplace_back(std::string(kRowKindColumnName));

  // The source schema must resolve every column name; the TableWriteNode
  // constructor enforces name containment. Wrap the original source in
  // SchemaWithRowKindNode, a schema-declaration-only wrapper whose output
  // type is the source's plus the trailing $row_kind column. The wrapper
  // never executes — the operator chain is driven via addInput.
  auto augmentedSource = std::make_shared<SchemaWithRowKindNode>(
      node->sources()[0]->id() + "-rowkind-schema", node->sources()[0]);

  return std::make_shared<core::TableWriteNode>(
      node->id(),
      augmentedColumns,
      std::move(writeNames),
      node->aggregationNode(),
      node->insertTableHandle(),
      node->hasPartitioningScheme(),
      node->outputType(),
      node->commitStrategy(),
      augmentedSource);
}

} // namespace

// static
StatefulOperatorPtr StatefulPlanner::plan(
    const core::PlanFragment& planFragment,
    exec::DriverCtx* ctx,
    StateBackend* stateBackend) {
  StatefulPlanner planner(ctx, stateBackend);
  return planner.transformStatefulOperators(planFragment.planNode);
}

StatefulOperatorPtr StatefulPlanner::transformStatefulOperators(
    const core::PlanNodePtr& planNode) {
  auto statefulNode =
      std::dynamic_pointer_cast<const StatefulPlanNode>(planNode);
  VELOX_CHECK(statefulNode, "Not stateful node: {}", planNode->toString());
  StatefulOperatorPtr result;
  if (std::dynamic_pointer_cast<const WatermarkAssignerNode>(
          statefulNode->node()) != nullptr) {
    result = transformWatermarkAssignerOperator(*statefulNode);
  } else if (
      std::dynamic_pointer_cast<const StreamRecordTimestampInserterNode>(
          statefulNode->node()) != nullptr) {
    result = transformStreamRecordTimestampInserterOperator(*statefulNode);
  } else if (
      std::dynamic_pointer_cast<const StreamPartitionNode>(
          statefulNode->node()) != nullptr) {
    result = transformStreamPartitionOperator(*statefulNode);
  } else if (
      std::dynamic_pointer_cast<const StreamJoinNode>(statefulNode->node()) !=
      nullptr) {
    result = transformStreamJoinOperator(*statefulNode);
  } else if (
      std::dynamic_pointer_cast<const StreamWindowJoinNode>(
          statefulNode->node()) != nullptr) {
    result = transformStreamWindowJoinOperator(*statefulNode);
  } else if (
      std::dynamic_pointer_cast<const StreamWindowAggregationNode>(
          statefulNode->node()) != nullptr) {
    result = transformStreamWindowAggregationOperator(*statefulNode);
  } else if (
      std::dynamic_pointer_cast<const GroupWindowAggregationNode>(
          statefulNode->node()) != nullptr) {
    result = transformGroupWindowAggregationOperator(*statefulNode);
  } else if (
      std::dynamic_pointer_cast<const StreamRankNode>(statefulNode->node()) !=
      nullptr) {
    result = transformStreamRankOperator(*statefulNode);
  } else if (
      std::dynamic_pointer_cast<const GroupAggregationNode>(
          statefulNode->node()) != nullptr) {
    result = transformGroupAggregationOperator(*statefulNode);
  } else {
    result = transformGenericOperator(*statefulNode);
  }
  VELOX_CHECK(
      result, "Failed to build operator for node: {}", planNode->toString());
  return result;
}

std::vector<StatefulOperatorPtr> StatefulPlanner::transformStatefulOperators(
    const std::vector<core::PlanNodePtr>& targets) {
  std::vector<StatefulOperatorPtr> operators;
  operators.resize(targets.size());
  std::transform(
      targets.begin(),
      targets.end(),
      operators.begin(),
      [this](const core::PlanNodePtr& target) {
        return transformStatefulOperators(target);
      });
  return operators;
}

StatefulOperatorPtr StatefulPlanner::transformWatermarkAssignerOperator(
    const StatefulPlanNode& planNode) {
  std::vector<StatefulOperatorPtr> targets =
      transformStatefulOperators(planNode.targets());

  auto watermarkAssignerNode =
      std::dynamic_pointer_cast<const WatermarkAssignerNode>(planNode.node());

  auto op = std::make_unique<exec::FilterProject>(
      nextOperatorId(), ctx_, nullptr, watermarkAssignerNode->project());

  return std::make_unique<WatermarkAssigner>(
      std::move(op),
      std::move(targets),
      watermarkAssignerNode->idleTimeout(),
      watermarkAssignerNode->rowtimeFieldIndex(),
      watermarkAssignerNode->watermarkInterval());
}

StatefulOperatorPtr
StatefulPlanner::transformStreamRecordTimestampInserterOperator(
    const StatefulPlanNode& planNode) {
  std::vector<StatefulOperatorPtr> targets =
      transformStatefulOperators(planNode.targets());

  auto inserterNode =
      std::dynamic_pointer_cast<const StreamRecordTimestampInserterNode>(
          planNode.node());

  auto op = std::make_unique<exec::FilterProject>(
      nextOperatorId(), ctx_, nullptr, inserterNode->project());

  return std::make_unique<StreamRecordTimestampInserter>(
      std::move(op), std::move(targets), inserterNode->rowtimeFieldIndex());
}

StatefulOperatorPtr StatefulPlanner::transformStreamPartitionOperator(
    const StatefulPlanNode& planNode) {
  std::vector<StatefulOperatorPtr> targets =
      transformStatefulOperators(planNode.targets());
  VELOX_CHECK(targets.empty(), "StreamPartitionNode should have no targets");

  auto partitionNode =
      std::dynamic_pointer_cast<const StreamPartitionNode>(planNode.node());
  VELOX_CHECK(partitionNode, "Failed to cast to StreamPartitionNode");

  auto op = std::make_unique<EmptyOperator>(
      nextOperatorId(), ctx_, partitionNode->partition());

  return std::make_unique<StreamPartition>(
      std::move(op),
      partitionNode->partition()->partitionFunctionSpec(),
      partitionNode->numPartitions());
}

StatefulOperatorPtr StatefulPlanner::transformStreamJoinOperator(
    const StatefulPlanNode& planNode) {
  std::vector<StatefulOperatorPtr> targets =
      transformStatefulOperators(planNode.targets());

  auto joinNode =
      std::dynamic_pointer_cast<const StreamJoinNode>(planNode.node());
  VELOX_CHECK(joinNode, "Failed to cast to StreamJoinNode");
  VELOX_CHECK(
      joinNode->sources().size() == 2, "StreamJoinNode should have 2 sources");

  std::unique_ptr<exec::Operator> left =
      transformOperator(joinNode->sources()[0]);
  std::unique_ptr<exec::Operator> right =
      transformOperator(joinNode->sources()[1]);
  std::unique_ptr<exec::Operator> probe = transformOperator(joinNode->probe());

  std::unique_ptr<KeySelector> leftKeySelector = std::make_unique<KeySelector>(
      joinNode->leftPartFuncSpec()->create(INT_MAX, false),
      probe->pool(),
      joinNode->numPartitions());
  std::unique_ptr<KeySelector> rightKeySelector = std::make_unique<KeySelector>(
      joinNode->rightPartFuncSpec()->create(INT_MAX, false),
      probe->pool(),
      joinNode->numPartitions());

  return std::make_unique<StreamJoin>(
      std::move(left),
      std::move(right),
      std::move(leftKeySelector),
      std::move(rightKeySelector),
      std::move(probe),
      std::move(targets));
}

StatefulOperatorPtr StatefulPlanner::transformStreamWindowJoinOperator(
    const StatefulPlanNode& planNode) {
  std::vector<StatefulOperatorPtr> targets =
      transformStatefulOperators(planNode.targets());

  auto joinNode =
      std::dynamic_pointer_cast<const StreamWindowJoinNode>(planNode.node());
  VELOX_CHECK(joinNode, "Failed to cast to StreamWindowJoinNode");
  VELOX_CHECK(
      joinNode->sources().size() == 2,
      "StreamWindowJoinNode should have 2 sources");

  std::unique_ptr<exec::Operator> left =
      transformOperator(joinNode->sources()[0]);
  std::unique_ptr<exec::Operator> right =
      transformOperator(joinNode->sources()[1]);
  std::unique_ptr<exec::Operator> probe = transformOperator(joinNode->probe());

  std::unique_ptr<KeySelector> leftKeySelector = std::make_unique<KeySelector>(
      joinNode->leftPartFuncSpec()->create(INT_MAX, false),
      probe->pool(),
      joinNode->numPartitions());
  std::unique_ptr<KeySelector> rightKeySelector = std::make_unique<KeySelector>(
      joinNode->rightPartFuncSpec()->create(INT_MAX, false),
      probe->pool(),
      joinNode->numPartitions());

  return std::make_unique<WindowJoin>(
      std::move(left),
      std::move(right),
      std::move(leftKeySelector),
      std::move(rightKeySelector),
      std::move(probe),
      std::move(targets),
      joinNode->leftWindowEndIndex(),
      joinNode->rightWindowEndIndex());
}

StatefulOperatorPtr StatefulPlanner::transformStreamWindowAggregationOperator(
    const StatefulPlanNode& planNode) {
  std::vector<StatefulOperatorPtr> targets =
      transformStatefulOperators(planNode.targets());

  auto windowAggNode =
      std::dynamic_pointer_cast<const StreamWindowAggregationNode>(
          planNode.node());
  VELOX_CHECK(windowAggNode, "Failed to cast to StreamWindowAggregationNode");

  auto op = transformOperator(windowAggNode->aggregation());

  std::unique_ptr<KeySelector> keySelector = std::make_unique<KeySelector>(
      windowAggNode->keySelectorSpec()->create(INT_MAX, true), op->pool());
  std::unique_ptr<KeySelector> keySelectorForSliceAssigner =
      std::make_unique<KeySelector>(
          windowAggNode->sliceAssignerSpec()->create(INT_MAX, true),
          op->pool());
  std::unique_ptr<SliceAssigner> sliceAssigner =
      std::make_unique<SliceAssigner>(
          std::move(keySelectorForSliceAssigner),
          windowAggNode->size(),
          windowAggNode->step(),
          windowAggNode->offset(),
          Window::getType(windowAggNode->windowType()),
          windowAggNode->rowtimeIndex());
  if (windowAggNode->isLocalAgg()) {
    return std::make_unique<LocalWindowAggregator>(
        std::move(op),
        std::move(targets),
        std::move(keySelector),
        std::move(sliceAssigner),
        windowAggNode->windowInterval(),
        windowAggNode->useDayLightSaving(),
        windowAggNode->outputType());
  } else {
    auto localAggregator = windowAggNode->isEventTime()
        ? transformOperator(windowAggNode->localAgg())
        : nullptr;
    return std::make_unique<WindowAggregator>(
        windowAggNode->isEventTime() ? std::move(localAggregator) : nullptr,
        std::move(op),
        std::move(targets),
        std::move(keySelector),
        std::move(sliceAssigner),
        windowAggNode->windowInterval(),
        windowAggNode->useDayLightSaving(),
        windowAggNode->isEventTime(),
        windowAggNode->windowStartIndex(),
        windowAggNode->windowEndIndex());
  }
}

StatefulOperatorPtr StatefulPlanner::transformGroupWindowAggregationOperator(
    const StatefulPlanNode& planNode) {
  std::vector<StatefulOperatorPtr> targets =
      transformStatefulOperators(planNode.targets());

  auto windowAggNode =
      std::dynamic_pointer_cast<const GroupWindowAggregationNode>(
          planNode.node());
  VELOX_CHECK(windowAggNode, "Failed to cast to GroupWindowAggregationNode");

  auto op = transformOperator(windowAggNode->aggregation());

  std::unique_ptr<KeySelector> keySelector = std::make_unique<KeySelector>(
      windowAggNode->keySelectorSpec()->create(INT_MAX, true), op->pool());
  std::unique_ptr<KeySelector> sliceAssigner = std::make_unique<KeySelector>(
      windowAggNode->sliceAssignerSpec()->create(INT_MAX, true), op->pool());
  std::unique_ptr<SliceAssigner> windowAssigner =
      std::make_unique<SliceAssigner>(
          std::move(sliceAssigner),
          0,
          0,
          0,
          Window::getType(windowAggNode->windowType()),
          windowAggNode->rowtimeIndex());

  return std::make_unique<GroupWindowAggregator>(
      std::unique_ptr<GroupWindowAggsHandler>(
          dynamic_cast<GroupWindowAggsHandler*>(op.release())),
      // TODO: support window parameters
      std::make_unique<SessionWindowAssigner>(10, windowAggNode->isEventTime()),
      std::move(targets),
      std::move(keySelector),
      std::move(windowAssigner),
      windowAggNode->allowedLateness(),
      windowAggNode->produceUpdates(),
      windowAggNode->rowtimeIndex(),
      windowAggNode->isEventTime());
}

StatefulOperatorPtr StatefulPlanner::transformDeduplicateOperator(
    const StatefulPlanNode& planNode,
    const std::shared_ptr<const DeduplicateNode>& dedupNode) {
  std::vector<StatefulOperatorPtr> targets =
      transformStatefulOperators(planNode.targets());

  auto keyedStateSpec = dedupNode->keyedStateSpec();
  VELOX_CHECK_NOT_NULL(
      keyedStateSpec, "DeduplicateNode requires a keyedStateSpec");
  if (dedupNode->rowtimeIndex() < 0) {
    VELOX_UNSUPPORTED(
        "Deduplicate without a rowtime column is not supported: processing-time deduplicate is not implemented");
  }
  const auto& rowType = dedupNode->outputType();
  VELOX_CHECK_LT(
      dedupNode->rowtimeIndex(),
      static_cast<int32_t>(rowType->size()),
      "Deduplicate rowtimeIndex is out of range for the operator row type {}",
      rowType->toString());
  const auto& rowtimeType = rowType->childAt(dedupNode->rowtimeIndex());
  VELOX_CHECK(
      rowtimeType->kind() == TypeKind::TIMESTAMP,
      "Deduplicate rowtime column must be a TIMESTAMP, got {}",
      rowtimeType->toString());
  if (dedupNode->minRetentionTime() > 0) {
    VELOX_UNSUPPORTED(
        "Deduplicate with a state retention time is not supported: the operator does not expire state (minRetentionTime {})",
        dedupNode->minRetentionTime());
  }
  auto keyChannels = keyedStateSpec->keyChannels();
  auto keyTypes = keyedStateSpec->keyTypes();
  auto ranker = std::make_unique<RowTimeDeduplicateRanker>(
      nextOperatorId(),
      ctx_,
      dedupNode,
      dedupNode->minRetentionTime(),
      dedupNode->rowtimeIndex(),
      dedupNode->generateUpdateBefore(),
      dedupNode->generateInsert(),
      dedupNode->keepLastRow());
  return std::make_unique<StreamDeduplicateOperator>(
      std::move(ranker),
      std::move(keyChannels),
      std::move(keyTypes),
      std::move(targets));
}

StatefulOperatorPtr StatefulPlanner::transformStreamRankOperator(
    const StatefulPlanNode& planNode) {
  auto rankNode =
      std::dynamic_pointer_cast<const StreamRankNode>(planNode.node());
  VELOX_CHECK(rankNode, "Failed to cast to StreamRankNode");

  if (auto dedupNode = std::dynamic_pointer_cast<const DeduplicateNode>(
          rankNode->ranker())) {
    return transformDeduplicateOperator(planNode, dedupNode);
  }

  std::vector<StatefulOperatorPtr> targets =
      transformStatefulOperators(planNode.targets());

  auto op = transformOperator(rankNode->ranker());

  std::unique_ptr<KeySelector> keySelector = std::make_unique<KeySelector>(
      rankNode->keySelectorSpec()->create(INT_MAX, true), op->pool());

  return std::make_unique<StreamKeyedOperator>(
      std::move(op), std::move(keySelector), std::move(targets));
}

StatefulOperatorPtr StatefulPlanner::transformGroupAggregationOperator(
    const StatefulPlanNode& /*planNode*/) {
  VELOX_NYI("GroupAggregation operator is not supported yet");
}

StatefulOperatorPtr StatefulPlanner::transformGenericOperator(
    const StatefulPlanNode& planNode) {
  std::vector<StatefulOperatorPtr> targets =
      transformStatefulOperators(planNode.targets());
  if (auto tableScanNodeWithWatermark =
          std::dynamic_pointer_cast<const TableScanNodeWithWatermark>(
              planNode.node())) {
    auto watermarkPushDownSpec =
        tableScanNodeWithWatermark->watermarkPushDownSpec();
    VELOX_CHECK_NOT_NULL(
        watermarkPushDownSpec,
        "TableScanNodeWithWatermark requires watermarkPushDownSpec");
    std::unique_ptr<exec::Operator> op = transformOperator(planNode.node());
    auto watermarkProjectOp = std::make_unique<exec::FilterProject>(
        nextOperatorId(), ctx_, nullptr, watermarkPushDownSpec->project());
    std::unique_ptr<WatermarkGenerator> watermarkGenerator =
        std::make_unique<WatermarkGenerator>(
            std::move(watermarkProjectOp),
            watermarkPushDownSpec->idleTimeout(),
            watermarkPushDownSpec->rowtimeFieldIndex(),
            watermarkPushDownSpec->watermarkInterval());
    return std::make_unique<WatermarkSource>(
        std::move(op), std::move(targets), std::move(watermarkGenerator));
  }

  // Calc path: route FilterNode and ProjectNode (and the Filter+Project /
  // Project+Filter pairs) through StatefulCalcOperator, which augments the
  // project internally to keep $row_kind as a trailing column.
  auto node = planNode.node();
  std::shared_ptr<const core::FilterNode> filterNode = nullptr;
  std::shared_ptr<const core::ProjectNode> projectNode = nullptr;
  if (auto filter = std::dynamic_pointer_cast<const core::FilterNode>(node)) {
    filterNode = filter;
    if (node->sources().size() == 1) {
      projectNode = std::dynamic_pointer_cast<const core::ProjectNode>(
          node->sources()[0]);
    }
  } else if (
      auto project = std::dynamic_pointer_cast<const core::ProjectNode>(node)) {
    projectNode = project;
    if (project->sources().size() == 1) {
      filterNode = std::dynamic_pointer_cast<const core::FilterNode>(
          project->sources()[0]);
    }
  }
  if (filterNode || projectNode) {
    return std::make_unique<StatefulCalcOperator>(
        nextOperatorId(),
        ctx_,
        std::move(filterNode),
        std::move(projectNode),
        std::move(targets));
  }

  std::unique_ptr<exec::Operator> op = transformOperator(node);
  if (std::dynamic_pointer_cast<const core::TableScanNode>(node)) {
    return std::make_unique<StatefulSourceOperator>(
        std::move(op), std::move(targets));
  }
  if (auto tableWriteNode =
          std::dynamic_pointer_cast<const core::TableWriteNode>(
              planNode.node())) {
    return std::make_unique<StatefulSinkOperator>(
        std::move(op),
        std::move(targets),
        tableWriteNode->insertTableHandle()
            ->connectorInsertTableHandle()
            ->supportsRowKind());
  }
  return std::make_unique<StatefulOperator>(std::move(op), std::move(targets));
}

std::unique_ptr<exec::Operator> StatefulPlanner::transformOperator(
    const core::PlanNodePtr& planNode) {
  if (auto filterNode =
          std::dynamic_pointer_cast<const core::FilterNode>(planNode)) {
    if (planNode->sources().size() == 1) {
      auto next = planNode->sources()[0];
      if (auto projectNode =
              std::dynamic_pointer_cast<const core::ProjectNode>(next)) {
        return std::make_unique<exec::FilterProject>(
            nextOperatorId(), ctx_, filterNode, projectNode);
      }
    }
    return std::make_unique<exec::FilterProject>(
        nextOperatorId(), ctx_, filterNode, nullptr);
  } else if (
      auto projectNode =
          std::dynamic_pointer_cast<const core::ProjectNode>(planNode)) {
    std::shared_ptr<const core::FilterNode> filterNode = nullptr;
    const std::vector<core::PlanNodePtr>& sources = projectNode->sources();
    if (sources.size() == 1) {
      filterNode =
          std::dynamic_pointer_cast<const core::FilterNode>(sources[0]);
    }
    return std::make_unique<exec::FilterProject>(
        nextOperatorId(), ctx_, filterNode, projectNode);
  } else if (
      auto valuesNode =
          std::dynamic_pointer_cast<const core::ValuesNode>(planNode)) {
    return std::make_unique<exec::Values>(nextOperatorId(), ctx_, valuesNode);
  } else if (
      auto tableScanNode =
          std::dynamic_pointer_cast<const core::TableScanNode>(planNode)) {
    return std::make_unique<exec::TableScan>(
        nextOperatorId(), ctx_, tableScanNode);
  } else if (
      auto tableWriteNode =
          std::dynamic_pointer_cast<const core::TableWriteNode>(planNode)) {
    // For changelog-aware sinks (ConnectorInsertTableHandle::supportsRowKind),
    // augment the node with a trailing $row_kind column so per-row RowKind
    // flows through TableWriter's name-based column selection into the
    // connector DataSink.
    if (tableWriteNode->insertTableHandle()
            ->connectorInsertTableHandle()
            ->supportsRowKind()) {
      return std::make_unique<exec::TableWriter>(
          nextOperatorId(), ctx_, augmentTableWriteForRowKind(tableWriteNode));
    }
    return std::make_unique<exec::TableWriter>(
        nextOperatorId(), ctx_, tableWriteNode);
  } else if (
      auto tableWriteMergeNode =
          std::dynamic_pointer_cast<const core::TableWriteMergeNode>(
              planNode)) {
    return std::make_unique<exec::TableWriteMerge>(
        nextOperatorId(), ctx_, tableWriteMergeNode);
  } else if (
      auto joinNode =
          std::dynamic_pointer_cast<const core::HashJoinNode>(planNode)) {
    return std::make_unique<exec::HashProbe>(nextOperatorId(), ctx_, joinNode);
  } else if (
      auto joinNode =
          std::dynamic_pointer_cast<const core::NestedLoopJoinNode>(planNode)) {
    return std::make_unique<exec::NestedLoopJoinProbe>(
        nextOperatorId(), ctx_, joinNode);
  } else if (
      auto joinNode =
          std::dynamic_pointer_cast<const core::IndexLookupJoinNode>(
              planNode)) {
    return std::make_unique<exec::IndexLookupJoin>(
        nextOperatorId(), ctx_, joinNode);
  } else if (
      auto aggregationNode =
          std::dynamic_pointer_cast<const core::AggregationNode>(planNode)) {
    if (aggregationNode->isPreGrouped()) {
      return std::make_unique<exec::StreamingAggregation>(
          nextOperatorId(), ctx_, aggregationNode);
    } else {
      return std::make_unique<exec::StreamingAggregation>(
          nextOperatorId(), ctx_, aggregationNode);
    }
  } else if (
      auto expandNode =
          std::dynamic_pointer_cast<const core::ExpandNode>(planNode)) {
    return std::make_unique<exec::Expand>(nextOperatorId(), ctx_, expandNode);
  } else if (
      auto groupIdNode =
          std::dynamic_pointer_cast<const core::GroupIdNode>(planNode)) {
    return std::make_unique<exec::GroupId>(nextOperatorId(), ctx_, groupIdNode);
  } else if (
      auto topNNode =
          std::dynamic_pointer_cast<const core::TopNNode>(planNode)) {
    return std::make_unique<exec::TopN>(nextOperatorId(), ctx_, topNNode);
  } else if (
      auto limitNode =
          std::dynamic_pointer_cast<const core::LimitNode>(planNode)) {
    return std::make_unique<exec::Limit>(nextOperatorId(), ctx_, limitNode);
  } else if (
      auto orderByNode =
          std::dynamic_pointer_cast<const core::OrderByNode>(planNode)) {
    return std::make_unique<exec::OrderBy>(nextOperatorId(), ctx_, orderByNode);
  } else if (
      auto windowNode =
          std::dynamic_pointer_cast<const core::WindowNode>(planNode)) {
    return std::make_unique<exec::Window>(nextOperatorId(), ctx_, windowNode);
  } else if (
      auto rowNumberNode =
          std::dynamic_pointer_cast<const core::RowNumberNode>(planNode)) {
    return std::make_unique<exec::RowNumber>(
        nextOperatorId(), ctx_, rowNumberNode);
  } else if (
      auto topNRowNumberNode =
          std::dynamic_pointer_cast<const core::TopNRowNumberNode>(planNode)) {
    return std::make_unique<exec::TopNRowNumber>(
        nextOperatorId(), ctx_, topNRowNumberNode);
  } else if (
      auto markDistinctNode =
          std::dynamic_pointer_cast<const core::MarkDistinctNode>(planNode)) {
    return std::make_unique<exec::MarkDistinct>(
        nextOperatorId(), ctx_, markDistinctNode);
  } else if (
      auto mergeJoin =
          std::dynamic_pointer_cast<const core::MergeJoinNode>(planNode)) {
    auto mergeJoinOp =
        std::make_unique<exec::MergeJoin>(nextOperatorId(), ctx_, mergeJoin);
    ctx_->task->createMergeJoinSource(ctx_->splitGroupId, mergeJoin->id());
    return std::move(mergeJoinOp);
  } else if (
      auto unnest =
          std::dynamic_pointer_cast<const core::UnnestNode>(planNode)) {
    return std::make_unique<exec::Unnest>(nextOperatorId(), ctx_, unnest);
  } else if (
      auto enforceSingleRow =
          std::dynamic_pointer_cast<const core::EnforceSingleRowNode>(
              planNode)) {
    return std::make_unique<exec::EnforceSingleRow>(
        nextOperatorId(), ctx_, enforceSingleRow);
  } else if (
      auto assignUniqueIdNode =
          std::dynamic_pointer_cast<const core::AssignUniqueIdNode>(planNode)) {
    return std::make_unique<exec::AssignUniqueId>(
        nextOperatorId(),
        ctx_,
        assignUniqueIdNode,
        assignUniqueIdNode->taskUniqueId(),
        assignUniqueIdNode->uniqueIdCounter());
  } else if (
      auto aggsHandlerNode =
          std::dynamic_pointer_cast<const GroupWindowAggsHandlerNode>(
              planNode)) {
    return std::make_unique<GroupWindowAggsHandler>(
        nextOperatorId(), ctx_, aggsHandlerNode);
  } else if (
      auto aggsHandlerNode =
          std::dynamic_pointer_cast<const GroupAggsHandlerNode>(planNode)) {
    // FIXME: stateRetentionTime is not handled yet
    return std::make_unique<GroupAggregator>(
        nextOperatorId(),
        ctx_,
        aggsHandlerNode,
        std::make_unique<AggsHandleFunction>(), // TODO: not complete yet
        0,
        aggsHandlerNode->generateUpdateBefore());
  } else if (
      auto topNNode =
          std::dynamic_pointer_cast<const StreamTopNNode>(planNode)) {
    auto op = transformOperator(topNNode->topN());
    std::shared_ptr<KeySelector> sortKeySelector =
        std::make_shared<KeySelector>(
            topNNode->sortKeySelectorSpec()->create(INT_MAX, true), op->pool());
    return std::make_unique<AppendOnlyTopNRanker>(
        nextOperatorId(),
        ctx_,
        topNNode,
        std::move(op),
        sortKeySelector,
        topNNode->generateUpdateBefore(),
        topNNode->outputRankNumber(),
        topNNode->cacheSize());
  }
  std::unique_ptr<exec::Operator> extended =
      exec::Operator::fromPlanNode(ctx_, nextOperatorId(), planNode);
  VELOX_CHECK(
      extended,
      "Unsupported plan node: {}\n{}",
      planNode->toString(),
      process::StackTrace().toString());
  return extended;
}

} // namespace facebook::velox::stateful
