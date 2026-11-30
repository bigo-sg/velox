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
#include <string>

namespace facebook::velox::functions::flinksql {

// Register Flink SQL functions. Idempotent within a process; existing
// registrations with the same name are replaced.
void registerFunctions(const std::string& prefix = "");

void registerArithmeticFunctions(const std::string& prefix = "");
void registerConditionalFunctions(const std::string& prefix = "");
void registerHashFunctions(const std::string& prefix = "");
void registerJsonFunctions(const std::string& prefix = "");
void registerLogicalFunctions(const std::string& prefix = "");
void registerStringFunctions(const std::string& prefix = "");
void registerTemporalFunctions(const std::string& prefix = "");

} // namespace facebook::velox::functions::flinksql

namespace facebook::velox::aggregate::flinksql {

// [group-window-agg 代码标注] 聚合函数注册声明（新增）：在 flinksql
// 命名空间下以裸名（prefix ""）注册 Flink 语义的 SUM 和 COUNT。为什么需要：
// velox 基线（prestosql/sparksql 命名空间）的同名聚合语义和 Flink 有分歧
// （例如 Flink 的 COUNT 空输入返回 0 不返回 null、SUM 的结果类型规则不同）。
// 注册时 overwrite=true（同名覆盖）：Init.cc 的注册顺序把 flinksql 放在最后，
// FLINK 预设下裸名优先解析到后注册的 Flink 语义实现。这是 flinksql 命名
// 空间预留的扩展机制（和已有标量函数注册同一路径），算子配套的函数注册。
// CountSumAggregates.h 里有具体实现（头文件有自己的标注）。注册函数声明
// 本身不碰框架逻辑，只加到 flinksql 自己的注册树里。
void registerAggregateFunctions(
    const std::string& prefix = "",
    bool withCompanionFunctions = false,
    bool overwrite = true);

void registerSumAggregate(
    const std::string& prefix = "",
    bool withCompanionFunctions = false,
    bool overwrite = true);
void registerCountAggregate(
    const std::string& prefix = "",
    bool withCompanionFunctions = false,
    bool overwrite = true);

} // namespace facebook::velox::aggregate::flinksql
