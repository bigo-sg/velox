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
// [group-window-agg 代码标注] 聚合注册的接线：调 AggregateFunctionsRegistration.cpp
// 的注册入口，把 COUNT/SUM 挂进 flinksql 聚合注册表（说明见 .h 和 CountSumAggregates.h 标注）。
#include "velox/functions/flinksql/registration/RegistrationFunctions.h"

namespace facebook::velox::functions::flinksql {

void registerFunctions(const std::string& prefix) {
  registerArithmeticFunctions(prefix);
  registerConditionalFunctions(prefix);
  registerHashFunctions(prefix);
  registerJsonFunctions(prefix);
  registerLogicalFunctions(prefix);
  registerStringFunctions(prefix);
  registerTemporalFunctions(prefix);
  // Aggregate registrations honor the caller's prefix like the scalar
  // families; under the default bare names they overwrite the prestosql/
  // sparksql baseline (see the Init.cc registration order in the FLINK
  // preset); the P0 supply is SUM + COUNT.
  // [group-window-agg 标注] 聚合注册接线：调用
  // AggregateFunctionsRegistration.cpp 里的注册入口，把
  // CountSumAggregates.h 的 COUNT/SUM（Flink 语义版）挂进 flinksql
  // 聚合注册表。overwrite=true 让裸名在 FLINK 预设下覆盖同名基线注册
  // （说明见 RegistrationFunctions.h 和 CountSumAggregates.h 标注）。
  aggregate::flinksql::registerAggregateFunctions(prefix);
}

} // namespace facebook::velox::functions::flinksql
