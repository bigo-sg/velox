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
#include "velox/functions/flinksql/aggregates/RegisterAggregateFunctions.h"

#include "velox/functions/flinksql/aggregates/AverageAggregate.h"
#include "velox/functions/flinksql/aggregates/CountAggregate.h"
#include "velox/functions/flinksql/aggregates/MinMaxAggregate.h"
#include "velox/functions/flinksql/aggregates/SumAggregate.h"

namespace facebook::velox::aggregate::flinksql {

void registerAggregateFunctions(
    const std::string& prefix,
    bool withCompanionFunctions,
    bool overwrite) {
  registerAverageAggregate(prefix, withCompanionFunctions, overwrite);
  registerCountAggregate(prefix, withCompanionFunctions, overwrite);
  registerMinMaxAggregates(prefix, withCompanionFunctions, overwrite);
  registerSumAggregate(prefix, withCompanionFunctions, overwrite);
}

} // namespace facebook::velox::aggregate::flinksql
