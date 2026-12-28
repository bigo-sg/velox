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

#include <vector>

#include "velox/common/base/Exceptions.h"
#include "velox/type/Type.h"

namespace facebook::velox::stateful {

/// The column types a key space is built over; any other type fails loud.
inline void checkStateKeyTypes(const std::vector<TypePtr>& keyTypes) {
  for (const auto& type : keyTypes) {
    switch (type->kind()) {
      case TypeKind::BOOLEAN:
      case TypeKind::TINYINT:
      case TypeKind::SMALLINT:
      case TypeKind::INTEGER:
      case TypeKind::BIGINT:
      case TypeKind::HUGEINT:
      case TypeKind::REAL:
      case TypeKind::DOUBLE:
      case TypeKind::TIMESTAMP:
      case TypeKind::VARCHAR:
      case TypeKind::VARBINARY:
        break;
      default:
        VELOX_NYI(
            "State key column type {} is not supported yet", type->kindName());
    }
  }
}

} // namespace facebook::velox::stateful
