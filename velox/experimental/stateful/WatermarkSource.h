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
#include <atomic>
#include <cstdint>
#include <memory>

#include "velox/experimental/stateful/WatermarkGenerator.h"
#include "velox/experimental/stateful/WatermarkOperator.h"

namespace facebook::velox::stateful {

/// WatermarkSource wraps a source operator and generates watermarks from the
/// source output using WatermarkGenerator. Emission follows Flink's two paths:
/// eager interval crossing on data, and periodic pending advance on a
/// processing-time timer. When an idle timeout is configured on the generator,
/// the source also detects idle input and emits WatermarkStatus.IDLE / ACTIVE.
class WatermarkSource : public WatermarkOperator {
 public:
  WatermarkSource(
      std::unique_ptr<exec::Operator> op,
      std::vector<StatefulOperatorPtr> targets,
      std::unique_ptr<WatermarkGenerator> watermarkGenerator);

  void initialize() override;

  void advance() override;

  void close() override;

  std::string name() const override {
    return "WatermarkSource";
  }

 private:
  WatermarkIdleTracker& idleTracker() override {
    return watermarkGenerator_->idleTracker();
  }

  void advancePendingWatermark() override;

  std::unique_ptr<WatermarkGenerator> watermarkGenerator_;
};

} // namespace facebook::velox::stateful
