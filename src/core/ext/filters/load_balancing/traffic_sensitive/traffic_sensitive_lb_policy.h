//
// Copyright 2024 gRPC authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//

#ifndef GRPC_SRC_CORE_EXT_FILTERS_LOAD_BALANCING_TRAFFIC_SENSITIVE_TRAFFIC_SENSITIVE_LB_POLICY_H
#define GRPC_SRC_CORE_EXT_FILTERS_LOAD_BALANCING_TRAFFIC_SENSITIVE_TRAFFIC_SENSITIVE_LB_POLICY_H

#include <grpc/support/port_platform.h>

#include "src/core/ext/filters/load_balancing/lb_policy_factory.h"
#include "src/core/ext/filters/load_balancing/lb_policy_registry.h"

namespace grpc_core {

class TrafficSensitiveLbPolicyFactory : public LoadBalancingPolicyFactory {
 public:
  absl::string_view name() const override { return "traffic_sensitive"; }

  std::unique_ptr<LoadBalancingPolicy> CreateLoadBalancingPolicy(
      LoadBalancingPolicy::Args args) const override;
};

}  // namespace grpc_core

#endif  // GRPC_SRC_CORE_EXT_FILTERS_LOAD_BALANCING_TRAFFIC_SENSITIVE_TRAFFIC_SENSITIVE_LB_POLICY_H
