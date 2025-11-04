//
// Copyright 2023 gRPC authors.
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

#ifndef GRPC_SRC_CORE_LOAD_BALANCING_ML_BASED_ML_BASED_H
#define GRPC_SRC_CORE_LOAD_BALANCING_ML_BASED_ML_BASED_H

#include <grpc/support/port_platform.h>

#include <memory>
#include <vector>

#include "src/core/lib/channel/channel_args.h"
#include "src/core/lib/channel/channel_stack_builder.h"
#include "src/core/lib/load_balancing/lb_policy.h"
#include "src/core/lib/load_balancing/lb_policy_factory.h"
#include "src/core/lib/load_balancing/lb_policy_registry.h"
#include "src/core/lib/resolver/server_address.h"
#include "src/core/lib/transport/connectivity_state.h"

#include "absl/status/status.h"
#include "absl/strings/string_view.h"

namespace grpc_core {

// Forward declaration
class MLBasedPicker;

// Trace flag for ML-based load balancing
GRPC_TRACE_DECLARE(grpc_ml_based_lb_trace);

// Data structure to hold subchannel performance metrics
struct SubchannelPerformanceData {
  Subchannel* subchannel;
  double cpu_usage;  // 0.0-1.0
  double memory_usage;  // 0.0-1.0
  double disk_io_usage;  // 0.0-1.0
  Duration network_latency;
  Duration request_latency;
  double request_success_rate;  // 0.0-1.0
};

// ML-based load balancing policy
class MLBasedPolicy : public LoadBalancingPolicy {
 public:
  explicit MLBasedPolicy(Args args);
  ~MLBasedPolicy() override;

  // LoadBalancingPolicy implementation
  void ResetBackoffLocked() override;
  void UpdateLocked(UpdateArgs args) override;
  void ExitIdleLocked() override;
  void ResetLocked() override;
  PickResult PickLocked(PickArgs args) override;

 private:
  // Updates the set of subchannels based on the current address list
  void UpdateSubchannelsLocked();
  // Handles subchannel connectivity state changes
  void OnSubchannelConnectivityStateChangeLocked(grpc_channel_connectivity_state state);
  // Updates the overall connectivity state of the policy
  void UpdateConnectivityStateLocked();
  // Uses ML model to predict the best subchannel for the next request
  Subchannel* PredictBestSubchannel(const std::vector<SubchannelPerformanceData>& performance_data);
  // Refreshes all pending picks
  void RefreshPicksLocked();

  // Work serializer to serialize access to this policy
  std::unique_ptr<WorkSerializer> work_serializer_;
  // Current connectivity state
  grpc_channel_connectivity_state connectivity_state_;
  // Address list
  ServerAddressList addresses_;
  // Map of addresses to subchannels
  std::map<ServerAddress, OrphanablePtr<Subchannel>> subchannels_;
  // Service config
  RefCountedPtr<ServiceConfig> service_config_;
  // Backoff state
  BackoffState backoff_state_;
  // Random number generator for tie-breaking
  std::unique_ptr<RandomEngine> rng_;
  // List of active pickers
  std::vector<RefCountedPtr<MLBasedPicker>> pickers_;
};

// Picker for ML-based load balancing
class MLBasedPicker : public SubchannelPicker {
 public:
  explicit MLBasedPicker(Subchannel* subchannel);
  ~MLBasedPicker() override;

  // SubchannelPicker implementation
  PickResult Pick(PickArgs args) override;

  // Refreshes the picker's state
  void Refresh();

 private:
  // The subchannel to pick
  Subchannel* subchannel_;
};

// Factory for creating ML-based load balancing policies
class MLBasedPolicyFactory : public LoadBalancingPolicyFactory {
 public:
  // LoadBalancingPolicyFactory implementation
  absl::StatusOr<RefCountedPtr<LoadBalancingPolicy::Config>>
  ParseLoadBalancingConfig(const Json& json) const override;
  OrphanablePtr<LoadBalancingPolicy> CreateLoadBalancingPolicy(
      LoadBalancingPolicy::Args args) const override;
  const char* name() const override;
};

}  // namespace grpc_core

#endif  // GRPC_SRC_CORE_LOAD_BALANCING_ML_BASED_ML_BASED_H
