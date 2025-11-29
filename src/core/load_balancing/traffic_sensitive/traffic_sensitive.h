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

#ifndef GRPC_SRC_CORE_LOAD_BALANCING_TRAFFIC_SENSITIVE_TRAFFIC_SENSITIVE_H
#define GRPC_SRC_CORE_LOAD_BALANCING_TRAFFIC_SENSITIVE_TRAFFIC_SENSITIVE_H

#include <memory>
#include <string>
#include <vector>

#include "absl/container/inlined_vector.h"
#include "absl/status/status.h"
#include "absl/strings/string_view.h"
#include "src/core/load_balancing/load_balancing_policy.h"
#include "src/core/load_balancing/subchannel_list.h"
#include "src/core/load_balancing/subchannel_picker.h"
#include "src/core/load_balancing/subchannel_stream_client.h"
#include "src/core/util/ref_counted_ptr.h"

namespace grpc_core {

// Statistics for each endpoint
struct EndpointStats {
  // Number of requests processed
  int64_t request_count = 0;
  // Total latency of all requests
  int64_t total_latency = 0;
  // Number of failed requests
  int64_t error_count = 0;
  // Last update time
  int64_t last_update_time = 0;
};

// Configuration for TrafficSensitive LB policy
struct TrafficSensitiveConfig {
  // Default values
  static constexpr int kDefaultStatsCollectionIntervalMs = 1000;
  static constexpr double kDefaultLatencyThreshold = 0.5;
  static constexpr double kDefaultErrorRateThreshold = 0.1;

  // Statistics collection interval in milliseconds
  int stats_collection_interval_ms = kDefaultStatsCollectionIntervalMs;
  // Threshold for latency (relative to average)
  double latency_threshold = kDefaultLatencyThreshold;
  // Threshold for error rate
  double error_rate_threshold = kDefaultErrorRateThreshold;
};

// TrafficSensitive load balancing policy.
class TrafficSensitive final : public LoadBalancingPolicy {
 public:
  class TrafficSensitiveEndpointList final : public SubchannelList<TrafficSensitiveEndpointList> {
 public:
  class TrafficSensitiveEndpoint final : public SubchannelList<TrafficSensitiveEndpointList>::Endpoint {
   public:
    using SubchannelList<TrafficSensitiveEndpointList>::Endpoint::Endpoint;

    void OnStateUpdate(std::optional<grpc_connectivity_state> old_state,
                       grpc_connectivity_state new_state,
                       const absl::Status& status) override;
  };

  TrafficSensitiveEndpointList(RefCountedPtr<TrafficSensitive> policy,
                               EndpointAddressesIterator* addresses,
                               const Args& args,
                               std::string resolution_note,
                               std::vector<std::string>* errors);
  ~TrafficSensitiveEndpointList() override;

  // Not copyable or movable.
  TrafficSensitiveEndpointList(const TrafficSensitiveEndpointList&) = delete;
  TrafficSensitiveEndpointList& operator=(const TrafficSensitiveEndpointList&) = delete;

  // Updates state counters when an endpoint's state changes.
  void UpdateStateCountersLocked(std::optional<grpc_connectivity_state> old_state,
                                 grpc_connectivity_state new_state);

  // Updates the TrafficSensitive policy's connectivity state if needed.
  void MaybeUpdateTrafficSensitiveConnectivityStateLocked(absl::Status status);

  // Returns a string representation of the current state counters.
  std::string CountersString() const;

  size_t num_ready() const { return num_ready_; }
  size_t num_connecting() const { return num_connecting_; }
  size_t num_transient_failure() const { return num_transient_failure_; }

 private:
  size_t num_ready_ = 0;
  size_t num_connecting_ = 0;
  size_t num_transient_failure_ = 0;
  absl::Status last_failure_;
};

  TrafficSensitive(Args args);
  ~TrafficSensitive() override;

  // Not copyable or movable.
  TrafficSensitive(const TrafficSensitive&) = delete;
  TrafficSensitive& operator=(const TrafficSensitive&) = delete;

  void ShutdownLocked() override;

  void ResetBackoffLocked() override;

  absl::Status UpdateLocked(UpdateArgs args) override;

 private:
  // Picker implementation for TrafficSensitive policy.
  class Picker final : public SubchannelPicker {
   public:
    Picker(TrafficSensitive* parent,
           std::vector<RefCountedPtr<LoadBalancingPolicy::SubchannelPicker>> pickers,
           std::vector<double> weights);

    PickResult Pick(PickArgs args) override;

   private:
    // Using pointer value only, no ref held -- do not dereference!
    TrafficSensitive* parent_;

    std::vector<RefCountedPtr<LoadBalancingPolicy::SubchannelPicker>> pickers_;
    std::vector<double> weights_;
    std::atomic<size_t> last_picked_index_;
  };

  // Collects statistics from all endpoints and updates weights
  void CollectStatisticsAndUpdateWeights();

  // Calculates weights based on collected statistics
  std::vector<double> CalculateWeights();

  // Current child list.
  OrphanablePtr<TrafficSensitiveEndpointList> endpoint_list_;
  // Latest pending child list.
  OrphanablePtr<TrafficSensitiveEndpointList> latest_pending_endpoint_list_;

  bool shutdown_ = false;
  TrafficSensitiveConfig config_;
  std::vector<EndpointStats> endpoint_stats_;
  std::unique_ptr<grpc_timer> stats_collection_timer_;
};

// Register the TrafficSensitive load balancing policy.
void RegisterTrafficSensitivePolicy(CoreConfiguration::Builder* builder);

} // namespace grpc_core

#endif // GRPC_SRC_CORE_LOAD_BALANCING_TRAFFIC_SENSITIVE_TRAFFIC_SENSITIVE_H
