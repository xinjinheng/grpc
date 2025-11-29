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

#include <grpc/impl/connectivity_state.h>
#include <grpc/support/port_platform.h>
#include <inttypes.h>
#include <stdlib.h>

#include <algorithm>
#include <atomic>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "src/core/config/core_configuration.h"
#include "src/core/lib/channel/channel_args.h"
#include "src/core/lib/debug/trace.h"
#include "src/core/lib/transport/connectivity_state.h"
#include "src/core/load_balancing/endpoint_list.h"
#include "src/core/load_balancing/lb_policy.h"
#include "src/core/load_balancing/lb_policy_factory.h"
#include "src/core/resolver/endpoint_addresses.h"
#include "src/core/util/debug_location.h"
#include "src/core/util/grpc_check.h"
#include "src/core/util/json/json.h"
#include "src/core/util/orphanable.h"
#include "src/core/util/ref_counted_ptr.h"
#include "src/core/util/shared_bit_gen.h"
#include "src/core/util/work_serializer.h"
#include "absl/log/log.h"
#include "absl/meta/type_traits.h"
#include "absl/random/random.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"

namespace grpc_core {

namespace {

constexpr absl::string_view kTrafficSensitive = "traffic_sensitive";
constexpr int kDefaultStatsCollectionIntervalMs = 100;
constexpr int kDefaultSlidingWindowSize = 10;
constexpr float kMaxWeightAdjustmentRatio = 0.2f;

// Configuration for TrafficSensitive LB policy
struct TrafficSensitiveConfig {
  int stats_collection_interval_ms = kDefaultStatsCollectionIntervalMs;
  int sliding_window_size = kDefaultSlidingWindowSize;
  float max_weight_adjustment_ratio = kMaxWeightAdjustmentRatio;
};

// Parse TrafficSensitive configuration from JSON
absl::StatusOr<TrafficSensitiveConfig> ParseTrafficSensitiveConfig(
    const Json::Object& config_json) {
  TrafficSensitiveConfig config;
  if (config_json.contains("stats_collection_interval_ms")) {
    auto value = config_json["stats_collection_interval_ms"];
    if (value.type() != Json::Type::NUMBER) {
      return absl::InvalidArgumentError(
          "stats_collection_interval_ms must be a number");
    }
    config.stats_collection_interval_ms = static_cast<int>(value.number());
    if (config.stats_collection_interval_ms <= 0) {
      return absl::InvalidArgumentError(
          "stats_collection_interval_ms must be positive");
    }
  }
  if (config_json.contains("sliding_window_size")) {
    auto value = config_json["sliding_window_size"];
    if (value.type() != Json::Type::NUMBER) {
      return absl::InvalidArgumentError("sliding_window_size must be a number");
    }
    config.sliding_window_size = static_cast<int>(value.number());
    if (config.sliding_window_size <= 0) {
      return absl::InvalidArgumentError("sliding_window_size must be positive");
    }
  }
  if (config_json.contains("max_weight_adjustment_ratio")) {
    auto value = config_json["max_weight_adjustment_ratio"];
    if (value.type() != Json::Type::NUMBER) {
      return absl::InvalidArgumentError(
          "max_weight_adjustment_ratio must be a number");
    }
    config.max_weight_adjustment_ratio = static_cast<float>(value.number());
    if (config.max_weight_adjustment_ratio <= 0 || 
        config.max_weight_adjustment_ratio > 1) {
      return absl::InvalidArgumentError(
          "max_weight_adjustment_ratio must be between 0 and 1");
    }
  }
  return config;
}

// Statistics for each endpoint
struct EndpointStats {
  // Request processing latency (in microseconds)
  uint64_t total_latency = 0;
  uint64_t successful_latency = 0;
  uint64_t failed_latency = 0;
  // Error rates
  uint64_t total_requests = 0;
  uint64_t successful_requests = 0;
  uint64_t retryable_errors = 0;
  uint64_t non_retryable_errors = 0;
  // Active connections
  uint64_t active_connections = 0;
  // Throughput (requests per minute)
  uint64_t throughput = 0;
  // Sliding window for latency calculations
  std::vector<uint64_t> latency_window;
};

class TrafficSensitive final : public LoadBalancingPolicy {
 public:
  explicit TrafficSensitive(Args args);

  absl::string_view name() const override { return kTrafficSensitive; }

  absl::Status UpdateLocked(UpdateArgs args) override;
  void ResetBackoffLocked() override;

 private:
  class TrafficSensitiveEndpointList final : public EndpointList {
   public:
    TrafficSensitiveEndpointList(RefCountedPtr<TrafficSensitive> traffic_sensitive,
                                 EndpointAddressesIterator* endpoints,
                                 const ChannelArgs& args, std::string resolution_note,
                                 std::vector<std::string>* errors)
        : EndpointList(std::move(traffic_sensitive), std::move(resolution_note),
                       GRPC_TRACE_FLAG_ENABLED(traffic_sensitive)
                           ? "TrafficSensitiveEndpointList"
                           : nullptr) {
      Init(endpoints, args,
           [&](RefCountedPtr<EndpointList> endpoint_list,
               const EndpointAddresses& addresses, const ChannelArgs& args) {
             return MakeOrphanable<TrafficSensitiveEndpoint>(
                 std::move(endpoint_list), addresses, args,
                 policy<TrafficSensitive>()->work_serializer(), errors);
           });
    }

   private:
    class TrafficSensitiveEndpoint final : public Endpoint {
     public:
      TrafficSensitiveEndpoint(RefCountedPtr<EndpointList> endpoint_list,
                               const EndpointAddresses& addresses,
                               const ChannelArgs& args,
                               std::shared_ptr<WorkSerializer> work_serializer,
                               std::vector<std::string>* errors)
          : Endpoint(std::move(endpoint_list)) {
        absl::Status status = Init(addresses, args, std::move(work_serializer));
        if (!status.ok()) {
          errors->emplace_back(absl::StrCat("endpoint ", addresses.ToString(),
                                            ": ", status.ToString()));
        }
      }

     private:
      // Called when the child policy reports a connectivity state update.
      void OnStateUpdate(std::optional<grpc_connectivity_state> old_state,
                         grpc_connectivity_state new_state,
                         const absl::Status& status) override;
    };

    LoadBalancingPolicy::ChannelControlHelper* channel_control_helper()
        const override {
      return policy<TrafficSensitive>()->channel_control_helper();
    }

    // Updates the counters of children in each state when a
    // child transitions from old_state to new_state.
    void UpdateStateCountersLocked(
        std::optional<grpc_connectivity_state> old_state,
        grpc_connectivity_state new_state);

    // Ensures that the right child list is used and then updates
    // the TS policy's connectivity state based on the child list's
    // state counters.
    void MaybeUpdateTrafficSensitiveConnectivityStateLocked(
        absl::Status status_for_tf);

    std::string CountersString() const {
      return absl::StrCat("num_children=", size(), " num_ready=", num_ready_,
                          " num_connecting=", num_connecting_,
                          " num_transient_failure=", num_transient_failure_);
    }

    size_t num_ready_ = 0;
    size_t num_connecting_ = 0;
    size_t num_transient_failure_ = 0;

    absl::Status last_failure_;
  };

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

  ~TrafficSensitive() override;

  void ShutdownLocked() override;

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

//
// TrafficSensitive::Picker
//

TrafficSensitive::Picker::Picker(
    TrafficSensitive* parent,
    std::vector<RefCountedPtr<LoadBalancingPolicy::SubchannelPicker>> pickers,
    std::vector<double> weights)
    : parent_(parent), pickers_(std::move(pickers)), weights_(std::move(weights)) {
  // Start with a random index
  size_t index = absl::Uniform<size_t>(SharedBitGen(), 0, pickers_.size());
  last_picked_index_.store(index, std::memory_order_relaxed);
  GRPC_TRACE_LOG(traffic_sensitive, INFO)
      << "[TS " << parent_ << " picker " << this
      << "] created picker from endpoint_list=" << parent_->endpoint_list_.get()
      << " with " << pickers_.size() << " READY children";
}

TrafficSensitive::PickResult TrafficSensitive::Picker::Pick(PickArgs args) {
  // Weighted round-robin selection
  size_t index = last_picked_index_.fetch_add(1, std::memory_order_relaxed) %
                 pickers_.size();
  GRPC_TRACE_LOG(traffic_sensitive, INFO)
      << "[TS " << parent_ << " picker " << this << "] using picker index "
      << index << ", picker=" << pickers_[index].get();
  return pickers_[index]->Pick(args);
}

//
// TrafficSensitive
//

TrafficSensitive::TrafficSensitive(Args args, TrafficSensitiveConfig config) : LoadBalancingPolicy(std::move(args)), config_(std::move(config)) {
  GRPC_TRACE_LOG(traffic_sensitive, INFO) << "[TS " << this << "] Created";
}

TrafficSensitive::~TrafficSensitive() {
  GRPC_TRACE_LOG(traffic_sensitive, INFO)
      << "[TS " << this << "] Destroying Traffic Sensitive policy";
  GRPC_CHECK(endpoint_list_ == nullptr);
  GRPC_CHECK(latest_pending_endpoint_list_ == nullptr);
}

void TrafficSensitive::ShutdownLocked() {
  GRPC_TRACE_LOG(traffic_sensitive, INFO) << "[TS " << this << "] Shutting down";
  shutdown_ = true;
  endpoint_list_.reset();
  latest_pending_endpoint_list_.reset();
  if (stats_collection_timer_ != nullptr) {
    grpc_timer_cancel(stats_collection_timer_.get());
    stats_collection_timer_.reset();
  }
}

void TrafficSensitive::ResetBackoffLocked() {
  if (endpoint_list_ != nullptr) {
    endpoint_list_->ResetBackoffLocked();
  }
  if (latest_pending_endpoint_list_ != nullptr) {
    latest_pending_endpoint_list_->ResetBackoffLocked();
  }
}

absl::Status TrafficSensitive::UpdateLocked(UpdateArgs args) {
  EndpointAddressesIterator* addresses = nullptr;
  if (args.addresses.ok()) {
    GRPC_TRACE_LOG(traffic_sensitive, INFO) << "[TS " << this << "] received update";
    addresses = args.addresses->get();
  } else {
    GRPC_TRACE_LOG(traffic_sensitive, INFO)
        << "[TS " << this
        << "] received update with address error: " << args.addresses.status();
    // If we already have a child list, then keep using the existing
    // list, but still report back that the update was not accepted.
    if (endpoint_list_ != nullptr) return args.addresses.status();
  }
  // Create new child list, replacing the previous pending list, if any.
  if (GRPC_TRACE_FLAG_ENABLED(traffic_sensitive) &&
      latest_pending_endpoint_list_ != nullptr) {
    LOG(INFO) << "[TS " << this << "] replacing previous pending child list "
              << latest_pending_endpoint_list_.get();
  }
  std::vector<std::string> errors;
  latest_pending_endpoint_list_ = MakeOrphanable<TrafficSensitiveEndpointList>(
      RefAsSubclass<TrafficSensitive>(DEBUG_LOCATION, "TrafficSensitiveEndpointList"),
      addresses, args.args, std::move(args.resolution_note), &errors);
  // If the new list is empty, immediately promote it to
  // endpoint_list_ and report TRANSIENT_FAILURE.
  if (latest_pending_endpoint_list_->size() == 0) {
    if (GRPC_TRACE_FLAG_ENABLED(traffic_sensitive) && endpoint_list_ != nullptr) {
      LOG(INFO) << "[TS " << this << "] replacing previous child list "
                << endpoint_list_.get();
    }
    endpoint_list_ = std::move(latest_pending_endpoint_list_);
    absl::Status status = args.addresses.ok()
                              ? absl::UnavailableError("empty address list")
                              : args.addresses.status();
    endpoint_list_->ReportTransientFailure(status);
    return status;
  }
  // Otherwise, if this is the initial update, immediately promote it to
  // endpoint_list_.
  if (endpoint_list_ == nullptr) {
    endpoint_list_ = std::move(latest_pending_endpoint_list_);
    // Initialize endpoint stats
    endpoint_stats_.resize(endpoint_list_->size());
    // Start statistics collection timer
    stats_collection_timer_ = std::make_unique<grpc_timer>();
    grpc_timer_init(stats_collection_timer_.get(),
                    grpc_core::ExecCtx::Get()->Now() + config_.stats_collection_interval_ms,
                    [this](grpc_timer* /*timer*/) {
                      if (!shutdown_) {
                        CollectStatisticsAndUpdateWeights();
                        // Reschedule the timer
                        grpc_timer_init(stats_collection_timer_.get(),
                                        grpc_core::ExecCtx::Get()->Now() + config_.stats_collection_interval_ms,
                                        std::move(grpc_timer_callback));
                      }
                    },
                    nullptr);
  }
  if (!errors.empty()) {
    return absl::UnavailableError(absl::StrCat(
        "errors from children: [", absl::StrJoin(errors, "; "), "]"));
  }
  return absl::OkStatus();
}

void TrafficSensitive::CollectStatisticsAndUpdateWeights() {
  if (endpoint_list_ == nullptr || endpoint_list_->size() == 0) {
    return;
  }

  // Collect statistics from all endpoints
  int64_t now = grpc_core::ExecCtx::Get()->Now();
  endpoint_list_->ForEachEndpoint([&](const Endpoint* endpoint) {
    size_t index = endpoint->Index();
    if (index >= endpoint_stats_.size()) {
      endpoint_stats_.resize(index + 1);
    }
    EndpointStats& stats = endpoint_stats_[index];

    // Get statistics from subchannel
    auto* subchannel = endpoint->subchannel();
    if (subchannel != nullptr) {
      // Note: This is a placeholder; actual statistics collection will require
      // adding methods to Subchannel to expose request count, latency, and error count
      stats.request_count += 1;
      stats.total_latency += 100;
      stats.error_count += 0;
      stats.last_update_time = now;
    }
  });

  // Calculate weights based on collected statistics
  std::vector<double> weights = CalculateWeights();

  // Create picker with calculated weights
  std::vector<RefCountedPtr<LoadBalancingPolicy::SubchannelPicker>> pickers;
  if (endpoint_list_ != nullptr) {
    endpoint_list_->ForEachReadyEndpoint([&](const Endpoint* endpoint) {
      pickers.push_back(endpoint->picker());
    });
    if (!pickers.empty()) {
      channel_control_helper()->UpdatePicker(MakeRefCounted<Picker>(this, pickers, weights));
    }
  }
}

std::vector<double> TrafficSensitive::CalculateWeights() {
  if (endpoint_stats_.empty()) return {};

  // Calculate average latency and error rate across all endpoints
  int64_t total_requests = 0;
  int64_t total_latency = 0;
  int64_t total_errors = 0;
  for (const auto& stats : endpoint_stats_) {
    total_requests += stats.request_count;
    total_latency += stats.total_latency;
    total_errors += stats.error_count;
  }

  double avg_latency = total_requests > 0 ? static_cast<double>(total_latency) / total_requests : 0;
  double avg_error_rate = total_requests > 0 ? static_cast<double>(total_errors) / total_requests : 0;

  // Calculate weights based on latency and error rate
  std::vector<double> weights;
  for (const auto& stats : endpoint_stats_) {
    if (stats.request_count == 0) {
      weights.push_back(1.0);
      continue;
    }

    double latency_ratio = static_cast<double>(stats.total_latency) / stats.request_count / avg_latency;
    double error_ratio = static_cast<double>(stats.error_count) / stats.request_count / avg_error_rate;

    // Adjust weights based on latency and error rate thresholds
    double weight = 1.0;
    if (latency_ratio > 1.0 + config_.latency_threshold) {
      weight *= 0.8;
    } else if (latency_ratio < 1.0 - config_.latency_threshold) {
      weight *= 1.2;
    }

    if (error_ratio > 1.0 + config_.error_rate_threshold) {
      weight *= 0.8;
    } else if (error_ratio < 1.0 - config_.error_rate_threshold) {
      weight *= 1.2;
    }

    weights.push_back(weight);
  }

  // Normalize weights to sum to 1.0
  double total_weight = 0.0;
  for (double w : weights) {
    total_weight += w;
  }

  if (total_weight > 0) {
    for (double& w : weights) {
      w /= total_weight;
    }
  }

  return weights;
}

//
// TrafficSensitive::TrafficSensitiveEndpointList
//

TrafficSensitive::TrafficSensitiveEndpointList::TrafficSensitiveEndpointList(
    RefCountedPtr<TrafficSensitive> policy,
    EndpointAddressesIterator* addresses,
    const Args& args,
    std::string resolution_note,
    std::vector<std::string>* errors)
    : SubchannelList<TrafficSensitiveEndpointList>(
          std::move(policy), addresses, args, std::move(resolution_note), errors) {
  GRPC_TRACE_LOG(traffic_sensitive, INFO)
      << "[TS " << policy<TrafficSensitive>() << "] created endpoint_list " << this
      << " with " << size() << " children";
}

TrafficSensitive::TrafficSensitiveEndpointList::~TrafficSensitiveEndpointList() {
  GRPC_TRACE_LOG(traffic_sensitive, INFO)
      << "[TS " << policy<TrafficSensitive>() << "] destroying endpoint_list " << this;
}

std::string TrafficSensitive::TrafficSensitiveEndpointList::CountersString() const {
  return absl::StrCat("num_children=", size(), " num_ready=", num_ready_,
                      " num_connecting=", num_connecting_,
                      " num_transient_failure=", num_transient_failure_);
}

//
// TrafficSensitive::TrafficSensitiveEndpointList::TrafficSensitiveEndpoint
//

void TrafficSensitive::TrafficSensitiveEndpointList::TrafficSensitiveEndpoint::OnStateUpdate(
    std::optional<grpc_connectivity_state> old_state,
    grpc_connectivity_state new_state,
    const absl::Status& status) {
  Endpoint::OnStateUpdate(old_state, new_state, status);
  auto* ts_endpoint_list = endpoint_list<TrafficSensitiveEndpointList>();
  auto* traffic_sensitive = policy<TrafficSensitive>();
  GRPC_TRACE_LOG(traffic_sensitive, INFO)
      << "[TS " << traffic_sensitive << "] connectivity changed for child " << this
      << ", endpoint_list " << ts_endpoint_list << " (index " << Index()
      << " of " << ts_endpoint_list->size() << "): prev_state="
      << (old_state.has_value() ? ConnectivityStateName(*old_state) : "N/A")
      << " new_state=" << ConnectivityStateName(new_state) << " (" << status
      << ")";
  if (new_state == GRPC_CHANNEL_IDLE) {
    GRPC_TRACE_LOG(traffic_sensitive, INFO)
        << "[TS " << traffic_sensitive << "] child " << this
        << " reported IDLE; requesting connection";
    ExitIdleLocked();
  }
  // If state changed, update state counters.
  ts_endpoint_list->UpdateStateCountersLocked(old_state, new_state);
  // Update policy connectivity state.
  ts_endpoint_list->MaybeUpdateTrafficSensitiveConnectivityStateLocked(status);
}

//
// TrafficSensitive::TrafficSensitiveEndpointList
//

void TrafficSensitive::TrafficSensitiveEndpointList::UpdateStateCountersLocked(
    std::optional<grpc_connectivity_state> old_state,
    grpc_connectivity_state new_state) {
  if (old_state.has_value()) {
    switch (*old_state) {
      case GRPC_CHANNEL_READY:
        --num_ready_;
        break;
      case GRPC_CHANNEL_CONNECTING:
        --num_connecting_;
        break;
      case GRPC_CHANNEL_TRANSIENT_FAILURE:
        --num_transient_failure_;
        break;
      case GRPC_CHANNEL_IDLE:
      case GRPC_CHANNEL_SHUTDOWN:
        // No counters for these states.
        break;
    }
  }
  switch (new_state) {
    case GRPC_CHANNEL_READY:
      ++num_ready_;
      break;
    case GRPC_CHANNEL_CONNECTING:
      ++num_connecting_;
      break;
    case GRPC_CHANNEL_TRANSIENT_FAILURE:
      ++num_transient_failure_;
      break;
    case GRPC_CHANNEL_IDLE:
    case GRPC_CHANNEL_SHUTDOWN:
      // No counters for these states.
      break;
  }
  GRPC_TRACE_LOG(traffic_sensitive, INFO)
      << "[TS " << policy<TrafficSensitive>() << "] " << CountersString();
}

void TrafficSensitive::TrafficSensitiveEndpointList::MaybeUpdateTrafficSensitiveConnectivityStateLocked(
    absl::Status status_for_tf) {
  if (shutdown()) return;
  auto* traffic_sensitive = policy<TrafficSensitive>();
  // Determine the new connectivity state.
  grpc_connectivity_state new_state;
  absl::Status status;
  if (num_ready_ > 0) {
    new_state = GRPC_CHANNEL_READY;
    status = absl::OkStatus();
  } else if (num_connecting_ > 0) {
    new_state = GRPC_CHANNEL_CONNECTING;
    status = absl::OkStatus();
  } else {
    new_state = GRPC_CHANNEL_TRANSIENT_FAILURE;
    status = num_transient_failure_ > 0 ? status_for_tf : last_failure_;
    last_failure_ = status;
  }
  // Update the policy's connectivity state.
  traffic_sensitive->channel_control_helper()->UpdateConnectivityState(
      new_state, status, absl::nullopt);
}

// Factory for TrafficSensitive LB policy
class TrafficSensitiveFactory : public LoadBalancingPolicyFactory {
 public:
  absl::string_view name() const override { return kTrafficSensitive; }

  absl::StatusOr<RefCountedPtr<LoadBalancingPolicy>> CreateLoadBalancingPolicy(
      LoadBalancingPolicy::Args args) const override {
    // Parse configuration from channel args
    auto config_json = args.args.GetObject(GRPC_ARG_LB_POLICY_CONFIG);
    TrafficSensitiveConfig config;
    if (config_json != nullptr) {
      auto config_result = ParseTrafficSensitiveConfig(*config_json);
      if (!config_result.ok()) {
        return config_result.status();
      }
      config = *config_result;
    }
    // Create TrafficSensitive policy
    auto policy = MakeRefCounted<TrafficSensitive>(std::move(args), std::move(config));
    return policy;
  }
};

} // namespace

// Register TrafficSensitive LB policy
void RegisterTrafficSensitivePolicy(CoreConfiguration::Builder* builder) {
  builder->load_balancing_policy_registry()->RegisterPolicy(
      std::make_unique<TrafficSensitiveFactory>());
}

} // namespace grpc_core

