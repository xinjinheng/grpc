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

#include "src/core/load_balancing/ml_based/ml_based.h"

#include <grpc/support/port_platform.h>

#include <algorithm>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "src/core/lib/address_utils/parse_address.h"
#include "src/core/lib/channel/channel_args.h"
#include "src/core/lib/channel/channel_stack_builder.h"
#include "src/core/lib/debug/trace.h"
#include "src/core/lib/gprpp/orphanable.h"
#include "src/core/lib/gprpp/ref_counted_ptr.h"
#include "src/core/lib/gprpp/sync.h"
#include "src/core/lib/iomgr/combiner.h"
#include "src/core/lib/iomgr/error.h"
#include "src/core/lib/iomgr/exec_ctx.h"
#include "src/core/lib/iomgr/timer.h"
#include "src/core/lib/resolver/server_address.h"
#include "src/core/lib/service_config/service_config.h"
#include "src/core/lib/service_config/service_config_call_data.h"
#include "src/core/lib/slice/slice.h"
#include "src/core/lib/transport/connectivity_state.h"
#include "src/core/lib/transport/error_utils.h"
#include "src/core/lib/transport/metadata_batch.h"
#include "src/core/lib/transport/transport.h"
#include "src/core/util/json/json.h"

#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"

namespace grpc_core {

TraceFlag grpc_ml_based_lb_trace(false, "ml_based_lb");

//
// MLBasedPolicy
//

MLBasedPolicy::MLBasedPolicy(Args args)
    : LoadBalancingPolicy(std::move(args)),
      work_serializer_(std::make_unique<WorkSerializer>(
          "MLBasedPolicy::work_serializer")),
      connectivity_state_(GRPC_CHANNEL_CONNECTING),
      rng_(RandomEngine::CreateWithRandomSeed()) {
  if (GRPC_TRACE_FLAG_ENABLED(grpc_ml_based_lb_trace)) {
    gpr_log(GPR_INFO, "MLBasedPolicy created");
  }
}

MLBasedPolicy::~MLBasedPolicy() {
  if (GRPC_TRACE_FLAG_ENABLED(grpc_ml_based_lb_trace)) {
    gpr_log(GPR_INFO, "MLBasedPolicy destroyed");
  }
}

void MLBasedPolicy::ResetBackoffLocked() {
  // Reset backoff state
  backoff_state_.Reset();
}

void MLBasedPolicy::UpdateLocked(UpdateArgs args) {
  if (GRPC_TRACE_FLAG_ENABLED(grpc_ml_based_lb_trace)) {
    gpr_log(GPR_INFO, "MLBasedPolicy::UpdateLocked");
  }

  // Update service config
  if (args.service_config != nullptr) {
    service_config_ = args.service_config;
  }

  // Update address list
  if (args.addresses != nullptr) {
    addresses_ = std::move(*args.addresses);
  }

  // Update subchannels
  UpdateSubchannelsLocked();

  // Update connectivity state
  UpdateConnectivityStateLocked();
}

void MLBasedPolicy::UpdateSubchannelsLocked() {
  // Create map of existing subchannels
  std::map<ServerAddress, OrphanablePtr<Subchannel>> existing_subchannels;
  for (const auto& p : subchannels_) {
    existing_subchannels.emplace(p.first, std::move(p.second));
  }
  subchannels_.clear();

  // Create new subchannels for any addresses that don't have them yet
  for (const ServerAddress& address : addresses_) {
    auto it = existing_subchannels.find(address);
    if (it != existing_subchannels.end()) {
      // Use existing subchannel
      subchannels_.emplace(address, std::move(it->second));
      existing_subchannels.erase(it);
    } else {
      // Create new subchannel
      ChannelArgs subchannel_args = GetChannelArgsForSubchannel(address);
      OrphanablePtr<Subchannel> subchannel =
          subchannel_pool()->CreateSubchannel(
              address, std::move(subchannel_args),
              /* on_connectivity_state_change= */
              [this](grpc_channel_connectivity_state state, const absl::Status&) {
                ExecCtx exec_ctx;
                work_serializer_->Run([this, state]() {
                  ExecCtx::Get()->InvalidateNow();
                  OnSubchannelConnectivityStateChangeLocked(state);
                });
              });
      if (subchannel == nullptr) {
        if (GRPC_TRACE_FLAG_ENABLED(grpc_ml_based_lb_trace)) {
          gpr_log(GPR_ERROR, "Failed to create subchannel for address %s",
                  address.ToString().c_str());
        }
        continue;
      }
      subchannels_.emplace(address, std::move(subchannel));
    }
  }

  // Shutdown any unused subchannels
  for (auto& p : existing_subchannels) {
    p.second->Orphan();
  }

  // Start connectivity watch on all subchannels
  for (auto& p : subchannels_) {
    p.second->WatchConnectivityState(
        GRPC_CHANNEL_IDLE, ExecCtx::Get()->Now() + Duration::Seconds(10),
        nullptr, nullptr);
  }
}

void MLBasedPolicy::OnSubchannelConnectivityStateChangeLocked(
    grpc_channel_connectivity_state /* state */) {
  // Update connectivity state
  UpdateConnectivityStateLocked();
}

void MLBasedPolicy::UpdateConnectivityStateLocked() {
  // Compute overall connectivity state
  grpc_channel_connectivity_state state = GRPC_CHANNEL_SHUTDOWN;
  for (const auto& p : subchannels_) {
    grpc_channel_connectivity_state subchannel_state = 
        p.second->ConnectivityState();
    if (subchannel_state == GRPC_CHANNEL_READY) {
      state = GRPC_CHANNEL_READY;
      break;
    }
    if (subchannel_state == GRPC_CHANNEL_CONNECTING &&
        state != GRPC_CHANNEL_READY) {
      state = GRPC_CHANNEL_CONNECTING;
    }
    if (subchannel_state == GRPC_CHANNEL_IDLE &&
        state != GRPC_CHANNEL_READY && state != GRPC_CHANNEL_CONNECTING) {
      state = GRPC_CHANNEL_IDLE;
    }
    if (subchannel_state == GRPC_CHANNEL_TRANSIENT_FAILURE &&
        state != GRPC_CHANNEL_READY && state != GRPC_CHANNEL_CONNECTING &&
        state != GRPC_CHANNEL_IDLE) {
      state = GRPC_CHANNEL_TRANSIENT_FAILURE;
    }
  }

  // Update connectivity state if changed
  if (state != connectivity_state_) {
    connectivity_state_ = state;
    NotifyOnConnectivityStateChange(connectivity_state_, absl::OkStatus());
  }
}

void MLBasedPolicy::ExitIdleLocked() {
  if (GRPC_TRACE_FLAG_ENABLED(grpc_ml_based_lb_trace)) {
    gpr_log(GPR_INFO, "MLBasedPolicy::ExitIdleLocked");
  }

  // Exit idle on all subchannels
  for (auto& p : subchannels_) {
    p.second->ExitIdle();
  }
}

void MLBasedPolicy::ResetLocked() {
  if (GRPC_TRACE_FLAG_ENABLED(grpc_ml_based_lb_trace)) {
    gpr_log(GPR_INFO, "MLBasedPolicy::ResetLocked");
  }

  // Reset all subchannels
  for (auto& p : subchannels_) {
    p.second->Reset();
  }

  // Reset backoff
  ResetBackoffLocked();
}

LoadBalancingPolicy::PickResult MLBasedPolicy::PickLocked(
    PickArgs args) {
  if (GRPC_TRACE_FLAG_ENABLED(grpc_ml_based_lb_trace)) {
    gpr_log(GPR_INFO, "MLBasedPolicy::PickLocked");
  }

  // Get list of ready subchannels
  std::vector<Subchannel*> ready_subchannels;
  for (auto& p : subchannels_) {
    if (p.second->ConnectivityState() == GRPC_CHANNEL_READY) {
      ready_subchannels.push_back(p.second.get());
    }
  }

  if (ready_subchannels.empty()) {
    if (GRPC_TRACE_FLAG_ENABLED(grpc_ml_based_lb_trace)) {
      gpr_log(GPR_INFO, "MLBasedPolicy::PickLocked: no ready subchannels");
    }
    return PickResult::Queue(
        backoff_state_.NextBackoffDuration().seconds(),
        [this]() {
          ExecCtx exec_ctx;
          work_serializer_->Run([this]() {
            ExecCtx::Get()->InvalidateNow();
            RefreshPicksLocked();
          });
        });
  }

  // Get subchannel performance data
  std::vector<SubchannelPerformanceData> performance_data;
  for (Subchannel* subchannel : ready_subchannels) {
    SubchannelPerformanceData data;
    data.subchannel = subchannel;
    // TODO: Collect real performance data from subchannel
    data.cpu_usage = 0.5 + (rand() % 100) / 200.0;  // 0.5-1.0
    data.memory_usage = 0.4 + (rand() % 100) / 250.0;  // 0.4-0.8
    data.disk_io_usage = 0.3 + (rand() % 100) / 333.0;  // 0.3-0.6
    data.network_latency = Duration::Milliseconds(50 + (rand() % 100));  // 50-150ms
    data.request_latency = Duration::Milliseconds(100 + (rand() % 200));  // 100-300ms
    data.request_success_rate = 0.95 + (rand() % 100) / 1000.0;  // 0.95-1.05
    performance_data.push_back(data);
  }

  // Use ML model to predict best subchannel
  Subchannel* best_subchannel = PredictBestSubchannel(performance_data);

  if (best_subchannel == nullptr) {
    if (GRPC_TRACE_FLAG_ENABLED(grpc_ml_based_lb_trace)) {
      gpr_log(GPR_INFO, "MLBasedPolicy::PickLocked: no subchannel selected by ML model");
    }
    return PickResult::Queue(
        backoff_state_.NextBackoffDuration().seconds(),
        [this]() {
          ExecCtx exec_ctx;
          work_serializer_->Run([this]() {
            ExecCtx::Get()->InvalidateNow();
            RefreshPicksLocked();
          });
        });
  }

  // Create picker
  return PickResult::Pick(
      MakeRefCounted<MLBasedPicker>(best_subchannel),
      /* on_complete= */ nullptr);
}

Subchannel* MLBasedPolicy::PredictBestSubchannel(
    const std::vector<SubchannelPerformanceData>& performance_data) {
  if (performance_data.empty()) {
    return nullptr;
  }

  // Simple ML model: weighted sum of performance metrics
  // TODO: Replace with a more sophisticated ML model
  double best_score = -1.0;
  Subchannel* best_subchannel = nullptr;

  for (const auto& data : performance_data) {
    // Calculate score (higher is better)
    double score = 0.0;
    score += (1.0 - data.cpu_usage) * 0.2;  // Lower CPU usage is better
    score += (1.0 - data.memory_usage) * 0.15;  // Lower memory usage is better
    score += (1.0 - data.disk_io_usage) * 0.1;  // Lower disk IO is better
    score += (1.0 / (data.network_latency.milliseconds() + 1)) * 0.25;  // Lower latency is better
    score += (1.0 / (data.request_latency.milliseconds() + 1)) * 0.2;  // Lower request latency is better
    score += data.request_success_rate * 0.1;  // Higher success rate is better

    if (score > best_score) {
      best_score = score;
      best_subchannel = data.subchannel;
    }
  }

  return best_subchannel;
}

void MLBasedPolicy::RefreshPicksLocked() {
  // Refresh all pending picks
  for (auto& picker : pickers_) {
    picker->Refresh();
  }
}

//
// MLBasedPicker
//

MLBasedPicker::MLBasedPicker(Subchannel* subchannel)
    : subchannel_(subchannel) {
  if (GRPC_TRACE_FLAG_ENABLED(grpc_ml_based_lb_trace)) {
    gpr_log(GPR_INFO, "MLBasedPicker created for subchannel %p", subchannel);
  }
}

MLBasedPicker::~MLBasedPicker() {
  if (GRPC_TRACE_FLAG_ENABLED(grpc_ml_based_lb_trace)) {
    gpr_log(GPR_INFO, "MLBasedPicker destroyed");
  }
}

SubchannelPicker::PickResult MLBasedPicker::Pick(SubchannelPicker::PickArgs args) {
  if (GRPC_TRACE_FLAG_ENABLED(grpc_ml_based_lb_trace)) {
    gpr_log(GPR_INFO, "MLBasedPicker::Pick");
  }

  return PickResult::AssignSubchannel(
      subchannel_,
      /* on_complete= */ nullptr);
}

void MLBasedPicker::Refresh() {
  // Nothing to do for now
}

//
// MLBasedPolicyFactory
//

absl::StatusOr<RefCountedPtr<LoadBalancingPolicy::Config>>
MLBasedPolicyFactory::ParseLoadBalancingConfig(const Json& /*json*/) const {
  return MakeRefCounted<LoadBalancingPolicy::Config>();
}

OrphanablePtr<LoadBalancingPolicy>
MLBasedPolicyFactory::CreateLoadBalancingPolicy(
    LoadBalancingPolicy::Args args) const {
  return MakeOrphanable<MLBasedPolicy>(std::move(args));
}

const char* MLBasedPolicyFactory::name() const {
  return "ml_based";
}

}  // namespace

void RegisterMlBasedLbPolicy(CoreConfiguration::Builder* builder) {
  builder->lb_policy_registry()->RegisterLoadBalancingPolicyFactory(
      std::make_unique<grpc_core::MLBasedPolicyFactory>());
}

}  // namespace grpc_core
