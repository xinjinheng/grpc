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

#include <grpc/event_engine/event_engine.h>
#include <grpc/impl/channel_arg_names.h>
#include <grpc/impl/connectivity_state.h>
#include <grpc/support/port_platform.h>
#include <inttypes.h>

#include <algorithm>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "src/core/config/core_configuration.h"
#include "src/core/lib/channel/channel_args.h"
#include "src/core/lib/debug/trace.h"
#include "src/core/lib/iomgr/exec_ctx.h"
#include "src/core/lib/iomgr/pollset_set.h"
#include "src/core/lib/transport/connectivity_state.h"
#include "src/core/load_balancing/address_filtering.h"
#include "src/core/load_balancing/child_policy_handler.h"
#include "src/core/load_balancing/delegating_helper.h"
#include "src/core/load_balancing/lb_policy.h"
#include "src/core/load_balancing/lb_policy_factory.h"
#include "src/core/load_balancing/lb_policy_registry.h"
#include "src/core/resolver/endpoint_addresses.h"
#include "src/core/util/debug_location.h"
#include "src/core/util/grpc_check.h"
#include "src/core/util/json/json.h"
#include "src/core/util/json/json_args.h"
#include "src/core/util/json/json_object_loader.h"
#include "src/core/util/orphanable.h"
#include "src/core/util/ref_counted_ptr.h"
#include "src/core/util/ref_counted_string.h"
#include "src/core/util/time.h"
#include "src/core/util/validation_errors.h"
#include "src/core/util/work_serializer.h"
#include "absl/log/log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "absl/strings/string_view.h"

namespace grpc_core {

namespace {

using ::grpc_event_engine::experimental::EventEngine;

constexpr absl::string_view kDynamicPriority = "dynamic_priority";

// How long we keep a child around for after it is no longer being used
// (either because it has been removed from the config or because we
// have switched to a higher-priority child).
constexpr Duration kChildRetentionInterval = Duration::Minutes(15);

// Default for how long we wait for a newly created child to get connected
// before starting to attempt the next priority.  Overridable via channel arg.
constexpr Duration kDefaultChildFailoverTimeout = Duration::Seconds(10);

// Default for how frequently we update the dynamic priorities based on load.
constexpr Duration kDefaultPriorityUpdateInterval = Duration::Seconds(5);

// Config for dynamic priority LB policy.
class DynamicPriorityLbConfig final : public LoadBalancingPolicy::Config {
 public:
  struct DynamicPriorityLbChild {
    RefCountedPtr<LoadBalancingPolicy::Config> config;
    bool ignore_reresolution_requests = false;
    int32_t default_priority = 0;
    // Weight for CPU usage in priority calculation
    double cpu_weight = 0.3;
    // Weight for memory usage in priority calculation
    double memory_weight = 0.2;
    // Weight for request queue length in priority calculation
    double queue_weight = 0.5;

    static const JsonLoaderInterface* JsonLoader(const JsonArgs&);
    void JsonPostLoad(const Json& json, const JsonArgs&, ValidationErrors* errors);
  };

  DynamicPriorityLbConfig() = default;

  DynamicPriorityLbConfig(const DynamicPriorityLbConfig&) = delete;
  DynamicPriorityLbConfig& operator=(const DynamicPriorityLbConfig&) = delete;

  DynamicPriorityLbConfig(DynamicPriorityLbConfig&& other) = delete;
  DynamicPriorityLbConfig& operator=(DynamicPriorityLbConfig&& other) = delete;

  absl::string_view name() const override { return kDynamicPriority; }

  const std::map<std::string, DynamicPriorityLbChild>& children() const {
    return children_;
  }
  const std::vector<std::string>& priorities() const { return priorities_; }

  static const JsonLoaderInterface* JsonLoader(const JsonArgs&);
  void JsonPostLoad(const Json& json, const JsonArgs&, ValidationErrors* errors);

 private:
  std::map<std::string, DynamicPriorityLbChild> children_;
  std::vector<std::string> priorities_;
};

// dynamic priority LB policy.
class DynamicPriorityLb final : public LoadBalancingPolicy {
 public:
  explicit DynamicPriorityLb(Args args);

  absl::string_view name() const override { return kDynamicPriority; }

  absl::Status UpdateLocked(UpdateArgs args) override;
  void ExitIdleLocked() override;
  void ResetBackoffLocked() override;
  void PickLocked(PickArgs args) override;

 private:
  // Each ChildPriority holds a ref to the DynamicPriorityLb.
  class ChildPriority final : public InternallyRefCounted<ChildPriority> {
   public:
    ChildPriority(RefCountedPtr<DynamicPriorityLb> priority_policy, std::string name);

    ~ChildPriority() override {
      priority_policy_.reset(DEBUG_LOCATION, "ChildPriority");
    }

    const std::string& name() const { return name_; }

    absl::Status UpdateLocked(RefCountedPtr<LoadBalancingPolicy::Config> config,
                              const DynamicPriorityLbConfig::DynamicPriorityLbChild& child_config);
    void ExitIdleLocked();
    void ResetBackoffLocked();
    void MaybeDeactivateLocked();
    void MaybeReactivateLocked();

    void Orphan() override;

    RefCountedPtr<SubchannelPicker> GetPicker();

    grpc_connectivity_state connectivity_state() const {
      return connectivity_state_;
    }

    const absl::Status& connectivity_status() const {
      return connectivity_status_;
    }

    bool FailoverTimerPending() const { return failover_timer_ != nullptr; }

    // Update the dynamic priority based on current load
    void UpdateDynamicPriority(double cpu_usage, double memory_usage, int queue_length);
    int32_t GetDynamicPriority() const { return dynamic_priority_; }

   private:
    class Helper final : public DelegatingChannelControlHelper {
     public:
      explicit Helper(RefCountedPtr<ChildPriority> priority)
          : priority_(std::move(priority)) {}

      ~Helper() override { priority_.reset(DEBUG_LOCATION, "Helper"); }

      void UpdateState(grpc_connectivity_state state,
                       const absl::Status& status,
                       RefCountedPtr<SubchannelPicker> picker) override;
      void RequestReresolution() override;

     private:
      ChannelControlHelper* parent_helper() const override {
        return priority_->priority_policy_->channel_control_helper();
      }

      RefCountedPtr<ChildPriority> priority_;
    };

    class DeactivationTimer final
        : public InternallyRefCounted<DeactivationTimer> {
     public:
      explicit DeactivationTimer(RefCountedPtr<ChildPriority> child_priority);

      void Orphan() override;

     private:
      void OnTimerLocked();

      RefCountedPtr<ChildPriority> child_priority_;
      std::optional<EventEngine::TaskHandle> timer_handle_;
    };

    class FailoverTimer final : public InternallyRefCounted<FailoverTimer> {
     public:
      explicit FailoverTimer(RefCountedPtr<ChildPriority> child_priority);

      void Orphan() override;

     private:
      void OnTimerLocked();

      RefCountedPtr<ChildPriority> child_priority_;
      std::optional<EventEngine::TaskHandle> timer_handle_;
    };

    // Methods for dealing with the child policy.
    OrphanablePtr<LoadBalancingPolicy> CreateChildPolicyLocked(
        const ChannelArgs& args);

    void OnConnectivityStateUpdateLocked(
        grpc_connectivity_state state, const absl::Status& status,
        RefCountedPtr<SubchannelPicker> picker);

    RefCountedPtr<DynamicPriorityLb> priority_policy_;
    const std::string name_;
    bool ignore_reresolution_requests_ = false;

    OrphanablePtr<LoadBalancingPolicy> child_policy_;

    grpc_connectivity_state connectivity_state_ = GRPC_CHANNEL_CONNECTING;
    absl::Status connectivity_status_;
    RefCountedPtr<SubchannelPicker> picker_;

    // Initialize to false, since we start the timer when the child is
    // created.  We don't want to start it again unless the child sees
    // READY or IDLE without seeing TF before seeing CONNECTING.
    bool can_start_failover_timer_ = false;

    OrphanablePtr<DeactivationTimer> deactivation_timer_;
    OrphanablePtr<FailoverTimer> failover_timer_;

    // Dynamic priority configuration
    int32_t default_priority_ = 0;
    double cpu_weight_ = 0.3;
    double memory_weight_ = 0.2;
    double queue_weight_ = 0.5;
    int32_t dynamic_priority_ = 0;
  };

  ~DynamicPriorityLb() override;

  void ShutdownLocked() override;

  // Returns the priority of the specified child name, or UINT32_MAX if
  // the child is not in the current priority list.
  uint32_t GetChildPriorityLocked(const std::string& child_name) const;

  // Deletes a child.  Called when the child's deactivation timer fires.
  void DeleteChild(ChildPriority* child);

  // Iterates through the list of priorities to choose one based on dynamic priorities.
  // - If the child for a priority doesn't exist, creates it.
  // - If a child's failover timer is pending, selects that priority
  //   while we wait for the child to attempt to connect.
  // - If the child is connected and has the highest dynamic priority, selects that priority.
  // - Otherwise, continues on to the next child.
  // Delegates to the last child if none of the children are connecting.
  // Reports TRANSIENT_FAILURE if the priority list is empty.
  //
  // This method is idempotent; it should yield the same result every
  // time as a function of the state of the children.
  void ChoosePriorityLocked();

  // Sets the specified priority as the current priority.
  // Optionally deactivates any children at lower priorities.
  // Returns the child's picker to the channel.
  void SetCurrentPriorityLocked(int32_t priority,
                                bool deactivate_lower_priorities,
                                const char* reason);

  // Updates the dynamic priorities of all children based on current load
  void UpdateDynamicPrioritiesLocked();

  // Timer to periodically update dynamic priorities
  void StartPriorityUpdateTimerLocked();
  void OnPriorityUpdateTimerLocked();

  const Duration child_failover_timeout_;
  const Duration priority_update_interval_;

  // Current channel args and config from the resolver.
  ChannelArgs args_;
  RefCountedPtr<DynamicPriorityLbConfig> config_;
  absl::StatusOr<HierarchicalAddressMap> addresses_;
  std::string resolution_note_;

  // Internal state.
  bool shutting_down_ = false;

  bool update_in_progress_ = false;

  // All children that currently exist.
  // Some of these children may be in deactivated state.
  std::map<std::string, OrphanablePtr<ChildPriority>> children_;
  // The priority that is being used.
  uint32_t current_priority_ = UINT32_MAX;

  // Timer for periodic priority updates
  std::optional<EventEngine::TaskHandle> priority_update_timer_;
};

//
// DynamicPriorityLb
//

DynamicPriorityLb::DynamicPriorityLb(Args args)
    : LoadBalancingPolicy(std::move(args)),
      child_failover_timeout_(std::max(
          Duration::Zero(),
          channel_args()
              .GetDurationFromIntMillis(GRPC_ARG_PRIORITY_FAILOVER_TIMEOUT_MS)
              .value_or(kDefaultChildFailoverTimeout))),
      priority_update_interval_(std::max(
          Duration::Zero(),
          channel_args()
              .GetDurationFromIntMillis(GRPC_ARG_DYNAMIC_PRIORITY_UPDATE_INTERVAL_MS)
              .value_or(kDefaultPriorityUpdateInterval))) {
  GRPC_TRACE_LOG(dynamic_priority_lb, INFO) << "[dynamic_priority_lb " << this << "] created";
  // Start the periodic priority update timer
  StartPriorityUpdateTimerLocked();
}

DynamicPriorityLb::~DynamicPriorityLb() {
  GRPC_TRACE_LOG(dynamic_priority_lb, INFO)
      << "[dynamic_priority_lb " << this << "] destroying dynamic priority LB policy";
}

void DynamicPriorityLb::ShutdownLocked() {
  GRPC_TRACE_LOG(dynamic_priority_lb, INFO)
      << "[dynamic_priority_lb " << this << "] shutting down";
  shutting_down_ = true;
  // Cancel the priority update timer
  if (priority_update_timer_.has_value()) {
    channel_control_helper()->GetEventEngine()->Cancel(*priority_update_timer_);
    priority_update_timer_.reset();
  }
  children_.clear();
}

void DynamicPriorityLb::ExitIdleLocked() {
  if (current_priority_ != UINT32_MAX) {
    const std::string& child_name = config_->priorities()[current_priority_];
    GRPC_TRACE_LOG(dynamic_priority_lb, INFO)
        << "[dynamic_priority_lb " << this << "] exiting IDLE for current priority "
        << current_priority_ << " child " << child_name;
    children_[child_name]->ExitIdleLocked();
  }
}

void DynamicPriorityLb::ResetBackoffLocked() {
  for (const auto& [_, child] : children_) child->ResetBackoffLocked();
}

void DynamicPriorityLb::PickLocked(PickArgs args) {
  // Check if we have a current priority selected
  if (current_priority_ == UINT32_MAX) {
    args.on_pick(GRPC_ERROR_CREATE_FROM_STATIC_STRING("dynamic priority policy has no current priority selected"));
    return;
  }
  
  // Get the current child
  const std::string& child_name = config_->priorities()[current_priority_];
  auto it = children_.find(child_name);
  if (it == children_.end() || it->second == nullptr) {
    args.on_pick(GRPC_ERROR_CREATE_FROM_STATIC_STRING("dynamic priority policy has no current child selected"));
    return;
  }
  
  // Extract load-related information from metadata
    if (args.metadata != nullptr) {
      double cpu_usage = 0.0;
      double memory_usage = 0.0;
      int queue_length = 0;
      bool update_priority = false;
      
      // Extract CPU usage
      absl::string_view cpu_usage_str;
      if (args.metadata->Lookup("lb-cpu-usage", &cpu_usage_str)) {
        cpu_usage = std::strtod(std::string(cpu_usage_str).c_str(), nullptr);
        update_priority = true;
      }
      
      // Extract memory usage
      absl::string_view memory_usage_str;
      if (args.metadata->Lookup("lb-memory-usage", &memory_usage_str)) {
        memory_usage = std::strtod(std::string(memory_usage_str).c_str(), nullptr);
        update_priority = true;
      }
      
      // Extract request queue length
      absl::string_view queue_length_str;
      if (args.metadata->Lookup("lb-queue-length", &queue_length_str)) {
        queue_length = std::stoi(std::string(queue_length_str));
        update_priority = true;
      }
      
      // Update dynamic priority only once if any load info is available
      if (update_priority) {
        it->second->UpdateDynamicPriority(cpu_usage, memory_usage, queue_length);
        // Re-choose priority to reflect the new dynamic priority
        ChoosePriorityLocked();
        // After ChoosePriorityLocked, the current priority might have changed
        // Update the child reference to the new current priority
        const std::string& new_child_name = config_->priorities()[current_priority_];
        auto new_it = children_.find(new_child_name);
        if (new_it != children_.end() && new_it->second != nullptr) {
          it = new_it;
        }
      }
    }
    
    // Delegate the pick to the current child's picker
    it->second->GetPicker()->Pick(args);
}

absl::Status DynamicPriorityLb::UpdateLocked(UpdateArgs args) {
  GRPC_TRACE_LOG(dynamic_priority_lb, INFO)
      << "[dynamic_priority_lb " << this << "] received update";
  // Update config.
  config_ = args.config.TakeAsSubclass<DynamicPriorityLbConfig>();
  // Update args.
  args_ = std::move(args.args);
  // Update addresses.
  addresses_ = MakeHierarchicalAddressMap(args.addresses);
  resolution_note_ = std::move(args.resolution_note);
  // Check all existing children against the new config.
  update_in_progress_ = true;
  std::vector<std::string> errors;
  for (const auto& [child_name, child] : children_) {
    auto config_it = config_->children().find(child_name);
    if (config_it == config_->children().end()) {
      // Existing child not found in new config.  Deactivate it.
      child->MaybeDeactivateLocked();
    } else {
      // Existing child found in new config.  Update it.
      absl::Status status = child->UpdateLocked(config_it->second.config, config_it->second);
      if (!status.ok()) {
        errors.emplace_back(
            absl::StrCat("child ", child_name, ": ", status.ToString()));
      }
    }
  }
  update_in_progress_ = false;
  // Try to get connected.
  ChoosePriorityLocked();
  // Return status.
  if (!errors.empty()) {
    return absl::UnavailableError(absl::StrCat(
        "errors from children: [", absl::StrJoin(errors, "; "), "]"));
  }
  return absl::OkStatus();
}

uint32_t DynamicPriorityLb::GetChildPriorityLocked(
    const std::string& child_name) const {
  for (uint32_t priority = 0; priority < config_->priorities().size();
       ++priority) {
    if (config_->priorities()[priority] == child_name) return priority;
  }
  return UINT32_MAX;
}

void DynamicPriorityLb::DeleteChild(ChildPriority* child) {
  children_.erase(child->name());
}

void DynamicPriorityLb::ChoosePriorityLocked() {
  // If priority list is empty, report TF.
  if (config_->priorities().empty()) {
    absl::Status status = absl::UnavailableError("dynamic priority policy has empty priority list");
    channel_control_helper()->UpdateState(
        GRPC_CHANNEL_TRANSIENT_FAILURE, status,
        MakeRefCounted<TransientFailurePicker>(status));
    return;
  }
  
  // Update dynamic priorities based on current load
  UpdateDynamicPrioritiesLocked();
  
  // Iterate through children to find the one with the highest dynamic priority
  // that is also ready or idle
  std::vector<std::pair<int32_t, uint32_t>> sorted_priorities;
  for (uint32_t priority = 0; priority < config_->priorities().size(); ++priority) {
    const std::string& child_name = config_->priorities()[priority];
    auto& child = children_[child_name];
    // Create child if needed.
    if (child == nullptr) {
      child = MakeOrphanable<ChildPriority>(
          RefAsSubclass<DynamicPriorityLb>(DEBUG_LOCATION, "ChildPriority"),
          child_name);
      auto child_config = config_->children().find(child_name);
      GRPC_DCHECK(child_config != config_->children().end());
      // If the child policy returns a non-OK status, request re-resolution.
      absl::Status status = child->UpdateLocked(
          child_config->second.config, child_config->second);
      if (!status.ok()) channel_control_helper()->RequestReresolution();
    } else {
      // The child already exists.  Reactivate if needed.
      child->MaybeReactivateLocked();
    }
    // Collect priority information
    int32_t dynamic_priority = child->GetDynamicPriority();
    sorted_priorities.emplace_back(dynamic_priority, priority);
  }
  
  // Sort by dynamic priority descending
  std::sort(sorted_priorities.begin(), sorted_priorities.end(),
            [](const auto& a, const auto& b) {
              return a.first > b.first;
            });
  
  // Find the highest priority child that is ready, idle, or has a pending failover timer
  for (const auto& [dynamic_priority, priority] : sorted_priorities) {
    const std::string& child_name = config_->priorities()[priority];
    auto& child = children_[child_name];
    GRPC_DCHECK(child != nullptr);
    
    // Select this child if it is in states READY or IDLE.
    if (child->connectivity_state() == GRPC_CHANNEL_READY ||
        child->connectivity_state() == GRPC_CHANNEL_IDLE) {
      SetCurrentPriorityLocked(
          priority, /*deactivate_lower_priorities=*/true,
          absl::StrCat("READY/IDLE with dynamic priority ", dynamic_priority).c_str());
      return;
    }
    // Select this child if its failover timer is pending.
    if (child->FailoverTimerPending()) {
      SetCurrentPriorityLocked(priority, /*deactivate_lower_priorities=*/false,
                               absl::StrCat("failover timer pending with dynamic priority ", dynamic_priority).c_str());
      return;
    }
  }
  
  // If we didn't find any priority to try, pick the first one in state
  // CONNECTING.
  GRPC_TRACE_LOG(dynamic_priority_lb, INFO)
      << "[dynamic_priority_lb " << this
      << "] no priority reachable, checking for CONNECTING priority to delegate to";
  for (const auto& [dynamic_priority, priority] : sorted_priorities) {
    const std::string& child_name = config_->priorities()[priority];
    auto& child = children_[child_name];
    GRPC_DCHECK(child != nullptr);
    if (child->connectivity_state() == GRPC_CHANNEL_CONNECTING) {
      SetCurrentPriorityLocked(priority, /*deactivate_lower_priorities=*/false,
                               absl::StrCat("CONNECTING with dynamic priority ", dynamic_priority).c_str());
      return;
    }
  }
  
  // Did not find any child in CONNECTING, delegate to the highest priority one
  SetCurrentPriorityLocked(sorted_priorities[0].second, /*deactivate_lower_priorities=*/false,
                           absl::StrCat("no usable children, using highest dynamic priority ", sorted_priorities[0].first).c_str());
}

void DynamicPriorityLb::SetCurrentPriorityLocked(int32_t priority,
                                                 bool deactivate_lower_priorities,
                                                 const char* reason) {
  GRPC_TRACE_LOG(dynamic_priority_lb, INFO)
      << "[dynamic_priority_lb " << this << "] selecting priority " << priority
      << ", child " << config_->priorities()[priority] << " (" << reason
      << ", deactivate_lower_priorities=" << deactivate_lower_priorities << ")";
  current_priority_ = priority;
  if (deactivate_lower_priorities) {
    // For dynamic priority, we deactivate children with lower dynamic priority
    // rather than just lower index
    for (uint32_t p = 0; p < config_->priorities().size(); ++p) {
      if (p == static_cast<uint32_t>(priority)) continue;
      const std::string& child_name = config_->priorities()[p];
      auto it = children_.find(child_name);
      if (it != children_.end()) {
        auto& current_child = children_[config_->priorities()[priority]];
        if (it->second->GetDynamicPriority() < current_child->GetDynamicPriority()) {
          it->second->MaybeDeactivateLocked();
        }
      }
    }
  }
  auto& child = children_[config_->priorities()[priority]];
  GRPC_CHECK(child != nullptr);
  channel_control_helper()->UpdateState(child->connectivity_state(),
                                        child->connectivity_status(),
                                        child->GetPicker());
}

void DynamicPriorityLb::UpdateDynamicPrioritiesLocked() {
  // TODO: Implement real load monitoring
  // For now, we just simulate some load values
  for (auto& [child_name, child] : children_) {
    // Simulate load: random values between 0-100 for CPU and memory, 0-1000 for queue length
    double cpu_usage = rand() % 100;
    double memory_usage = rand() % 100;
    int queue_length = rand() % 1000;
    child->UpdateDynamicPriority(cpu_usage, memory_usage, queue_length);
  }
}

void DynamicPriorityLb::StartPriorityUpdateTimerLocked() {
  if (shutting_down_) return;
  priority_update_timer_ = 
      channel_control_helper()->GetEventEngine()->RunAfter(
          priority_update_interval_,
          [self = Ref(DEBUG_LOCATION, "Timer")]() mutable {
            ExecCtx exec_ctx;
            auto self_ptr = self.get();
            self_ptr->work_serializer()->Run(
                [self = std::move(self)]() { self->OnPriorityUpdateTimerLocked(); });
          });
}

void DynamicPriorityLb::OnPriorityUpdateTimerLocked() {
  if (shutting_down_ || !priority_update_timer_.has_value()) return;
  priority_update_timer_.reset();
  // Update priorities and choose the best one
  ChoosePriorityLocked();
  // Restart the timer
  StartPriorityUpdateTimerLocked();
}

//
// DynamicPriorityLb::ChildPriority
//

DynamicPriorityLb::ChildPriority::ChildPriority(
    RefCountedPtr<DynamicPriorityLb> priority_policy, std::string name)
    : priority_policy_(std::move(priority_policy)), name_(std::move(name)) {
  GRPC_TRACE_LOG(dynamic_priority_lb, INFO)
      << "[dynamic_priority_lb " << priority_policy_.get() << "] creating child "
      << name_ << " (" << this << ")";
  // Start the failover timer.
  failover_timer_ = MakeOrphanable<FailoverTimer>(Ref());
}

void DynamicPriorityLb::ChildPriority::Orphan() {
  GRPC_TRACE_LOG(dynamic_priority_lb, INFO)
      << "[dynamic_priority_lb " << priority_policy_.get() << "] child " << name_
      << " (" << this << "): orphaned";
  failover_timer_.reset();
  deactivation_timer_.reset();
  // Remove the child policy's interested_parties pollset_set from the
  // xDS policy.
  grpc_pollset_set_del_pollset_set(child_policy_->interested_parties(),
                                   priority_policy_->interested_parties());
  child_policy_.reset();
  // Drop our ref to the child's picker, in case it's holding a ref to
  // the child.
  picker_.reset();
  Unref(DEBUG_LOCATION, "ChildPriority+Orphan");
}

RefCountedPtr<LoadBalancingPolicy::SubchannelPicker>
DynamicPriorityLb::ChildPriority::GetPicker() {
  if (picker_ == nullptr) {
    return MakeRefCounted<QueuePicker>(
        priority_policy_->Ref(DEBUG_LOCATION, "QueuePicker"));
  }
  return picker_;
}

absl::Status DynamicPriorityLb::ChildPriority::UpdateLocked(
    RefCountedPtr<LoadBalancingPolicy::Config> config,
    const DynamicPriorityLbConfig::DynamicPriorityLbChild& child_config) {
  if (priority_policy_->shutting_down_) return absl::OkStatus();
  GRPC_TRACE_LOG(dynamic_priority_lb, INFO)
      << "[dynamic_priority_lb " << priority_policy_.get() << "] child " << name_
      << " (" << this << "): start update";
  ignore_reresolution_requests_ = child_config.ignore_reresolution_requests;
  default_priority_ = child_config.default_priority;
  cpu_weight_ = child_config.cpu_weight;
  memory_weight_ = child_config.memory_weight;
  queue_weight_ = child_config.queue_weight;
  dynamic_priority_ = default_priority_;
  // Create policy if needed.
  if (child_policy_ == nullptr) {
    child_policy_ = CreateChildPolicyLocked(priority_policy_->args_);
  }
  // Construct update args.
  UpdateArgs update_args;
  update_args.config = std::move(config);
  if (priority_policy_->addresses_.ok()) {
    auto it = priority_policy_->addresses_->find(name_);
    if (it == priority_policy_->addresses_->end()) {
      update_args.addresses = std::make_shared<EndpointAddressesListIterator>(
          EndpointAddressesList());
    } else {
      update_args.addresses = it->second;
    }
  } else {
    update_args.addresses = priority_policy_->addresses_.status();
  }
  update_args.resolution_note = priority_policy_->resolution_note_;
  update_args.args = priority_policy_->args_;
  // Update the policy.
  GRPC_TRACE_LOG(dynamic_priority_lb, INFO)
      << "[dynamic_priority_lb " << priority_policy_.get() << "] child " << name_
      << " (" << this << "): updating child policy handler "
      << child_policy_.get();
  return child_policy_->UpdateLocked(std::move(update_args));
}

OrphanablePtr<LoadBalancingPolicy>
DynamicPriorityLb::ChildPriority::CreateChildPolicyLocked(const ChannelArgs& args) {
  LoadBalancingPolicy::Args lb_policy_args;
  lb_policy_args.work_serializer = priority_policy_->work_serializer();
  lb_policy_args.args = args;
  lb_policy_args.channel_control_helper = 
      std::make_unique<Helper>(this->Ref(DEBUG_LOCATION, "Helper"));
  OrphanablePtr<LoadBalancingPolicy> lb_policy = 
      MakeOrphanable<ChildPolicyHandler>(std::move(lb_policy_args),
                                         &dynamic_priority_lb_trace);
  GRPC_TRACE_LOG(dynamic_priority_lb, INFO)
      << "[dynamic_priority_lb " << priority_policy_.get() << "] child " << name_
      << " (" << this << "): created new child policy handler "
      << lb_policy.get();
  // Add the parent's interested_parties pollset_set to that of the newly
  // created child policy. This will make the child policy progress upon
  // activity on the parent LB, which in turn is tied to the application's call.
  grpc_pollset_set_add_pollset_set(lb_policy->interested_parties(),
                                   priority_policy_->interested_parties());
  return lb_policy;
}

void DynamicPriorityLb::ChildPriority::ExitIdleLocked() {
  child_policy_->ExitIdleLocked();
}

void DynamicPriorityLb::ChildPriority::ResetBackoffLocked() {
  child_policy_->ResetBackoffLocked();
}

void DynamicPriorityLb::ChildPriority::OnConnectivityStateUpdateLocked(
    grpc_connectivity_state state, const absl::Status& status,
    RefCountedPtr<SubchannelPicker> picker) {
  GRPC_TRACE_LOG(dynamic_priority_lb, INFO)
      << "[dynamic_priority_lb " << priority_policy_.get() << "] child " << name_
      << " (" << this << "): state update: " << ConnectivityStateName(state)
      << " (" << status << ") picker " << picker.get();
  // Store the state and picker.
  connectivity_state_ = state;
  connectivity_status_ = status;
  picker_ = std::move(picker);
  // If we transition to state CONNECTING and we've seen READY or IDLE
  // more recently than TRANSIENT_FAILURE, start failover timer if not
  // already pending.  In any other state, cancel the timer.
  if (state == GRPC_CHANNEL_CONNECTING) {
    if (can_start_failover_timer_ && failover_timer_ == nullptr) {
      // Can't start timer again until after we see READY or IDLE.
      can_start_failover_timer_ = false;
      failover_timer_ = MakeOrphanable<FailoverTimer>(Ref());
    }
  } else if (state == GRPC_CHANNEL_READY || state == GRPC_CHANNEL_IDLE) {
    // Can start the timer again the next time we see CONNECTING.
    can_start_failover_timer_ = true;
    failover_timer_.reset();
  } else if (state == GRPC_CHANNEL_TRANSIENT_FAILURE) {
    // Can't start timer again until after we see READY or IDLE.
    can_start_failover_timer_ = false;
    failover_timer_.reset();
  }
  // Call the LB policy's ChoosePriorityLocked() to choose a priority to
  // use based on the updated state of this child.
  //
  // Note that if we're in the process of propagating an update from our
  // parent to our children, we skip this, because we don't want to
  // choose a new priority based on inconsistent state.  Instead, the
  // policy will choose a new priority once the update has been seen by
  // all children.
  if (!priority_policy_->update_in_progress_) {
    priority_policy_->ChoosePriorityLocked();
  }
}

void DynamicPriorityLb::ChildPriority::MaybeDeactivateLocked() {
  if (deactivation_timer_ == nullptr) {
    deactivation_timer_ = MakeOrphanable<DeactivationTimer>(Ref());
  }
}

void DynamicPriorityLb::ChildPriority::MaybeReactivateLocked() {
  deactivation_timer_.reset();
}

void DynamicPriorityLb::ChildPriority::UpdateDynamicPriority(double cpu_usage, double memory_usage, int queue_length) {
  // Calculate dynamic priority based on load factors
  // Lower load = higher priority
  double normalized_cpu = 1.0 - (cpu_usage / 100.0);
  double normalized_memory = 1.0 - (memory_usage / 100.0);
  double normalized_queue = 1.0 - (std::min(queue_length, 1000) / 1000.0);
  
  double priority_score = (normalized_cpu * cpu_weight_) + 
                         (normalized_memory * memory_weight_) + 
                         (normalized_queue * queue_weight_);
  
  // Convert score to integer priority (0-100)
  dynamic_priority_ = static_cast<int32_t>(priority_score * 100);
  
  GRPC_TRACE_LOG(dynamic_priority_lb, INFO)
      << "[dynamic_priority_lb " << priority_policy_.get() << "] child " << name_
      << " dynamic priority updated: " << dynamic_priority_ << 
      " (cpu: " << cpu_usage << "%, mem: " << memory_usage << "%, queue: " << queue_length << ")";
}

//
// DynamicPriorityLb::ChildPriority::Helper
//

void DynamicPriorityLb::ChildPriority::Helper::UpdateState(
    grpc_connectivity_state state, const absl::Status& status,
    RefCountedPtr<SubchannelPicker> picker) {
  if (priority_->priority_policy_->shutting_down_) return;
  // Notify the priority.
  priority_->OnConnectivityStateUpdateLocked(state, status, std::move(picker));
}

void DynamicPriorityLb::ChildPriority::Helper::RequestReresolution() {
  if (priority_->priority_policy_->shutting_down_) return;
  if (priority_->ignore_reresolution_requests_) {
    return;
  }
  priority_->priority_policy_->channel_control_helper()->RequestReresolution();
}

//
// DynamicPriorityLb::ChildPriority::DeactivationTimer
//

DynamicPriorityLb::ChildPriority::DeactivationTimer::DeactivationTimer(
    RefCountedPtr<DynamicPriorityLb::ChildPriority> child_priority)
    : child_priority_(std::move(child_priority)) {
  GRPC_TRACE_LOG(dynamic_priority_lb, INFO)
      << "[dynamic_priority_lb " << child_priority_->priority_policy_.get()
      << "] child " << child_priority_->name_ << " (" << child_priority_.get()
      << "): deactivating -- will remove in "
      << kChildRetentionInterval.millis() << "ms";
  timer_handle_ = 
      child_priority_->priority_policy_->channel_control_helper()
          ->GetEventEngine()
          ->RunAfter(kChildRetentionInterval, [self = Ref(DEBUG_LOCATION,
                                                          "Timer")]() mutable {
            ExecCtx exec_ctx;
            auto self_ptr = self.get();
            self_ptr->child_priority_->priority_policy_->work_serializer()->Run(
                [self = std::move(self)]() { self->OnTimerLocked(); });
          });
}

void DynamicPriorityLb::ChildPriority::DeactivationTimer::Orphan() {
  if (timer_handle_.has_value()) {
    GRPC_TRACE_LOG(dynamic_priority_lb, INFO)
        << "[dynamic_priority_lb " << child_priority_->priority_policy_.get()
        << "] child " << child_priority_->name_ << " (" << child_priority_.get()
        << "): reactivating";
    child_priority_->priority_policy_->channel_control_helper()
        ->GetEventEngine()
        ->Cancel(*timer_handle_);
    timer_handle_.reset();
  }
  Unref();
}

void DynamicPriorityLb::ChildPriority::DeactivationTimer::OnTimerLocked() {
  if (timer_handle_.has_value()) {
    timer_handle_.reset();
    GRPC_TRACE_LOG(dynamic_priority_lb, INFO)
        << "[dynamic_priority_lb " << child_priority_->priority_policy_.get()
        << "] child " << child_priority_->name_ << " (" << child_priority_.get()
        << "): deactivation timer fired, deleting child";
    child_priority_->priority_policy_->DeleteChild(child_priority_.get());
  }
}

//
// DynamicPriorityLb::ChildPriority::FailoverTimer
//

DynamicPriorityLb::ChildPriority::FailoverTimer::FailoverTimer(
    RefCountedPtr<DynamicPriorityLb::ChildPriority> child_priority)
    : child_priority_(std::move(child_priority)) {
  GRPC_TRACE_LOG(dynamic_priority_lb, INFO)
      << "[dynamic_priority_lb " << child_priority_->priority_policy_.get()
      << "] child " << child_priority_->name_ << " (" << child_priority_.get()
      << "): starting failover timer for "
      << child_priority_->priority_policy_->child_failover_timeout_.millis()
      << "ms";
  timer_handle_ = 
      child_priority_->priority_policy_->channel_control_helper()
          ->GetEventEngine()
          ->RunAfter(
              child_priority_->priority_policy_->child_failover_timeout_,
              [self = Ref(DEBUG_LOCATION, "Timer")]() mutable {
                ExecCtx exec_ctx;
                auto self_ptr = self.get();
                self_ptr->child_priority_->priority_policy_->work_serializer()
                    ->Run(
                        [self = std::move(self)]() { self->OnTimerLocked(); });
              });
}

void DynamicPriorityLb::ChildPriority::FailoverTimer::Orphan() {
  if (timer_handle_.has_value()) {
    GRPC_TRACE_LOG(dynamic_priority_lb, INFO)
        << "[dynamic_priority_lb " << child_priority_->priority_policy_.get()
        << "] child " << child_priority_->name_ << " (" << child_priority_.get()
        << "): cancelling failover timer";
    child_priority_->priority_policy_->channel_control_helper()
        ->GetEventEngine()
        ->Cancel(*timer_handle_);
    timer_handle_.reset();
  }
  Unref();
}

void DynamicPriorityLb::ChildPriority::FailoverTimer::OnTimerLocked() {
  if (timer_handle_.has_value()) {
    timer_handle_.reset();
    GRPC_TRACE_LOG(dynamic_priority_lb, INFO)
        << "[dynamic_priority_lb " << child_priority_->priority_policy_.get()
        << "] child " << child_priority_->name_ << " (" << child_priority_.get()
        << "): failover timer fired, reporting TRANSIENT_FAILURE";
    child_priority_->failover_timer_.reset();
    // Call the LB policy's ChoosePriorityLocked() to choose a priority to
    // use based on the updated state of this child.
    child_priority_->priority_policy_->ChoosePriorityLocked();
  }
}

//
// factory
//

const JsonLoaderInterface* DynamicPriorityLbConfig::DynamicPriorityLbChild::JsonLoader(
    const JsonArgs&) {
  static const auto* loader = 
      JsonObjectLoader<DynamicPriorityLbChild>()
          // Note: The "config" field requires custom parsing, so it's
          // handled in JsonPostLoad() instead of here.
          .OptionalField("ignore_reresolution_requests",
                         &DynamicPriorityLbChild::ignore_reresolution_requests)
          .OptionalField("default_priority",
                         &DynamicPriorityLbChild::default_priority)
          .OptionalField("cpu_weight",
                         &DynamicPriorityLbChild::cpu_weight)
          .OptionalField("memory_weight",
                         &DynamicPriorityLbChild::memory_weight)
          .OptionalField("queue_weight",
                         &DynamicPriorityLbChild::queue_weight)
          .Finish();
  return loader;
}

void DynamicPriorityLbConfig::DynamicPriorityLbChild::JsonPostLoad(const Json& json,
                                                                  const JsonArgs&,
                                                                  ValidationErrors* errors) {
  ValidationErrors::ScopedField field(errors, ".config");
  auto it = json.object().find("config");
  if (it == json.object().end()) {
    errors->AddError("field not present");
    return;
  }
  auto lb_config = 
      CoreConfiguration::Get().lb_policy_registry().ParseLoadBalancingConfig(
          it->second);
  if (!lb_config.ok()) {
    errors->AddError(lb_config.status().message());
    return;
  }
  config = std::move(*lb_config);
}

const JsonLoaderInterface* DynamicPriorityLbConfig::JsonLoader(const JsonArgs&) {
  static const auto* loader = 
      JsonObjectLoader<DynamicPriorityLbConfig>()
          .Field("children", &DynamicPriorityLbConfig::children_)
          .Field("priorities", &DynamicPriorityLbConfig::priorities_)
          .Finish();
  return loader;
}

void DynamicPriorityLbConfig::JsonPostLoad(const Json& /*json*/, const JsonArgs&,
                                           ValidationErrors* errors) {
  std::set<std::string> unknown_priorities;
  for (const std::string& priority : priorities_) {
    if (children_.find(priority) == children_.end()) {
      unknown_priorities.insert(priority);
    }
  }
  if (!unknown_priorities.empty()) {
    errors->AddError(absl::StrCat("unknown priorit(ies): [",
                                  absl::StrJoin(unknown_priorities, ", "),
                                  "]"));
  }
}

class DynamicPriorityLbFactory final : public LoadBalancingPolicyFactory {
 public:
  OrphanablePtr<LoadBalancingPolicy> CreateLoadBalancingPolicy(
      LoadBalancingPolicy::Args args) const override {
    return MakeOrphanable<DynamicPriorityLb>(std::move(args));
  }

  absl::string_view name() const override { return kDynamicPriority; }

  absl::StatusOr<RefCountedPtr<LoadBalancingPolicy::Config>>
  ParseLoadBalancingConfig(const Json& json) const override {
    return LoadFromJson<RefCountedPtr<DynamicPriorityLbConfig>>(
        json, JsonArgs(), "errors validating dynamic priority LB policy config");
  }
};

}  // namespace

void RegisterDynamicPriorityLbPolicy(CoreConfiguration::Builder* builder) {
  builder->lb_policy_registry()->RegisterLoadBalancingPolicyFactory(
      std::make_unique<DynamicPriorityLbFactory>());
}

}  // namespace grpc_core
