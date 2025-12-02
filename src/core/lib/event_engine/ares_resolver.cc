// Copyright 2023 The gRPC Authors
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
#include "src/core/lib/event_engine/ares_resolver.h"

#include <grpc/support/port_platform.h>

#include <cstddef>
#include <string>
#include <vector>

#include "src/core/lib/iomgr/port.h"

// IWYU pragma: no_include <ares_version.h>
// IWYU pragma: no_include <arpa/inet.h>
// IWYU pragma: no_include <arpa/nameser.h>
// IWYU pragma: no_include <inttypes.h>
// IWYU pragma: no_include <netdb.h>
// IWYU pragma: no_include <netinet/in.h>
// IWYU pragma: no_include <stdlib.h>
// IWYU pragma: no_include <sys/socket.h>
// IWYU pragma: no_include <ratio>

#if GRPC_ARES == 1

#include <address_sorting/address_sorting.h>
#include <ares.h>

#if ARES_VERSION >= 0x011200
// c-ares 1.18.0 or later starts to provide ares_nameser.h as a public header.
#include <ares_nameser.h>
#else
#include "src/core/lib/event_engine/nameser.h"  // IWYU pragma: keep
#endif

#include <grpc/event_engine/event_engine.h>
#include <string.h>

#include <algorithm>
#include <chrono>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

#include "src/core/config/config_vars.h"
#include "src/core/lib/address_utils/parse_address.h"
#include "src/core/lib/address_utils/sockaddr_utils.h"
#include "src/core/lib/debug/trace.h"
#include "src/core/lib/event_engine/grpc_polled_fd.h"
#include "src/core/lib/event_engine/time_util.h"
#include "src/core/lib/iomgr/resolved_address.h"
#include "src/core/util/debug_location.h"
#include "src/core/util/grpc_check.h"
#include "src/core/util/host_port.h"
#include "src/core/util/orphanable.h"
#include "src/core/util/ref_counted_ptr.h"
#include "absl/functional/any_invocable.h"
#include "absl/log/log.h"
#include "absl/strings/match.h"
#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include "absl/strings/substitute.h"
#include "absl/time/time.h"
#ifdef GRPC_POSIX_SOCKET_ARES_EV_DRIVER
#include "src/core/lib/event_engine/posix_engine/tcp_socket_utils.h"
#endif

namespace grpc_event_engine::experimental {

namespace {

// A hard limit on the number of records (A/AAAA or SRV) we may get from a
// single response. This is to be defensive to prevent a bad DNS response from
// OOMing the process.
constexpr int kMaxRecordSize = 65536;

// 辅助函数：空指针检查
#define GRPC_ARES_CHECK_PTR(ptr, msg) \
  do { \
    if (ptr == nullptr) { \
      LOG(ERROR) << msg; \
      return; \
    } \
  } while (false)

// 辅助函数：安全执行ares_process_fd并处理错误
bool SafeAresProcessFD(ares_channel channel, ares_socket_t read_fd, ares_socket_t write_fd) {
  if (channel == nullptr) {
    LOG(ERROR) << "ares_process_fd called with null channel";
    return false;
  }
  int result = ares_process_fd(channel, read_fd, write_fd);
  if (result != ARES_SUCCESS) {
    LOG(ERROR) << absl::StrFormat("ares_process_fd failed with error: %d", result);
    return false;
  }
  return true;
}

// 辅助函数：带超时的ares_process_fd执行
bool TimedAresProcessFD(ares_channel channel, ares_socket_t read_fd, ares_socket_t write_fd, absl::Duration timeout) {
  if (channel == nullptr) {
    LOG(ERROR) << "TimedAresProcessFD called with null channel";
    return false;
  }
  // 使用absl时间戳实现超时控制
  absl::Time start_time = absl::Now();
  int result = ares_process_fd(channel, read_fd, write_fd);
  absl::Duration elapsed = absl::Now() - start_time;
  if (elapsed > timeout) {
    LOG(WARNING) << absl::StrFormat("ares_process_fd took too long: %.2fms", absl::ToDoubleMilliseconds(elapsed));
  }
  if (result != ARES_SUCCESS) {
    LOG(ERROR) << absl::StrFormat("TimedAresProcessFD failed with error: %d", result);
    return false;
  }
  return true;
}

absl::Status AresStatusToAbslStatus(int status, absl::string_view error_msg) {
  switch (status) {
    case ARES_ECANCELLED:
      return absl::CancelledError(error_msg);
    case ARES_ENOTIMP:
      return absl::UnimplementedError(error_msg);
    case ARES_ENOTFOUND:
      return absl::NotFoundError(error_msg);
    case ARES_ECONNREFUSED:
      return absl::UnavailableError(error_msg);
    default:
      return absl::UnknownError(error_msg);
  }
}

// An alternative here could be to use ares_timeout to try to be more
// accurate, but that would require using "struct timeval"'s, which just
// makes things a bit more complicated. So just poll every second, as
// suggested by the c-ares code comments.
constexpr EventEngine::Duration kAresBackupPollAlarmDuration =
    std::chrono::seconds(1);

bool AresIsIpv6LoopbackAvailable() {
#ifdef GRPC_POSIX_SOCKET_ARES_EV_DRIVER
  return IsIpv6LoopbackAvailable();
#elif defined(GRPC_WINDOWS_SOCKET_ARES_EV_DRIVER)
  // TODO(yijiem): implement this for Windows
  return true;
#else
#error "Unsupported platform"
#endif
}

absl::Status SetRequestDNSServer(absl::string_view dns_server,
                                 ares_channel* channel) {
  if (channel == nullptr) {
    LOG(ERROR) << "SetRequestDNSServer called with null channel pointer";
    return absl::InvalidArgumentError("channel pointer cannot be null");
  }
  if (*channel == nullptr) {
    LOG(ERROR) << "SetRequestDNSServer called with null ares_channel";
    return absl::InvalidArgumentError("ares_channel cannot be null");
  }
  if (dns_server.empty()) {
    LOG(ERROR) << "SetRequestDNSServer called with empty dns_server";
    return absl::InvalidArgumentError("dns_server cannot be empty");
  }
  GRPC_TRACE_LOG(cares_resolver, INFO)
      << "(EventEngine c-ares resolver) Using DNS server " << dns_server;
  grpc_resolved_address addr;
  struct ares_addr_port_node dns_server_addr = {};
  bool parsed = false;
  if (grpc_parse_ipv4_hostport(dns_server, &addr, /*log_errors=*/false)) {
    dns_server_addr.family = AF_INET;
    struct sockaddr_in* in = reinterpret_cast<struct sockaddr_in*>(addr.addr);
    memcpy(&dns_server_addr.addr.addr4, &in->sin_addr, sizeof(struct in_addr));
    dns_server_addr.tcp_port = grpc_sockaddr_get_port(&addr);
    dns_server_addr.udp_port = grpc_sockaddr_get_port(&addr);
    parsed = true;
  } else if (grpc_parse_ipv6_hostport(dns_server, &addr,
                                      /*log_errors=*/false)) {
    dns_server_addr.family = AF_INET6;
    struct sockaddr_in6* in6 =
        reinterpret_cast<struct sockaddr_in6*>(addr.addr);
    memcpy(&dns_server_addr.addr.addr6, &in6->sin6_addr,
           sizeof(struct in6_addr));
    dns_server_addr.tcp_port = grpc_sockaddr_get_port(&addr);
    dns_server_addr.udp_port = grpc_sockaddr_get_port(&addr);
    parsed = true;
  }
  if (!parsed) {
    LOG(ERROR) << "Failed to parse DNS server address: " << dns_server;
    return absl::InvalidArgumentError(
        absl::StrCat("Cannot parse authority: ", dns_server));
  }
  // 验证端口有效性
  if (dns_server_addr.tcp_port <= 0 || dns_server_addr.tcp_port > 65535) {
    LOG(ERROR) << "Invalid TCP port in DNS server address: " << dns_server;
    return absl::InvalidArgumentError(
        absl::StrCat("Invalid TCP port in DNS server address: ", dns_server));
  }
  if (dns_server_addr.udp_port <= 0 || dns_server_addr.udp_port > 65535) {
    LOG(ERROR) << "Invalid UDP port in DNS server address: " << dns_server;
    return absl::InvalidArgumentError(
        absl::StrCat("Invalid UDP port in DNS server address: ", dns_server));
  }
  int status = ares_set_servers_ports(*channel, &dns_server_addr);
  if (status != ARES_SUCCESS) {
    LOG(ERROR) << "ares_set_servers_ports failed for DNS server: " << dns_server 
               << ", status: " << status << ", error: " << ares_strerror(status);
    return AresStatusToAbslStatus(
        status, 
        absl::StrCat("Failed to set DNS server: ", dns_server, ": ", ares_strerror(status)));
  }
  return absl::OkStatus();
}

std::vector<EventEngine::ResolvedAddress> SortAddresses(
    const std::vector<EventEngine::ResolvedAddress>& addresses) {
  if (addresses.empty()) {
    return {};
  }
  address_sorting_sortable* sortables = static_cast<address_sorting_sortable*>(
      gpr_zalloc(sizeof(address_sorting_sortable) * addresses.size()));
  if (sortables == nullptr) {
    LOG(ERROR) << "Failed to allocate memory for address sorting, size: " << addresses.size();
    return addresses; // 返回原始地址，不进行排序
  }
  for (size_t i = 0; i < addresses.size(); i++) {
    sortables[i].user_data =
        const_cast<EventEngine::ResolvedAddress*>(&addresses[i]);
    memcpy(&sortables[i].dest_addr.addr, addresses[i].address(),
           addresses[i].size());
    sortables[i].dest_addr.len = addresses[i].size();
  }
  address_sorting_rfc_6724_sort(sortables, addresses.size());
  std::vector<EventEngine::ResolvedAddress> sorted_addresses;
  try {
    sorted_addresses.reserve(addresses.size());
    for (size_t i = 0; i < addresses.size(); ++i) {
      sorted_addresses.emplace_back(
          *static_cast<EventEngine::ResolvedAddress*>(sortables[i].user_data));
    }
  } catch (const std::bad_alloc& e) {
    LOG(ERROR) << "Failed to allocate memory for sorted addresses: " << e.what();
    gpr_free(sortables);
    return addresses; // 返回原始地址
  }
  gpr_free(sortables);
  return sorted_addresses;
}

struct QueryArg {
  QueryArg(AresResolver* ar, int id, absl::string_view name)
      : ares_resolver(ar), callback_map_id(id), query_name(name) {}
  AresResolver* ares_resolver;
  int callback_map_id;
  std::string query_name;
};

struct HostnameQueryArg : public QueryArg {
  HostnameQueryArg(AresResolver* ar, int id, absl::string_view name, int p)
      : QueryArg(ar, id, name), port(p) {}
  int port;
  int pending_requests;
  absl::Status error_status;
  std::vector<EventEngine::ResolvedAddress> result;
};

absl::Status InitAresChannel(absl::string_view dns_server,
                             GrpcPolledFdFactory& polled_fd_factory,
                             ares_channel* channel) {
  if (channel == nullptr) {
    LOG(ERROR) << "InitAresChannel called with null channel pointer";
    return absl::InvalidArgumentError("channel pointer cannot be null");
  }
  *channel = nullptr;
  ares_options opts = {};
  opts.flags |= ARES_FLAG_STAYOPEN;
  if (g_event_engine_grpc_ares_test_only_force_tcp) {
    opts.flags |= ARES_FLAG_USEVC;
  }
  int status = ares_init_options(channel, &opts, ARES_OPT_FLAGS);
  if (status != ARES_SUCCESS) {
    LOG(ERROR) << "ares_init_options failed for dns_server: " << dns_server 
               << ", status: " << status << ", error: " << ares_strerror(status);
    return AresStatusToAbslStatus(
        status,
        absl::StrCat("Failed to init c-ares channel for dns_server: ", dns_server, ": ", ares_strerror(status)));
  }
  if (*channel == nullptr) {
    LOG(ERROR) << "ares_init_options succeeded but returned null channel for dns_server: " << dns_server;
    return absl::InternalError("ares_init_options returned null channel");
  }
  event_engine_grpc_ares_test_only_inject_config(channel);
  polled_fd_factory.ConfigureAresChannelLocked(*channel);
  if (!dns_server.empty()) {
    absl::Status status = SetRequestDNSServer(dns_server, channel);
    if (!status.ok()) {
      LOG(ERROR) << "SetRequestDNSServer failed for dns_server: " << dns_server 
                 << ", error: " << status.ToString();
      ares_destroy(*channel);
      *channel = nullptr;
      return status;
    }
  }
  return absl::OkStatus();
}

}  // namespace

// AresResolver::ReinitHandle
#ifdef GRPC_ENABLE_FORK_SUPPORT

AresResolver::ReinitHandle::ReinitHandle(AresResolver* resolver)
    : resolver_(resolver) {}

void AresResolver::ReinitHandle::OnResolverGone() {
  grpc_core::MutexLock lock(&mutex_);
  resolver_ = nullptr;
}

void AresResolver::ReinitHandle::Reset(const absl::Status& status) {
  grpc_core::MutexLock lock(&mutex_);
  if (resolver_ != nullptr) {
    resolver_->Reset(status);
  }
}

void AresResolver::ReinitHandle::Restart() {
  grpc_core::MutexLock lock(&mutex_);
  if (resolver_ != nullptr) {
    resolver_->Restart();
  }
}

#endif  // GRPC_ENABLE_FORK_SUPPORT

// AresResolver

absl::StatusOr<grpc_core::OrphanablePtr<AresResolver>>
AresResolver::CreateAresResolver(
    absl::string_view dns_server,
    std::unique_ptr<GrpcPolledFdFactory> polled_fd_factory,
    std::shared_ptr<EventEngine> event_engine) {
  if (dns_server.empty()) {
    return absl::InvalidArgumentError("dns_server cannot be empty");
  }
  if (!polled_fd_factory) {
    return absl::InvalidArgumentError("polled_fd_factory cannot be null");
  }
  if (!event_engine) {
    return absl::InvalidArgumentError("event_engine cannot be null");
  }
  ares_channel channel;
  absl::Status status =
      InitAresChannel(dns_server, *polled_fd_factory, &channel);
  if (!status.ok()) {
    return status;
  }
  return grpc_core::MakeOrphanable<AresResolver>(std::move(polled_fd_factory),
                                                 std::move(event_engine),
                                                 channel, dns_server);
}

AresResolver::AresResolver(
    std::unique_ptr<GrpcPolledFdFactory> polled_fd_factory,
    std::shared_ptr<EventEngine> event_engine, ares_channel channel,
    absl::string_view dns_server)
    : RefCountedDNSResolverInterface(
          GRPC_TRACE_FLAG_ENABLED(cares_resolver) ? "AresResolver" : nullptr),
      channel_(channel),
      polled_fd_factory_(std::move(polled_fd_factory)),
#ifdef GRPC_ENABLE_FORK_SUPPORT
      dns_server_(dns_server),
#endif  // GRPC_ENABLE_FORK_SUPPORT
      event_engine_(std::move(event_engine)) {
  (void)dns_server;  // Used whether or not compiled with fork support
  polled_fd_factory_->Initialize(&mutex_, event_engine_.get());
}

AresResolver::~AresResolver() {
  GRPC_CHECK(fd_node_list_.empty());
  GRPC_CHECK(callback_map_.empty());
  GRPC_CHECK_NE(channel_, nullptr);
  ares_destroy(channel_);
}

void AresResolver::Orphan() {
#ifdef GRPC_ENABLE_FORK_SUPPORT
  // Do this before locking &mutex_ - ensures there will be no deadlock if
  // resolver is being orphaned during fork.
  {
    grpc_core::MutexLock handle_lock(&reinit_handle_mu_);
    if (reinit_handle_ != nullptr) {
      reinit_handle_->OnResolverGone();
    }
  }
#endif
  {
    grpc_core::MutexLock lock(&mutex_);
    shutting_down_ = true;
    ShutdownLocked(absl::CancelledError("AresResolver::Orphan"),
                   "resolver orphaned");
  }
  Unref(DEBUG_LOCATION, "Orphan");
}

void AresResolver::LookupHostname(
    EventEngine::DNSResolver::LookupHostnameCallback callback,
    absl::string_view name, absl::string_view default_port) {
  // 检查回调是否为空
  if (!callback) {
    LOG(ERROR) << "LookupHostname called with empty callback";
    return;
  }
  // 检查resolver是否正在关闭
  grpc_core::MutexLock lock(&mutex_);
  if (shutting_down_) {
    event_engine_->Run([callback = std::move(callback)]() mutable {
      callback(absl::FailedPreconditionError("Resolver is shutting down"));
    });
    return;
  }
  lock.Unlock();
  absl::string_view host;
  absl::string_view port_string;
  if (!grpc_core::SplitHostPort(name, &host, &port_string)) {
    event_engine_->Run(
        [callback = std::move(callback),
         status = absl::InvalidArgumentError(absl::StrCat(
             "Unparsable name: ", name))]() mutable { callback(status); });
    return;
  }
  if (host.empty()) {
    event_engine_->Run([callback = std::move(callback),
                        status = absl::InvalidArgumentError(absl::StrCat(
                            "host must not be empty in name: ",
                            name))]() mutable { callback(status); });
    return;
  }
  if (port_string.empty()) {
    if (default_port.empty()) {
      event_engine_->Run([callback = std::move(callback),
                          status = absl::InvalidArgumentError(absl::StrFormat(
                              "No port in name %s or default_port argument",
                              name))]() mutable { callback(status); });
      return;
    }
    port_string = default_port;
  }
  int port = 0;
  if (port_string == "http") {
    port = 80;
  } else if (port_string == "https") {
    port = 443;
  } else if (!absl::SimpleAtoi(port_string, &port)) {
    event_engine_->Run([callback = std::move(callback),
                        status = absl::InvalidArgumentError(absl::StrCat(
                            "Failed to parse port in name: ",
                            name))]() mutable { callback(status); });
    return;
  }
  // TODO(yijiem): Change this when refactoring code in
  // src/core/lib/address_utils to use EventEngine::ResolvedAddress.
  grpc_resolved_address addr;
  const std::string hostport = grpc_core::JoinHostPort(host, port);
  if (grpc_parse_ipv4_hostport(hostport.c_str(), &addr,
                               false /* log errors */) ||
      grpc_parse_ipv6_hostport(hostport.c_str(), &addr,
                               false /* log errors */)) {
    // Early out if the target is an ipv4 or ipv6 literal.
    std::vector<EventEngine::ResolvedAddress> result;
    result.emplace_back(reinterpret_cast<sockaddr*>(addr.addr), addr.len);
    event_engine_->Run(
        [callback = std::move(callback), result = std::move(result)]() mutable {
          callback(std::move(result));
        });
    return;
  }
  grpc_core::MutexLock lock(&mutex_);
  callback_map_.emplace(++id_, std::move(callback));
  auto* resolver_arg = new HostnameQueryArg(this, id_, name, port);
  GRPC_CHECK_NE(channel_, nullptr);
  if (AresIsIpv6LoopbackAvailable()) {
    // Note that using AF_UNSPEC for both IPv6 and IPv4 queries does not work in
    // all cases, e.g. for localhost:<> it only gets back the IPv6 result (i.e.
    // ::1).
    resolver_arg->pending_requests = 2;
    ares_gethostbyname(channel_, std::string(host).c_str(), AF_INET,
                       &AresResolver::OnHostbynameDoneLocked, resolver_arg);
    ares_gethostbyname(channel_, std::string(host).c_str(), AF_INET6,
                       &AresResolver::OnHostbynameDoneLocked, resolver_arg);
  } else {
    resolver_arg->pending_requests = 1;
    ares_gethostbyname(channel_, std::string(host).c_str(), AF_INET,
                       &AresResolver::OnHostbynameDoneLocked, resolver_arg);
  }
  CheckSocketsLocked();
  MaybeStartTimerLocked();
}

void AresResolver::LookupSRV(
    EventEngine::DNSResolver::LookupSRVCallback callback,
    absl::string_view name) {
  // 检查回调是否为空
  if (!callback) {
    LOG(ERROR) << "LookupSRV called with empty callback";
    return;
  }
  // 检查resolver是否正在关闭
  grpc_core::MutexLock lock(&mutex_);
  if (shutting_down_) {
    event_engine_->Run([callback = std::move(callback)]() mutable {
      callback(absl::FailedPreconditionError("Resolver is shutting down"));
    });
    return;
  }
  lock.Unlock();
  absl::string_view host;
  absl::string_view port;
  if (!grpc_core::SplitHostPort(name, &host, &port)) {
    event_engine_->Run(
        [callback = std::move(callback),
         status = absl::InvalidArgumentError(absl::StrCat(
             "Unparsable name: ", name))]() mutable { callback(status); });
    return;
  }
  if (host.empty()) {
    event_engine_->Run([callback = std::move(callback),
                        status = absl::InvalidArgumentError(absl::StrCat(
                            "host must not be empty in name: ",
                            name))]() mutable { callback(status); });
    return;
  }
  // Don't query for SRV records if the target is "localhost"
  if (absl::EqualsIgnoreCase(host, "localhost")) {
    event_engine_->Run([callback = std::move(callback)]() mutable {
      callback(std::vector<EventEngine::DNSResolver::SRVRecord>());
    });
    return;
  }
  grpc_core::MutexLock lock(&mutex_);
  callback_map_.emplace(++id_, std::move(callback));
  auto* resolver_arg = new QueryArg(this, id_, host);
  GRPC_CHECK_NE(channel_, nullptr);
  ares_query(channel_, std::string(host).c_str(), ns_c_in, ns_t_srv,
             &AresResolver::OnSRVQueryDoneLocked, resolver_arg);
  CheckSocketsLocked();
  MaybeStartTimerLocked();
}

void AresResolver::LookupTXT(
    EventEngine::DNSResolver::LookupTXTCallback callback,
    absl::string_view name) {
  // 检查回调是否为空
  if (!callback) {
    LOG(ERROR) << "LookupTXT called with empty callback";
    return;
  }
  // 检查resolver是否正在关闭
  grpc_core::MutexLock lock(&mutex_);
  if (shutting_down_) {
    event_engine_->Run([callback = std::move(callback)]() mutable {
      callback(absl::FailedPreconditionError("Resolver is shutting down"));
    });
    return;
  }
  lock.Unlock();
  absl::string_view host;
  absl::string_view port;
  if (!grpc_core::SplitHostPort(name, &host, &port)) {
    event_engine_->Run(
        [callback = std::move(callback),
         status = absl::InvalidArgumentError(absl::StrCat(
             "Unparsable name: ", name))]() mutable { callback(status); });
    return;
  }
  if (host.empty()) {
    event_engine_->Run([callback = std::move(callback),
                        status = absl::InvalidArgumentError(absl::StrCat(
                            "host must not be empty in name: ",
                            name))]() mutable { callback(status); });
    return;
  }
  // Don't query for TXT records if the target is "localhost"
  if (absl::EqualsIgnoreCase(host, "localhost")) {
    event_engine_->Run([callback = std::move(callback)]() mutable {
      callback(std::vector<std::string>());
    });
    return;
  }
  grpc_core::MutexLock lock(&mutex_);
  callback_map_.emplace(++id_, std::move(callback));
  auto* resolver_arg = new QueryArg(this, id_, host);
  GRPC_CHECK_NE(channel_, nullptr);
  ares_search(channel_, std::string(host).c_str(), ns_c_in, ns_t_txt,
              &AresResolver::OnTXTDoneLocked, resolver_arg);
  CheckSocketsLocked();
  MaybeStartTimerLocked();
}

void AresResolver::CheckSocketsLocked() {
  FdNodeList new_list;
  if (shutting_down_ || channel_ == nullptr) {
    // 如果正在关闭或者channel为空，清理所有fd节点
    fd_node_list_.clear();
    return;
  }
  if (polled_fd_factory_ == nullptr) {
    LOG(ERROR) << "CheckSocketsLocked called with null polled_fd_factory_";
    return;
  }
  ares_socket_t socks[ARES_GETSOCK_MAXNUM] = {};
  int socks_bitmask = ares_getsock(channel_, socks, ARES_GETSOCK_MAXNUM);
  if (socks_bitmask == 0) {
    // 没有需要监听的socket，清理所有fd节点
    fd_node_list_.clear();
    return;
  }
  for (size_t i = 0; i < ARES_GETSOCK_MAXNUM; i++) {
      if (ARES_GETSOCK_READABLE(socks_bitmask, i) ||
          ARES_GETSOCK_WRITABLE(socks_bitmask, i)) {
        auto iter = std::find_if(fd_node_list_.begin(), fd_node_list_.end(),
                                 [sock = socks[i]](const auto& node) {
                                   return node->as == sock &&
                                          node->polled_fd != nullptr &&
                                          node->polled_fd->IsCurrent();
                                 });
        if (iter == fd_node_list_.end()) {
          GRPC_TRACE_LOG(cares_resolver, INFO)
            << "(EventEngine c-ares resolver) resolver:" << this
            << " new fd: " << socks[i];
        auto polled_fd = polled_fd_factory_->NewGrpcPolledFdLocked(socks[i]);
        if (polled_fd == nullptr) {
          LOG(ERROR) << absl::StrFormat("Failed to create polled_fd for sock: %d", socks[i]);
          continue;
        }
        new_list.push_back(std::make_unique<FdNode>(socks[i], std::move(polled_fd)));
        } else {
          new_list.splice(new_list.end(), fd_node_list_, iter);
        }
        FdNode* fd_node = new_list.back().get();
        GRPC_ARES_CHECK_PTR(fd_node, "fd_node is null in CheckSocketsLocked");
        GRPC_ARES_CHECK_PTR(fd_node->polled_fd, "fd_node->polled_fd is null in CheckSocketsLocked");
        if (ARES_GETSOCK_READABLE(socks_bitmask, i) &&
            !fd_node->readable_registered) {
          fd_node->readable_registered = true;
          if (fd_node->polled_fd->IsFdStillReadableLocked()) {
            // If c-ares is interested to read and the socket already has data
            // available for read, schedules OnReadable directly here. This is
            // to cope with the edge-triggered poller not getting an event if no
            // new data arrives and c-ares hasn't read all the data in the
            // previous ares_process_fd.
            GRPC_TRACE_LOG(cares_resolver, INFO)
                << "(EventEngine c-ares resolver) resolver:" << this
                << " schedule read directly on: " << fd_node->as;
            event_engine_->Run(
                [self = Ref(DEBUG_LOCATION, "CheckSocketsLocked"),
                 fd_node]() mutable {
                  static_cast<AresResolver*>(self.get())
                      ->OnReadable(fd_node, absl::OkStatus());
                });
          } else {
            // Otherwise register with the poller for readable event.
            GRPC_TRACE_LOG(cares_resolver, INFO)
                << "(EventEngine c-ares resolver) resolver:" << this
                << " notify read on: " << fd_node->as;
            fd_node->polled_fd->RegisterForOnReadableLocked(
                [self = Ref(DEBUG_LOCATION, "CheckSocketsLocked"),
                 fd_node](absl::Status status) mutable {
                  static_cast<AresResolver*>(self.get())
                      ->OnReadable(fd_node, status);
                });
          }
        }
        // Register write_closure if the socket is writable and write_closure
        // has not been registered with this socket.
        if (ARES_GETSOCK_WRITABLE(socks_bitmask, i) &&
            !fd_node->writable_registered) {
          GRPC_TRACE_LOG(cares_resolver, INFO)
              << "(EventEngine c-ares resolver) resolver:" << this
              << " notify write on: " << fd_node->as;
          fd_node->writable_registered = true;
          fd_node->polled_fd->RegisterForOnWriteableLocked(
              [self = Ref(DEBUG_LOCATION, "CheckSocketsLocked"),
               fd_node](absl::Status status) mutable {
                static_cast<AresResolver*>(self.get())
                    ->OnWritable(fd_node, status);
              });
        }
      }
    }
  }
  // Any remaining fds in fd_node_list_ were not returned by ares_getsock()
  // and are therefore no longer in use, so they can be shut down and removed
  // from the list.
  // TODO(yijiem): Since we are keeping the underlying socket opened for both
  // Posix and Windows, it might be reasonable to also keep the FdNodes alive
  // till the end. But we need to change the state management of FdNodes in this
  // file. This may simplify the code a bit.
  while (!fd_node_list_.empty()) {
    FdNode* fd_node = fd_node_list_.front().get();
    if (fd_node == nullptr) {
      LOG(ERROR) << "Null fd_node found in fd_node_list_ during cleanup";
      fd_node_list_.pop_front();
      continue;
    }
    if (!fd_node->already_shutdown && fd_node->polled_fd != nullptr) {
      GRPC_TRACE_LOG(cares_resolver, INFO)
          << "(EventEngine c-ares resolver) resolver: " << this
          << " shutdown fd: " << fd_node->polled_fd->GetName();
      fd_node->already_shutdown =
          fd_node->polled_fd->ShutdownLocked(absl::OkStatus());
    } else if (!fd_node->already_shutdown && fd_node->polled_fd == nullptr) {
      LOG(WARNING) << "fd_node->polled_fd is null during shutdown, marking as already_shutdown";
      fd_node->already_shutdown = true;
    }
    if (!fd_node->readable_registered && !fd_node->writable_registered) {
      if (fd_node->polled_fd != nullptr) {
        GRPC_TRACE_LOG(cares_resolver, INFO)
            << "(EventEngine c-ares resolver) resolver: " << this
            << " delete fd: " << fd_node->polled_fd->GetName();
      } else {
        GRPC_TRACE_LOG(cares_resolver, INFO)
            << "(EventEngine c-ares resolver) resolver: " << this
            << " delete fd with null polled_fd";
      }
      fd_node_list_.pop_front();
    } else {
      new_list.splice(new_list.end(), fd_node_list_, fd_node_list_.begin());
    }
  }
  fd_node_list_ = std::move(new_list);
}

void AresResolver::MaybeStartTimerLocked() {
  if (ares_backup_poll_alarm_handle_.has_value()) {
    return;
  }
  // 状态校验：避免在已关闭或无channel的情况下启动定时器
  if (shutting_down_ || channel_ == nullptr || event_engine_ == nullptr) {
    LOG(WARNING) << "MaybeStartTimerLocked called in invalid state: shutting_down=" << shutting_down_ 
                 << ", channel_=" << channel_ << ", event_engine_=" << event_engine_;
    return;
  }
  // Initialize the backup poll alarm
  GRPC_TRACE_LOG(cares_resolver, INFO)
      << "(EventEngine c-ares resolver) request:" << this
      << " MaybeStartTimerLocked next ares process poll time in "
      << Milliseconds(kAresBackupPollAlarmDuration) << " ms";
  ares_backup_poll_alarm_handle_ = event_engine_->RunAfter(
      kAresBackupPollAlarmDuration,
      [self = Ref(DEBUG_LOCATION, "MaybeStartTimerLocked")]() {
        static_cast<AresResolver*>(self.get())->OnAresBackupPollAlarm();
      });
}

void AresResolver::OnReadable(FdNode* fd_node, absl::Status status) {
  if (fd_node == nullptr) {
    LOG(ERROR) << "OnReadable called with null fd_node";
    return;
  }
  grpc_core::MutexLock lock(&mutex_);
  if (!fd_node->readable_registered) {
    LOG(WARNING) << "OnReadable called for unregistered readable fd";
    return;
  }
  fd_node->readable_registered = false;
  GRPC_TRACE_LOG(cares_resolver, INFO)
      << "(EventEngine c-ares resolver) OnReadable: fd: " << fd_node->as
      << "; request: " << this << "; status: " << status;
  if (status.ok() && !shutting_down_ && channel_ != nullptr && fd_node->polled_fd != nullptr) {
    TimedAresProcessFD(channel_, fd_node->as, ARES_SOCKET_BAD, absl::Milliseconds(100));
  } else if (fd_node->polled_fd != nullptr && fd_node->polled_fd->IsCurrent() && channel_ != nullptr) {
    // 如果状态不为ok，或者解析已取消，表示fd已经关闭或超时
    LOG(WARNING) << absl::StrFormat("OnReadable error: %s, cancelling channel", status.ToString());
    ares_cancel(channel_);
  }
  CheckSocketsLocked();
}

void AresResolver::OnWritable(FdNode* fd_node, absl::Status status) {
  if (fd_node == nullptr) {
    LOG(ERROR) << "OnWritable called with null fd_node";
    return;
  }
  grpc_core::MutexLock lock(&mutex_);
  if (!fd_node->writable_registered) {
    LOG(WARNING) << "OnWritable called for unregistered writable fd: " << fd_node->as;
    return;
  }
  fd_node->writable_registered = false;
  GRPC_TRACE_LOG(cares_resolver, INFO)
      << "(EventEngine c-ares resolver) OnWritable: fd: " << fd_node->as
      << "; request: " << this << "; status: " << status;
  if (!status.ok()) {
    LOG(ERROR) << "OnWritable failed with status: " << status.ToString() << " for fd: " << fd_node->as;
  }
  if (shutting_down_) {
    LOG(WARNING) << "OnWritable called while resolver is shutting down for fd: " << fd_node->as;
    CheckSocketsLocked();
    return;
  }
  if (channel_ == nullptr) {
    LOG(ERROR) << "OnWritable called with null channel_ for fd: " << fd_node->as;
    CheckSocketsLocked();
    return;
  }
  if (fd_node->polled_fd == nullptr) {
    LOG(ERROR) << "OnWritable called with null polled_fd for fd: " << fd_node->as;
    CheckSocketsLocked();
    return;
  }
  if (!fd_node->polled_fd->IsCurrent()) {
    LOG(WARNING) << "OnWritable called for stale polled_fd for fd: " << fd_node->as;
    CheckSocketsLocked();
    return;
  }
  if (status.ok()) {
    TimedAresProcessFD(channel_, ARES_SOCKET_BAD, fd_node->as, absl::Milliseconds(100));
  } else {
    LOG(WARNING) << absl::StrFormat("OnWritable error: %s, cancelling operations for fd: %d", status.ToString(), fd_node->as);
    ares_cancel(channel_);
  }
  CheckSocketsLocked();
}

// In case of non-responsive DNS servers, dropped packets, etc., c-ares has
// intelligent timeout and retry logic, which we can take advantage of by
// polling ares_process_fd on time intervals. Overall, the c-ares library is
// meant to be called into and given a chance to proceed name resolution:
//   a) when fd events happen
//   b) when some time has passed without fd events having happened
// For the latter, we use this backup poller. Also see
// https://github.com/grpc/grpc/pull/17688 description for more details.
void AresResolver::OnAresBackupPollAlarm() {
  grpc_core::MutexLock lock(&mutex_);
  ares_backup_poll_alarm_handle_.reset();
  GRPC_TRACE_LOG(cares_resolver, INFO)
      << "(EventEngine c-ares resolver) request:" << this
      << " OnAresBackupPollAlarm shutting_down=" << shutting_down_;
  if (!shutting_down_ && channel_ != nullptr) {
    for (const auto& fd_node : fd_node_list_) {
      if (fd_node == nullptr) {
        LOG(ERROR) << "Null fd_node found in fd_node_list_";
        continue;
      }
      if (!fd_node->already_shutdown && fd_node->polled_fd != nullptr) {
        GRPC_TRACE_LOG(cares_resolver, INFO)
            << "(EventEngine c-ares resolver) request:" << this
            << " OnAresBackupPollAlarm; ares_process_fd. fd="
            << fd_node->polled_fd->GetName();
        ares_socket_t as = fd_node->polled_fd->GetWrappedAresSocketLocked();
        TimedAresProcessFD(channel_, as, as, absl::Milliseconds(50));
      }
    }
    MaybeStartTimerLocked();
    CheckSocketsLocked();
  }
}

void AresResolver::OnHostbynameDoneLocked(void* arg, int status,
                                          int /*timeouts*/,
                                          struct hostent* hostent) {
  auto* hostname_qa = static_cast<HostnameQueryArg*>(arg);
  GRPC_CHECK_GT(hostname_qa->pending_requests--, 0);
  auto* ares_resolver = hostname_qa->ares_resolver;
  if (status != ARES_SUCCESS) {
    std::string error_msg =
        absl::StrFormat("address lookup failed for %s: %s",
                        hostname_qa->query_name, ares_strerror(status));
    GRPC_TRACE_LOG(cares_resolver, INFO)
        << "(EventEngine c-ares resolver) resolver:" << ares_resolver
        << " OnHostbynameDoneLocked: " << error_msg;
    hostname_qa->error_status = AresStatusToAbslStatus(status, error_msg);
  } else {
    GRPC_TRACE_LOG(cares_resolver, INFO)
        << "(EventEngine c-ares resolver) resolver:" << ares_resolver
        << " OnHostbynameDoneLocked name=" << hostname_qa->query_name
        << " ARES_SUCCESS";
    for (size_t i = 0; hostent->h_addr_list[i] != nullptr; i++) {
      if (hostname_qa->result.size() == kMaxRecordSize) {
        LOG(ERROR) << "A/AAAA response exceeds maximum record size of 65536";
        break;
      }
      switch (hostent->h_addrtype) {
        case AF_INET6: {
          size_t addr_len = sizeof(struct sockaddr_in6);
          struct sockaddr_in6 addr;
          memset(&addr, 0, addr_len);
          memcpy(&addr.sin6_addr, hostent->h_addr_list[i],
                 sizeof(struct in6_addr));
          addr.sin6_family = static_cast<unsigned char>(hostent->h_addrtype);
          addr.sin6_port = htons(hostname_qa->port);
          hostname_qa->result.emplace_back(
              reinterpret_cast<const sockaddr*>(&addr), addr_len);
          char output[INET6_ADDRSTRLEN];
          ares_inet_ntop(AF_INET6, &addr.sin6_addr, output, INET6_ADDRSTRLEN);
          GRPC_TRACE_LOG(cares_resolver, INFO)
              << "(EventEngine c-ares resolver) resolver:" << ares_resolver
              << " c-ares resolver gets a AF_INET6 result: \n  addr: " << output
              << "\n  port: " << hostname_qa->port
              << "\n  sin6_scope_id: " << addr.sin6_scope_id;
          break;
        }
        case AF_INET: {
          size_t addr_len = sizeof(struct sockaddr_in);
          struct sockaddr_in addr;
          memset(&addr, 0, addr_len);
          memcpy(&addr.sin_addr, hostent->h_addr_list[i],
                 sizeof(struct in_addr));
          addr.sin_family = static_cast<unsigned char>(hostent->h_addrtype);
          addr.sin_port = htons(hostname_qa->port);
          hostname_qa->result.emplace_back(
              reinterpret_cast<const sockaddr*>(&addr), addr_len);
          char output[INET_ADDRSTRLEN];
          ares_inet_ntop(AF_INET, &addr.sin_addr, output, INET_ADDRSTRLEN);
          GRPC_TRACE_LOG(cares_resolver, INFO)
              << "(EventEngine c-ares resolver) resolver:" << ares_resolver
              << " c-ares resolver gets a AF_INET result: \n  addr: " << output
              << "\n  port: " << hostname_qa->port;
          break;
        }
        default:
          grpc_core::Crash(
              absl::StrFormat("resolver:%p Received invalid type of address %d",
                              ares_resolver, hostent->h_addrtype));
      }
    }
  }
  if (hostname_qa->pending_requests == 0) {
    auto nh =
        ares_resolver->callback_map_.extract(hostname_qa->callback_map_id);
    if (nh.empty()) {
      delete hostname_qa;
      return;
    }
    GRPC_CHECK(std::holds_alternative<
               EventEngine::DNSResolver::LookupHostnameCallback>(nh.mapped()));
    auto callback = std::get<EventEngine::DNSResolver::LookupHostnameCallback>(
        std::move(nh.mapped()));
    if (!hostname_qa->result.empty() || hostname_qa->error_status.ok()) {
      ares_resolver->event_engine_->Run(
          [callback = std::move(callback),
           result = SortAddresses(hostname_qa->result)]() mutable {
            callback(std::move(result));
          });
    } else {
      ares_resolver->event_engine_->Run(
          [callback = std::move(callback),
           result = std::move(hostname_qa->error_status)]() mutable {
            callback(std::move(result));
          });
    }
    delete hostname_qa;
  }
}

void AresResolver::OnSRVQueryDoneLocked(void* arg, int status, int /*timeouts*/,
                                        unsigned char* abuf, int alen) {
  std::unique_ptr<QueryArg> qa(static_cast<QueryArg*>(arg));
  auto* ares_resolver = qa->ares_resolver;
  auto nh = ares_resolver->callback_map_.extract(qa->callback_map_id);
  if (nh.empty()) {
    return;
  }
  GRPC_CHECK(
      std::holds_alternative<EventEngine::DNSResolver::LookupSRVCallback>(
          nh.mapped()));
  auto callback = std::get<EventEngine::DNSResolver::LookupSRVCallback>(
      std::move(nh.mapped()));
  auto fail = [&](absl::string_view prefix) {
    std::string error_message = absl::StrFormat(
        "%s for %s: %s", prefix, qa->query_name, ares_strerror(status));
    GRPC_TRACE_LOG(cares_resolver, INFO)
        << "(EventEngine c-ares resolver) OnSRVQueryDoneLocked: "
        << error_message;
    ares_resolver->event_engine_->Run(
        [callback = std::move(callback),
         status = AresStatusToAbslStatus(status, error_message)]() mutable {
          callback(status);
        });
  };
  if (status != ARES_SUCCESS) {
    fail("SRV lookup failed");
    return;
  }
  GRPC_TRACE_LOG(cares_resolver, INFO)
      << "(EventEngine c-ares resolver) resolver:" << ares_resolver
      << " OnSRVQueryDoneLocked name=" << qa->query_name << " ARES_SUCCESS";
  struct ares_srv_reply* reply = nullptr;
  status = ares_parse_srv_reply(abuf, alen, &reply);
  GRPC_TRACE_LOG(cares_resolver, INFO)
      << "(EventEngine c-ares resolver) resolver:" << ares_resolver
      << " ares_parse_srv_reply: " << status;
  if (status != ARES_SUCCESS) {
    fail("Failed to parse SRV reply");
    return;
  }
  std::vector<EventEngine::DNSResolver::SRVRecord> result;
  for (struct ares_srv_reply* srv_it = reply; srv_it != nullptr;
       srv_it = srv_it->next) {
    if (result.size() == kMaxRecordSize) {
      LOG(ERROR) << "SRV response exceeds maximum record size of 65536";
      break;
    }
    EventEngine::DNSResolver::SRVRecord record;
    record.host = srv_it->host;
    record.port = srv_it->port;
    record.priority = srv_it->priority;
    record.weight = srv_it->weight;
    result.push_back(std::move(record));
  }
  if (reply != nullptr) {
    ares_free_data(reply);
  }
  ares_resolver->event_engine_->Run(
      [callback = std::move(callback), result = std::move(result)]() mutable {
        callback(std::move(result));
      });
}

void AresResolver::OnTXTDoneLocked(void* arg, int status, int /*timeouts*/,
                                   unsigned char* buf, int len) {
  std::unique_ptr<QueryArg> qa(static_cast<QueryArg*>(arg));
  auto* ares_resolver = qa->ares_resolver;
  auto nh = ares_resolver->callback_map_.extract(qa->callback_map_id);
  if (nh.empty()) {
    return;
  }
  GRPC_CHECK(
      std::holds_alternative<EventEngine::DNSResolver::LookupTXTCallback>(
          nh.mapped()));
  auto callback = std::get<EventEngine::DNSResolver::LookupTXTCallback>(
      std::move(nh.mapped()));
  auto fail = [&](absl::string_view prefix) {
    std::string error_message = absl::StrFormat(
        "%s for %s: %s", prefix, qa->query_name, ares_strerror(status));
    GRPC_TRACE_LOG(cares_resolver, INFO)
        << "(EventEngine c-ares resolver) resolver:" << ares_resolver
        << " OnTXTDoneLocked: " << error_message;
    ares_resolver->event_engine_->Run(
        [callback = std::move(callback),
         status = AresStatusToAbslStatus(status, error_message)]() mutable {
          callback(status);
        });
  };
  if (status != ARES_SUCCESS) {
    fail("TXT lookup failed");
    return;
  }
  GRPC_TRACE_LOG(cares_resolver, INFO)
      << "(EventEngine c-ares resolver) resolver:" << ares_resolver
      << " OnTXTDoneLocked name=" << qa->query_name << " ARES_SUCCESS";
  struct ares_txt_ext* reply = nullptr;
  status = ares_parse_txt_reply_ext(buf, len, &reply);
  if (status != ARES_SUCCESS) {
    fail("Failed to parse TXT result");
    return;
  }
  std::vector<std::string> result;
  for (struct ares_txt_ext* part = reply; part != nullptr; part = part->next) {
    if (part->record_start) {
      result.emplace_back(reinterpret_cast<char*>(part->txt), part->length);
    } else {
      absl::StrAppend(
          &result.back(),
          std::string(reinterpret_cast<char*>(part->txt), part->length));
    }
  }
  GRPC_TRACE_LOG(cares_resolver, INFO)
      << "(EventEngine c-ares resolver) resolver:" << ares_resolver << " Got "
      << result.size() << " TXT records";
  if (GRPC_TRACE_FLAG_ENABLED(cares_resolver)) {
    for (const auto& record : result) {
      LOG(INFO) << record;
    }
  }
  // Clean up.
  ares_free_data(reply);
  ares_resolver->event_engine_->Run(
      [callback = std::move(callback), result = std::move(result)]() mutable {
        callback(std::move(result));
      });
}

#ifdef GRPC_ENABLE_FORK_SUPPORT

std::weak_ptr<AresResolver::ReinitHandle> AresResolver::GetReinitHandle() {
  grpc_core::MutexLock lock(&reinit_handle_mu_);
  if (reinit_handle_ == nullptr) {
    reinit_handle_ = ReinitHandle::New(this);
  }
  return reinit_handle_;
}

void AresResolver::Reset(const absl::Status& reason) {
  auto self = RefIfNonZero();
  if (self == nullptr) {
    return;
  }
  grpc_core::MutexLock lock(&mutex_);
  for (auto& [_, callback] : callback_map_) {
    event_engine_->Run(
        [callback = std::move(callback), reason = reason]() mutable {
          std::visit([&](auto& cb) { cb(reason); }, callback);
        });
  }
  callback_map_.clear();
  ShutdownLocked(reason, "resolver reset");
  CheckSocketsLocked();
  GRPC_CHECK_NE(channel_, nullptr);
  ares_destroy(channel_);
  channel_ = nullptr;
}

void AresResolver::Restart() {
  grpc_core::MutexLock lock(&mutex_);
  polled_fd_factory_ = polled_fd_factory_->NewEmptyInstance();
  polled_fd_factory_->Initialize(&mutex_, event_engine_.get());
  GRPC_CHECK_EQ(channel_, nullptr);
  absl::Status status =
      InitAresChannel(dns_server_, *polled_fd_factory_, &channel_);
  GRPC_CHECK_OK(status);
}

#endif  // GRPC_ENABLE_FORK_SUPPORT

void AresResolver::ShutdownLocked(const absl::Status& shutdown_status,
                                  absl::string_view reason) {
  if (ares_backup_poll_alarm_handle_.has_value()) {
    event_engine_->Cancel(*ares_backup_poll_alarm_handle_);
    ares_backup_poll_alarm_handle_.reset();
  }
  for (const auto& fd_node : fd_node_list_) {
    if (!fd_node->already_shutdown) {
      GRPC_TRACE_LOG(cares_resolver, INFO) << absl::Substitute(
          "(EventEngine c-ares resolver) resolver: $0 shutdown fd: $1 ($2)",
          this, fd_node->polled_fd->GetName(), reason);
      GRPC_CHECK(fd_node->polled_fd->ShutdownLocked(shutdown_status));
      fd_node->already_shutdown = true;
    }
  }
}

}  // namespace grpc_event_engine::experimental

void noop_inject_channel_config(ares_channel* /*channel*/) {}

void (*event_engine_grpc_ares_test_only_inject_config)(ares_channel* channel) =
    noop_inject_channel_config;

bool g_event_engine_grpc_ares_test_only_force_tcp = false;

bool ShouldUseAresDnsResolver() {
#if defined(GRPC_POSIX_SOCKET_ARES_EV_DRIVER) || \
    defined(GRPC_WINDOWS_SOCKET_ARES_EV_DRIVER)
  auto resolver_env = grpc_core::ConfigVars::Get().DnsResolver();
  return resolver_env.empty() || absl::EqualsIgnoreCase(resolver_env, "ares");
#else   // defined(GRPC_POSIX_SOCKET_ARES_EV_DRIVER) ||
        // defined(GRPC_WINDOWS_SOCKET_ARES_EV_DRIVER)
  return false;
#endif  // defined(GRPC_POSIX_SOCKET_ARES_EV_DRIVER) ||
        // defined(GRPC_WINDOWS_SOCKET_ARES_EV_DRIVER)
}

absl::Status AresInit() {
  if (ShouldUseAresDnsResolver()) {
    // ares_library_init and ares_library_cleanup are currently no-op except
    // under Windows. Calling them may cause race conditions when other parts of
    // the binary calls these functions concurrently.
#ifdef GPR_WINDOWS
    int status = ares_library_init(ARES_LIB_INIT_ALL);
    if (status != ARES_SUCCESS) {
      return GRPC_ERROR_CREATE(
          absl::StrCat("ares_library_init failed: ", ares_strerror(status)));
    }
#endif  // GPR_WINDOWS
  }
  return absl::OkStatus();
}
void AresShutdown() {
  if (ShouldUseAresDnsResolver()) {
    // ares_library_init and ares_library_cleanup are currently no-op except
    // under Windows. Calling them may cause race conditions when other parts of
    // the binary calls these functions concurrently.
#ifdef GPR_WINDOWS
    ares_library_cleanup();
#endif  // GPR_WINDOWS
  }
}

#else  // GRPC_ARES == 1

bool ShouldUseAresDnsResolver() { return false; }
absl::Status AresInit() { return absl::OkStatus(); }
void AresShutdown() {}

#endif  // GRPC_ARES == 1
