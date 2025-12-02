//
//
// Copyright 2025 gRPC authors.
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
//

#include <grpc/grpc.h>
#include <grpc/support/alloc.h>
#include <grpc/support/time.h>

#include <memory>
#include <string>

#include "src/core/lib/event_engine/ares_resolver.h"
#include "src/core/lib/event_engine/default_event_engine.h"
#include "src/core/lib/iomgr/pollset_set.h"
#include "src/core/resolver/dns/c_ares/grpc_ares_wrapper.h"
#include "src/core/util/notification.h"
#include "src/core/util/orphanable.h"
#include "test/core/test_util/test_config.h"
#include "test/cpp/util/test_config.h"
#include "gmock/gmock.h"
#include "absl/status/status.h"
#include "absl/time/time.h"

namespace {

using ::grpc_event_engine::experimental::GetDefaultEventEngine;
using ::grpc_core::AresResolver;
using ::grpc_core::OrphanablePtr;

class AresResolverExceptionTest : public ::testing::Test {
 protected:
  void SetUp() override {
    event_engine_ = GetDefaultEventEngine();
    pollset_set_ = grpc_pollset_set_create();
  }

  void TearDown() override {
    grpc_pollset_set_destroy(pollset_set_);
  }

  std::shared_ptr<grpc_event_engine::experimental::EventEngine> event_engine_;
  grpc_pollset_set* pollset_set_;
};

// 测试空指针fd_node处理
TEST_F(AresResolverExceptionTest, NullFdNode) {
  AresResolver::ResolverArgs args;
  args.event_engine = event_engine_;
  args.pollset_set = pollset_set_;
  args.name = "test.google.com:80";
  args.default_port = "80";
  args.channel_args = grpc_core::ChannelArgs();
  
  OrphanablePtr<AresResolver> resolver = AresResolver::Create(std::move(args));
  ASSERT_NE(resolver, nullptr);
  
  // 测试空fd_node调用OnReadable
  resolver->OnReadable(nullptr, absl::OkStatus());
  
  // 测试空fd_node调用OnWritable
  resolver->OnWritable(nullptr, absl::OkStatus());
  
  resolver.reset();
}

// 测试重复关闭resolver
TEST_F(AresResolverExceptionTest, DoubleShutdown) {
  AresResolver::ResolverArgs args;
  args.event_engine = event_engine_;
  args.pollset_set = pollset_set_;
  args.name = "test.google.com:80";
  args.default_port = "80";
  args.channel_args = grpc_core::ChannelArgs();
  
  OrphanablePtr<AresResolver> resolver = AresResolver::Create(std::move(args));
  ASSERT_NE(resolver, nullptr);
  
  // 多次关闭，应该不会崩溃
  resolver->Shutdown();
  resolver->Shutdown();
  resolver->Shutdown();
  
  resolver.reset();
}

// 测试解析过程中关闭resolver
TEST_F(AresResolverExceptionTest, ShutdownDuringResolution) {
  AresResolver::ResolverArgs args;
  args.event_engine = event_engine_;
  args.pollset_set = pollset_set_;
  args.name = "www.google.com:80";
  args.default_port = "80";
  args.channel_args = grpc_core::ChannelArgs();
  
  OrphanablePtr<AresResolver> resolver = AresResolver::Create(std::move(args));
  ASSERT_NE(resolver, nullptr);
  
  // 启动解析
  resolver->NextLookup([](absl::StatusOr<grpc_core::Resolver::Result>) {});
  
  // 立即关闭
  resolver->Shutdown();
  
  // 再次调用NextLookup，应该优雅处理
  resolver->NextLookup([](absl::StatusOr<grpc_core::Resolver::Result> result) {
    EXPECT_FALSE(result.ok());
  });
  
  resolver.reset();
}

// 测试关闭状态下的定时器启动
TEST_F(AresResolverExceptionTest, ShutdownTimerStart) {
  AresResolver::ResolverArgs args;
  args.event_engine = event_engine_;
  args.pollset_set = pollset_set_;
  args.name = "test.google.com:80";
  args.default_port = "80";
  args.channel_args = grpc_core::ChannelArgs();
  
  OrphanablePtr<AresResolver> resolver = AresResolver::Create(std::move(args));
  ASSERT_NE(resolver, nullptr);
  
  // 关闭resolver
  resolver->Shutdown();
  
  // 在关闭状态下调用MaybeStartTimerLocked
  resolver->MaybeStartTimerLocked(); // 应该不会崩溃
  
  resolver.reset();
}

// 测试无效域名解析
TEST_F(AresResolverExceptionTest, InvalidDomainName) {
  AresResolver::ResolverArgs args;
  args.event_engine = event_engine_;
  args.pollset_set = pollset_set_;
  args.name = "invalid-domain-name-never-exists-xyz-123.com:80";
  args.default_port = "80";
  args.channel_args = grpc_core::ChannelArgs();
  
  OrphanablePtr<AresResolver> resolver = AresResolver::Create(std::move(args));
  ASSERT_NE(resolver, nullptr);
  
  // 启动解析，应该优雅处理解析失败
  grpc_core::Notification notification;
  resolver->NextLookup([&notification](absl::StatusOr<grpc_core::Resolver::Result> result) {
    EXPECT_FALSE(result.ok());
    notification.Notify();
  });
  
  // 等待超时或结果
  bool notified = notification.WaitForNotificationWithTimeout(absl::Seconds(5));
  EXPECT_TRUE(notified);
  
  resolver.reset();
}

// 测试同时调用多次NextLookup
TEST_F(AresResolverExceptionTest, MultipleNextLookup) {
  AresResolver::ResolverArgs args;
  args.event_engine = event_engine_;
  args.pollset_set = pollset_set_;
  args.name = "www.google.com:80";
  args.default_port = "80";
  args.channel_args = grpc_core::ChannelArgs();
  
  OrphanablePtr<AresResolver> resolver = AresResolver::Create(std::move(args));
  ASSERT_NE(resolver, nullptr);
  
  // 多次调用NextLookup，应该不会崩溃
  for (int i = 0; i < 5; ++i) {
    resolver->NextLookup([](absl::StatusOr<grpc_core::Resolver::Result>) {});
  }
  
  resolver.reset();
}

} // namespace

int main(int argc, char** argv) {
  grpc::testing::TestEnvironment env(&argc, argv);
  ::testing::InitGoogleTest(&argc, argv);
  grpc_init();
  int ret = RUN_ALL_TESTS();
  grpc_shutdown();
  return ret;
}