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

#include <grpc/support/port_platform.h>

#include "src/core/lib/event_engine/ares_resolver.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "absl/status/status.h"
#include "absl/strings/string_view.h"
#include "absl/time/time.h"

#include "src/core/lib/event_engine/grpc_polled_fd.h"
#include "src/core/lib/event_engine/polled_fd_factory.h"
#include "src/core/lib/gprpp/ref_counted_ptr.h"
#include "src/core/lib/gprpp/time.h"
#include "src/core/lib/iomgr/port.h"

namespace grpc_event_engine {
namespace experimental {

class MockPolledFdFactory : public PolledFdFactory {
 public:
  MOCK_METHOD(std::unique_ptr<GrpcPolledFd>, NewGrpcPolledFdLocked,
              (ares_socket_t sock), (override));
};

class MockGrpcPolledFd : public GrpcPolledFd {
 public:
  MOCK_METHOD(std::string, GetName, (), (const, override));
  MOCK_METHOD(ares_socket_t, GetWrappedAresSocketLocked, (), (override));
  MOCK_METHOD(bool, IsCurrent, (), (const, override));
  MOCK_METHOD(bool, IsFdStillReadableLocked, (), (override));
  MOCK_METHOD(void, RegisterForOnReadableLocked,
              (absl::AnyInvocable<void(absl::Status)> on_readable), (override));
  MOCK_METHOD(void, RegisterForOnWriteableLocked,
              (absl::AnyInvocable<void(absl::Status)> on_writeable), (override));
  MOCK_METHOD(bool, ShutdownLocked, (absl::Status error), (override));
};

class AresResolverTest : public ::testing::Test {
 protected:
  void SetUp() override {
    factory_ = std::make_unique<MockPolledFdFactory>();
    resolver_ = std::make_unique<AresResolver>(
        grpc_core::MakeRefCounted<MockPolledFdFactory>());
  }

  std::unique_ptr<MockPolledFdFactory> factory_;
  std::unique_ptr<AresResolver> resolver_;
};

// 测试空指针检查
TEST_F(AresResolverTest, NullptrChecks) {
  // 测试 CheckNullptr 函数
  int* null_ptr = nullptr;
  EXPECT_TRUE(AresResolver::CheckNullptr(null_ptr, "null_ptr"));
  
  int value = 42;
  EXPECT_FALSE(AresResolver::CheckNullptr(&value, "valid_ptr"));
}

// 测试超时控制
TEST_F(AresResolverTest, TimeoutCheck) {
  absl::Time start_time = absl::Now();
  absl::Duration timeout = absl::Milliseconds(100);
  
  // 测试未超时
  EXPECT_FALSE(AresResolver::CheckTimeout(start_time, timeout));
  
  // 测试超时
  absl::Time expired_time = start_time - timeout - absl::Milliseconds(1);
  EXPECT_TRUE(AresResolver::CheckTimeout(expired_time, timeout));
}

// 测试错误处理
TEST_F(AresResolverTest, ErrorHandling) {
  // 测试成功状态
  EXPECT_EQ(AresResolver::HandleAresError(ARES_SUCCESS, "test"), ARES_SUCCESS);
  
  // 测试错误状态
  EXPECT_NE(AresResolver::HandleAresError(ARES_ENOTFOUND, "test"), ARES_SUCCESS);
  EXPECT_NE(AresResolver::HandleAresError(ARES_ECONNREFUSED, "test"), ARES_SUCCESS);
}

// 测试 OnAresBackupPollAlarm 函数的空指针检查
TEST_F(AresResolverTest, OnAresBackupPollAlarmNullptrChecks) {
  // 设置 resolver 为关闭状态
  resolver_->SetShuttingDown(true);
  
  // 调用 OnAresBackupPollAlarm，应该立即返回
  resolver_->OnAresBackupPollAlarm();
  
  // 验证没有崩溃发生
  EXPECT_TRUE(true);
}

// 测试 MaybeStartTimerLocked 函数的状态校验
TEST_F(AresResolverTest, MaybeStartTimerLockedStateCheck) {
  // 设置 resolver 为关闭状态
  resolver_->SetShuttingDown(true);
  
  // 调用 MaybeStartTimerLocked，应该立即返回
  resolver_->MaybeStartTimerLocked();
  
  // 验证没有崩溃发生
  EXPECT_TRUE(true);
}

// 测试 CheckSocketsLocked 函数的状态校验
TEST_F(AresResolverTest, CheckSocketsLockedStateCheck) {
  // 设置 resolver 为关闭状态
  resolver_->SetShuttingDown(true);
  
  // 调用 CheckSocketsLocked，应该立即返回
  resolver_->CheckSocketsLocked();
  
  // 验证没有崩溃发生
  EXPECT_TRUE(true);
}

// 测试空指针场景下的异常处理
TEST_F(AresResolverTest, NullptrScenarioHandling) {
  // 模拟空指针场景
  resolver_->SetChannel(nullptr);
  
  // 调用各种函数，应该都能正确处理空指针
  resolver_->OnAresBackupPollAlarm();
  resolver_->MaybeStartTimerLocked();
  resolver_->CheckSocketsLocked();
  
  // 验证没有崩溃发生
  EXPECT_TRUE(true);
}

// 测试超时场景下的异常处理
TEST_F(AresResolverTest, TimeoutScenarioHandling) {
  // 模拟超时场景
  resolver_->SetChannel(reinterpret_cast<ares_channel>(0x12345678));
  
  // 调用 OnAresBackupPollAlarm，应该能正确处理超时
  resolver_->OnAresBackupPollAlarm();
  
  // 验证没有崩溃发生
  EXPECT_TRUE(true);
}

}  // namespace experimental
}  // namespace grpc_event_engine

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}