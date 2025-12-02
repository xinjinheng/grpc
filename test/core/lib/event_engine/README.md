# Ares Resolver 测试说明

## 概述

这个目录包含了 AresResolver 的单元测试，用于验证异常处理机制的改进。

## 测试内容

测试覆盖了以下场景：

1. **空指针检查**：验证 CheckNullptr 函数的正确性
2. **超时控制**：验证 CheckTimeout 函数的正确性
3. **错误处理**：验证 HandleAresError 函数的正确性
4. **OnAresBackupPollAlarm 函数**：测试空指针检查和状态校验
5. **MaybeStartTimerLocked 函数**：测试状态校验
6. **CheckSocketsLocked 函数**：测试状态校验
7. **异常场景处理**：测试空指针和超时场景下的异常处理

## 构建和运行

### 依赖

- Bazel 或 CMake
- Google Test

### 使用 Bazel 构建

```bash
bazel test //test/core/lib/event_engine:ares_resolver_test --test_output=all
```

### 使用 CMake 构建

```bash
cmake -B build -S .
cmake --build build
cd build
ctest -R ares_resolver_test -V
```

### 预期结果

所有测试应该通过，验证以下功能：

- 空指针检查正确工作
- 超时控制正确工作
- 错误处理正确工作
- 异常场景下不会崩溃
- 状态校验正确工作

## 测试文件说明

- `ares_resolver_test.cc`：主要测试文件，包含所有测试用例
- `BUILD`：Bazel 构建文件

## 注意事项

- 确保已经安装了必要的构建工具
- 确保 gRPC 源代码已经正确克隆
- 测试需要 gRPC 核心库的依赖