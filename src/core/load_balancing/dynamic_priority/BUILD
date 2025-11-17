# Copyright 2024 gRPC authors. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

load("//bazel:grpc_build_system.bzl", "grpc_cc_library", "grpc_cc_test")
load(":/external/com_google_absl")

package(default_visibility = ["//visibility:public"])

grpc_cc_library(
    name = "dynamic_priority",
    srcs = [
        "dynamic_priority.cc",
    ],
    hdrs = [
        "dynamic_priority.h",
    ],
    deps = [
        "//src/core:core_api",
        "//src/core:grpc_common",
        "//src/core:grpc_combiner",
        "//src/core:grpc_exec_ctx",
        "//src/core:grpc_iomgr",
        "//src/core:grpc_resolver",
        "//src/core:grpc_uri",
        "//src/core:grpc_security_base",
        "//src/core:grpc_transport",
        "//src/core:grpc_channel",
        "//src/core:grpc_client_channel",
        "//src/core:grpc_load_balancing",
        "//src/core/load_balancing:child_policy_handler",
        "//src/core/load_balancing:priority",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/container:flat_hash_map",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/time",
    ],
)

grpc_cc_test(
    name = "dynamic_priority_test",
    srcs = [
        "dynamic_priority_test.cc",
    ],
    deps = [
        ":dynamic_priority",
        "//src/core:core_api",
        "//src/core:grpc_test_util",
        "//src/core:grpc_iomgr_test_util",
        "//src/core:grpc_client_channel_test_util",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/time",
        "@com_google_absl//absl/strings",
    ],
)
