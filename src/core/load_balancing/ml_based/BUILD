# Copyright 2023 gRPC authors.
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

load("//bazel:grpc_build_system.bzl", "grpc_cc_library")

grpc_cc_library(
    name = "ml_based",
    srcs = ["ml_based.cc"],
    hdrs = ["ml_based.h"],
    deps = [
        "//src/core:address_utils",
        "//src/core:channel_args",
        "//src/core:channel_stack_builder",
        "//src/core:debug",
        "//src/core:gprpp",
        "//src/core:iomgr",
        "//src/core:lb_policy",
        "//src/core:lb_policy_factory",
        "//src/core:lb_policy_registry",
        "//src/core:resolver",
        "//src/core:service_config",
        "//src/core:transport",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings",
    ],
    visibility = ["//src/core:__pkg__"],
)
