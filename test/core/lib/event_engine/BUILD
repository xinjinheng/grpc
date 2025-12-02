# Copyright 2024 gRPC authors.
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

load("//bazel:grpc_build_system.bzl", "grpc_cc_test")

package(default_visibility = ["//visibility:public"])

licenses(["notice"])

grpc_cc_test(
    name = "ares_resolver_test",
    srcs = ["ares_resolver_test.cc"],
    deps = [
        "//src/core/lib/event_engine:ares_resolver",
        "//src/core/lib/event_engine:polled_fd_factory",
        "//src/core/lib/gprpp:ref_counted_ptr",
        "//src/core/lib/gprpp:time",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/time",
        "@com_google_googletest//:gtest_main",
    ],
)