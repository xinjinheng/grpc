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

#ifndef GRPC_SRC_CORE_TELEMETRY_DISTRIBUTED_TRACING_H
#define GRPC_SRC_CORE_TELEMETRY_DISTRIBUTED_TRACING_H

#include <grpc/support/port_platform.h>

#include <memory>
#include <string>
#include <unordered_map>

#include "src/core/call/message.h"
#include "src/core/call/metadata_batch.h"
#include "src/core/lib/channel/channel_args.h"
#include "src/core/lib/resource_quota/arena.h"
#include "src/core/telemetry/call_tracer.h"
#include "src/core/util/ref_counted_string.h"

#include "absl/status/status.h"
#include "absl/strings/string_view.h"

namespace grpc_core {

// Distributed tracing constants
constexpr absl::string_view kTraceIdMetadataKey = "grpc-trace-bin";
constexpr absl::string_view kSpanIdMetadataKey = "grpc-span-bin";
constexpr absl::string_view kParentSpanIdMetadataKey = "grpc-parent-span-bin";
constexpr absl::string_view kSampledMetadataKey = "grpc-sampled";

// Distributed tracing configuration
struct DistributedTracingConfig {
  bool enabled = false;
  double sampling_rate = 0.01;  // 1% sampling rate by default
  bool include_peer_info = true;
  bool include_message_sizes = true;
};

// Distributed tracing span
class DistributedTracingSpan {
 public:
  virtual ~DistributedTracingSpan() = default;

  // Record an annotation with optional attributes
  virtual void RecordAnnotation(absl::string_view annotation) = 0;
  virtual void RecordAnnotation(absl::string_view annotation,
                                const std::unordered_map<std::string, std::string>& attributes) = 0;

  // Add an attribute to the span
  virtual void AddAttribute(absl::string_view key, absl::string_view value) = 0;

  // Set the span status
  virtual void SetStatus(absl::Status status) = 0;

  // End the span
  virtual void End() = 0;

  // Getters
  virtual std::string TraceId() const = 0;
  virtual std::string SpanId() const = 0;
  virtual std::string ParentSpanId() const = 0;
  virtual bool IsSampled() const = 0;
};

// Distributed tracing tracer
class DistributedTracingTracer : public CallTracerAnnotationInterface {
 public:
  ~DistributedTracingTracer() override = default;

  // Create a new span for a call attempt
  virtual std::unique_ptr<DistributedTracingSpan> StartSpan(
      absl::string_view method,
      const MetadataBatch* initial_metadata = nullptr) = 0;

  // Get the current span
  virtual DistributedTracingSpan* CurrentSpan() const = 0;

  // Propagate tracing context from metadata
  virtual void PropagateContextFromMetadata(const MetadataBatch& metadata) = 0;

  // Inject tracing context into metadata
  virtual void InjectContextIntoMetadata(MetadataBatch* metadata) const = 0;

  // CallTracerAnnotationInterface implementation
  void RecordAnnotation(absl::string_view annotation) override = 0;
  void RecordAnnotation(const Annotation& annotation) override = 0;
  std::string TraceId() override = 0;
  std::string SpanId() override = 0;
  bool IsSampled() override = 0;
};

// Distributed tracing tracer factory
class DistributedTracingTracerFactory {
 public:
  virtual ~DistributedTracingTracerFactory() = default;

  // Create a new distributed tracing tracer for a client call
  virtual std::unique_ptr<DistributedTracingTracer> CreateClientTracer(
      const ChannelArgs& channel_args,
      absl::string_view method) = 0;

  // Create a new distributed tracing tracer for a server call
  virtual std::unique_ptr<DistributedTracingTracer> CreateServerTracer(
      const ChannelArgs& channel_args,
      const MetadataBatch& initial_metadata,
      absl::string_view method) = 0;

  // Get the global distributed tracing tracer factory
  static DistributedTracingTracerFactory* Get();

  // Register a global distributed tracing tracer factory
  static void RegisterGlobal(DistributedTracingTracerFactory* factory);

  // Parse distributed tracing configuration from channel args
  static DistributedTracingConfig ParseConfig(const ChannelArgs& channel_args);
};

// Client call tracer for distributed tracing
class DistributedTracingClientCallTracer : public ClientCallTracerInterface {
 public:
  explicit DistributedTracingClientCallTracer(
      std::unique_ptr<DistributedTracingTracer> tracer,
      absl::string_view method);
  ~DistributedTracingClientCallTracer() override;

  // ClientCallTracerInterface implementation
  CallAttemptTracer* StartNewAttempt(bool is_transparent_retry) override;
  void RecordAnnotation(absl::string_view annotation) override;
  void RecordAnnotation(const Annotation& annotation) override;
  std::string TraceId() override;
  std::string SpanId() override;
  bool IsSampled() override;

 private:
  std::unique_ptr<DistributedTracingTracer> tracer_;
  absl::string_view method_;
};

// Client call attempt tracer for distributed tracing
class DistributedTracingClientCallAttemptTracer 
    : public ClientCallTracerInterface::CallAttemptTracer {
 public:
  explicit DistributedTracingClientCallAttemptTracer(
      std::unique_ptr<DistributedTracingSpan> span,
      const DistributedTracingConfig& config);
  ~DistributedTracingClientCallAttemptTracer() override;

  // CallTracerInterface implementation
  void RecordSendInitialMetadata(grpc_metadata_batch* send_initial_metadata) override;
  void RecordSendTrailingMetadata(grpc_metadata_batch* send_trailing_metadata) override;
  void RecordSendMessage(const Message& send_message) override;
  void RecordSendCompressedMessage(const Message& send_compressed_message) override;
  void RecordReceivedInitialMetadata(grpc_metadata_batch* recv_initial_metadata) override;
  void RecordReceivedMessage(const Message& recv_message) override;
  void RecordReceivedDecompressedMessage(const Message& recv_decompressed_message) override;
  void RecordCancel(grpc_error_handle cancel_error) override;
  void RecordIncomingBytes(const TransportByteSize& transport_byte_size) override;
  void RecordOutgoingBytes(const TransportByteSize& transport_byte_size) override;
  std::shared_ptr<TcpCallTracer> StartNewTcpTrace() override;

  // ClientCallTracerInterface::CallAttemptTracer implementation
  void RecordReceivedTrailingMetadata(
      absl::Status status, grpc_metadata_batch* recv_trailing_metadata,
      const grpc_transport_stream_stats* transport_stream_stats) override;
  void RecordEnd() override;
  void SetOptionalLabel(OptionalLabelKey key, RefCountedStringValue value) override;

  // CallTracerAnnotationInterface implementation
  void RecordAnnotation(absl::string_view annotation) override;
  void RecordAnnotation(const Annotation& annotation) override;
  std::string TraceId() override;
  std::string SpanId() override;
  bool IsSampled() override;

 private:
  std::unique_ptr<DistributedTracingSpan> span_;
  DistributedTracingConfig config_;
  bool is_ended_ = false;
};

// Server call tracer for distributed tracing
class DistributedTracingServerCallTracer : public ServerCallTracerInterface {
 public:
  explicit DistributedTracingServerCallTracer(
      std::unique_ptr<DistributedTracingTracer> tracer,
      const DistributedTracingConfig& config);
  ~DistributedTracingServerCallTracer() override;

  // CallTracerInterface implementation
  void RecordSendInitialMetadata(grpc_metadata_batch* send_initial_metadata) override;
  void RecordSendTrailingMetadata(grpc_metadata_batch* send_trailing_metadata) override;
  void RecordSendMessage(const Message& send_message) override;
  void RecordSendCompressedMessage(const Message& send_compressed_message) override;
  void RecordReceivedInitialMetadata(grpc_metadata_batch* recv_initial_metadata) override;
  void RecordReceivedMessage(const Message& recv_message) override;
  void RecordReceivedDecompressedMessage(const Message& recv_decompressed_message) override;
  void RecordCancel(grpc_error_handle cancel_error) override;
  void RecordIncomingBytes(const TransportByteSize& transport_byte_size) override;
  void RecordOutgoingBytes(const TransportByteSize& transport_byte_size) override;
  std::shared_ptr<TcpCallTracer> StartNewTcpTrace() override;

  // ServerCallTracerInterface implementation
  void RecordReceivedTrailingMetadata(grpc_metadata_batch* recv_trailing_metadata) override;
  void RecordEnd(const grpc_call_final_info* final_info) override;

  // CallTracerAnnotationInterface implementation
  void RecordAnnotation(absl::string_view annotation) override;
  void RecordAnnotation(const Annotation& annotation) override;
  std::string TraceId() override;
  std::string SpanId() override;
  bool IsSampled() override;

 private:
  std::unique_ptr<DistributedTracingTracer> tracer_;
  DistributedTracingConfig config_;
  bool is_ended_ = false;
};

// Server call tracer factory for distributed tracing
class DistributedTracingServerCallTracerFactory : public ServerCallTracerFactory {
 public:
  ~DistributedTracingServerCallTracerFactory() override;

  // ServerCallTracerFactory implementation
  ServerCallTracerInterface* CreateNewServerCallTracer(
      Arena* arena, const ChannelArgs& channel_args) override;
  bool IsServerTraced(const ChannelArgs& channel_args) override;

  // Register the factory
  static void Register();

 private:
  static bool IsEnabled(const ChannelArgs& channel_args);
};

}  // namespace grpc_core

#endif  // GRPC_SRC_CORE_TELEMETRY_DISTRIBUTED_TRACING_H
