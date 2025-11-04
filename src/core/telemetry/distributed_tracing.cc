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

#include "src/core/telemetry/distributed_tracing.h"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <memory>
#include <random>
#include <string>
#include <unordered_map>
#include <vector>

#include "src/core/lib/channel/channel_args.h"
#include "src/core/lib/config/core_configuration.h"
#include "src/core/lib/gprpp/memory.h"
#include "src/core/lib/gprpp/sync.h"
#include "src/core/lib/iomgr/error.h"
#include "src/core/lib/iomgr/iomgr_fwd.h"
#include "src/core/lib/surface/api_trace.h"
#include "src/core/lib/transport/metadata_batch.h"

#include "absl/base/thread_annotations.h"
#include "absl/random/random.h"
#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "absl/time/time.h"

namespace grpc_core {

// Global tracer factory
ABSL_CONST_INIT static DistributedTracingTracerFactory* g_tracer_factory = nullptr;
ABSL_CONST_INIT static Mutex g_tracer_factory_mutex;

// DistributedTracingConfig implementation
DistributedTracingConfig DistributedTracingTracerFactory::ParseConfig(
    const ChannelArgs& channel_args) {
  DistributedTracingConfig config;
  config.enabled = channel_args.GetBool(GRPC_ARG_ENABLE_DISTRIBUTED_TRACING).value_or(false);
  config.sampling_rate = channel_args.GetDouble(GRPC_ARG_DISTRIBUTED_TRACING_SAMPLING_RATE).value_or(0.01);
  config.include_peer_info = channel_args.GetBool(GRPC_ARG_DISTRIBUTED_TRACING_INCLUDE_PEER_INFO).value_or(true);
  config.include_message_sizes = channel_args.GetBool(GRPC_ARG_DISTRIBUTED_TRACING_INCLUDE_MESSAGE_SIZES).value_or(true);
  return config;
}

// DistributedTracingTracerFactory implementation
DistributedTracingTracerFactory* DistributedTracingTracerFactory::Get() {
  MutexLock lock(&g_tracer_factory_mutex);
  return g_tracer_factory;
}

void DistributedTracingTracerFactory::RegisterGlobal(DistributedTracingTracerFactory* factory) {
  MutexLock lock(&g_tracer_factory_mutex);
  if (g_tracer_factory != nullptr) {
    gpr_log(GPR_ERROR, "DistributedTracingTracerFactory already registered");
    return;
  }
  g_tracer_factory = factory;
}

// Implementation of a concrete distributed tracing span
class ConcreteDistributedTracingSpan : public DistributedTracingSpan {
 public:
  ConcreteDistributedTracingSpan(std::string trace_id, std::string span_id,
                                 std::string parent_span_id, bool is_sampled)
      : trace_id_(std::move(trace_id)),
        span_id_(std::move(span_id)),
        parent_span_id_(std::move(parent_span_id)),
        is_sampled_(is_sampled) {
    start_time_ = absl::Now();
  }

  ~ConcreteDistributedTracingSpan() override {
    if (!is_ended_) {
      End();
    }
  }

  void RecordAnnotation(absl::string_view annotation) override {
    if (!is_sampled_) return;
    annotations_.emplace_back(annotation, absl::Now());
  }

  void RecordAnnotation(absl::string_view annotation,
                        const std::unordered_map<std::string, std::string>& attributes) override {
    if (!is_sampled_) return;
    AnnotationWithAttributes ann;
    ann.annotation = annotation;
    ann.attributes = attributes;
    ann.timestamp = absl::Now();
    annotations_with_attributes_.emplace_back(std::move(ann));
  }

  void AddAttribute(absl::string_view key, absl::string_view value) override {
    if (!is_sampled_) return;
    attributes_[std::string(key)] = std::string(value);
  }

  void SetStatus(absl::Status status) override {
    status_ = status;
  }

  void End() override {
    if (!is_sampled_ || is_ended_) return;
    end_time_ = absl::Now();
    is_ended_ = true;
    // Here we would typically report the span to a tracing backend
    // For now, we'll just log it
    LogSpan();
  }

  std::string TraceId() const override {
    return trace_id_;
  }

  std::string SpanId() const override {
    return span_id_;
  }

  std::string ParentSpanId() const override {
    return parent_span_id_;
  }

  bool IsSampled() const override {
    return is_sampled_;
  }

 private:
  struct Annotation {
    Annotation(absl::string_view annotation, absl::Time timestamp)
        : annotation(annotation), timestamp(timestamp) {}
    std::string annotation;
    absl::Time timestamp;
  };

  struct AnnotationWithAttributes {
    std::string annotation;
    std::unordered_map<std::string, std::string> attributes;
    absl::Time timestamp;
  };

  void LogSpan() {
    std::string log_message = absl::StrCat("Span completed: ",
                                           "trace_id=", trace_id_,
                                           ", span_id=", span_id_,
                                           ", parent_span_id=", parent_span_id_,
                                           ", duration=", absl::ToDoubleSeconds(end_time_ - start_time_), "s");
    if (!status_.ok()) {
      log_message = absl::StrCat(log_message, ", status=", status_.ToString());
    }
    gpr_log(GPR_INFO, "%s", log_message.c_str());
    // Log annotations if present
    if (!annotations_.empty()) {
      for (const auto& ann : annotations_) {
        gpr_log(GPR_INFO, "  Annotation: %s at %.6f",
                ann.annotation.c_str(),
                absl::ToDoubleSeconds(ann.timestamp - start_time_));
      }
    }
    if (!annotations_with_attributes_.empty()) {
      for (const auto& ann : annotations_with_attributes_) {
        std::string attributes_str;
        for (const auto& attr : ann.attributes) {
          attributes_str += absl::StrCat(attr.first, "=", attr.second, ", ");
        }
        if (!attributes_str.empty()) {
          attributes_str.pop_back();
          attributes_str.pop_back();
        }
        gpr_log(GPR_INFO, "  Annotation: %s {%s} at %.6f",
                ann.annotation.c_str(),
                attributes_str.c_str(),
                absl::ToDoubleSeconds(ann.timestamp - start_time_));
      }
    }
  }

  std::string trace_id_;
  std::string span_id_;
  std::string parent_span_id_;
  bool is_sampled_;
  absl::Time start_time_;
  absl::Time end_time_;
  bool is_ended_ = false;
  absl::Status status_;
  std::vector<Annotation> annotations_;
  std::vector<AnnotationWithAttributes> annotations_with_attributes_;
  std::unordered_map<std::string, std::string> attributes_;
};

// Implementation of a concrete distributed tracing tracer
class ConcreteDistributedTracingTracer : public DistributedTracingTracer {
 public:
  explicit ConcreteDistributedTracingTracer(const DistributedTracingConfig& config)
      : config_(config) {
    if (config_.enabled) {
      // Initialize random number generator for sampling
      absl::BitGen* generator = GetRandomGenerator();
      is_sampled_ = absl::Bernoulli(*generator, config_.sampling_rate);
      if (is_sampled_) {
        trace_id_ = GenerateTraceId();
        span_id_ = GenerateSpanId();
      }
    }
  }

  ~ConcreteDistributedTracingTracer() override = default;

  std::unique_ptr<DistributedTracingSpan> StartSpan(
      absl::string_view method,
      const MetadataBatch* initial_metadata = nullptr) override {
    std::string parent_span_id;
    if (initial_metadata != nullptr) {
      // Try to extract parent span ID from metadata
      auto span_id_metadata = initial_metadata->get_pointer(kSpanIdMetadataKey);
      if (span_id_metadata != nullptr) {
        parent_span_id = std::string(span_id_metadata->as_string_view());
      }
    }
    std::unique_ptr<ConcreteDistributedTracingSpan> span = 
        absl::make_unique<ConcreteDistributedTracingSpan>(
            trace_id_,
            GenerateSpanId(),
            parent_span_id,
            is_sampled_);
    span->AddAttribute("method", method);
    current_span_ = span.get();
    return span;
  }

  DistributedTracingSpan* CurrentSpan() const override {
    return current_span_;
  }

  void PropagateContextFromMetadata(const MetadataBatch& metadata) override {
    if (!config_.enabled) return;
    // Extract tracing context from metadata
    auto trace_id_metadata = metadata.get_pointer(kTraceIdMetadataKey);
    if (trace_id_metadata != nullptr) {
      trace_id_ = std::string(trace_id_metadata->as_string_view());
    }
    auto span_id_metadata = metadata.get_pointer(kSpanIdMetadataKey);
    if (span_id_metadata != nullptr) {
      span_id_ = std::string(span_id_metadata->as_string_view());
    }
    auto sampled_metadata = metadata.get_pointer(kSampledMetadataKey);
    if (sampled_metadata != nullptr) {
      is_sampled_ = (std::string(sampled_metadata->as_string_view()) == "1");
    }
  }

  void InjectContextIntoMetadata(MetadataBatch* metadata) const override {
    if (!config_.enabled || !is_sampled_) return;
    // Inject tracing context into metadata
    if (!trace_id_.empty()) {
      metadata->Set(MetadataKey::FromStaticSlice(kTraceIdMetadataKey),
                    Slice::FromCopiedString(trace_id_));
    }
    if (!span_id_.empty()) {
      metadata->Set(MetadataKey::FromStaticSlice(kSpanIdMetadataKey),
                    Slice::FromCopiedString(span_id_));
    }
    metadata->Set(MetadataKey::FromStaticSlice(kSampledMetadataKey),
                  Slice::FromCopiedString(is_sampled_ ? "1" : "0"));
  }

  void RecordAnnotation(absl::string_view annotation) override {
    if (current_span_ != nullptr) {
      current_span_->RecordAnnotation(annotation);
    }
  }

  void RecordAnnotation(const Annotation& annotation) override {
    if (current_span_ != nullptr) {
      current_span_->RecordAnnotation(annotation.text());
    }
  }

  std::string TraceId() override {
    return trace_id_;
  }

  std::string SpanId() override {
    return span_id_;
  }

  bool IsSampled() override {
    return is_sampled_;
  }

 private:
  // Get or create a thread-local random number generator
  absl::BitGen* GetRandomGenerator() {
    static thread_local absl::BitGen generator;
    return &generator;
  }

  // Generate a random trace ID (16 bytes, hex-encoded)
  std::string GenerateTraceId() {
    absl::BitGen* generator = GetRandomGenerator();
    uint8_t bytes[16];
    for (int i = 0; i < 16; ++i) {
      bytes[i] = absl::Uniform<uint8_t>(*generator);
    }
    return HexEncode(bytes, 16);
  }

  // Generate a random span ID (8 bytes, hex-encoded)
  std::string GenerateSpanId() {
    absl::BitGen* generator = GetRandomGenerator();
    uint8_t bytes[8];
    for (int i = 0; i < 8; ++i) {
      bytes[i] = absl::Uniform<uint8_t>(*generator);
    }
    return HexEncode(bytes, 8);
  }

  // Hex encode a byte array
  std::string HexEncode(const uint8_t* bytes, size_t length) {
    static const char* hex_chars = "0123456789abcdef";
    std::string result;
    result.reserve(length * 2);
    for (size_t i = 0; i < length; ++i) {
      result.push_back(hex_chars[(bytes[i] >> 4) & 0xf]);
      result.push_back(hex_chars[bytes[i] & 0xf]);
    }
    return result;
  }

  DistributedTracingConfig config_;
  std::string trace_id_;
  std::string span_id_;
  bool is_sampled_ = false;
  DistributedTracingSpan* current_span_ = nullptr;
};

// DistributedTracingClientCallTracer implementation
DistributedTracingClientCallTracer::DistributedTracingClientCallTracer(
    std::unique_ptr<DistributedTracingTracer> tracer,
    absl::string_view method)
    : tracer_(std::move(tracer)),
      method_(method) {
}

DistributedTracingClientCallTracer::~DistributedTracingClientCallTracer() {
}

ClientCallTracerInterface::CallAttemptTracer* 
DistributedTracingClientCallTracer::StartNewAttempt(bool is_transparent_retry) {
  // Start a new span for this attempt
  std::unique_ptr<DistributedTracingSpan> span = tracer_->StartSpan(method_);
  // Get the configuration
  const ChannelArgs channel_args;
  DistributedTracingConfig config = 
      DistributedTracingTracerFactory::ParseConfig(channel_args);
  // Create a new attempt tracer
  auto attempt_tracer = absl::make_unique<DistributedTracingClientCallAttemptTracer>(
      std::move(span),
      config);
  return attempt_tracer.release();
}

void DistributedTracingClientCallTracer::RecordAnnotation(absl::string_view annotation) {
  tracer_->RecordAnnotation(annotation);
}

void DistributedTracingClientCallTracer::RecordAnnotation(const Annotation& annotation) {
  tracer_->RecordAnnotation(annotation);
}

std::string DistributedTracingClientCallTracer::TraceId() {
  return tracer_->TraceId();
}

std::string DistributedTracingClientCallTracer::SpanId() {
  return tracer_->SpanId();
}

bool DistributedTracingClientCallTracer::IsSampled() {
  return tracer_->IsSampled();
}

// DistributedTracingClientCallAttemptTracer implementation
DistributedTracingClientCallAttemptTracer::DistributedTracingClientCallAttemptTracer(
    std::unique_ptr<DistributedTracingSpan> span,
    const DistributedTracingConfig& config)
    : span_(std::move(span)),
      config_(config) {
}

DistributedTracingClientCallAttemptTracer::~DistributedTracingClientCallAttemptTracer() {
  if (!is_ended_) {
    End();
  }
}

void DistributedTracingClientCallAttemptTracer::RecordSendInitialMetadata(
    grpc_metadata_batch* send_initial_metadata) {
  if (!span_->IsSampled()) return;
  // Convert to MetadataBatch to access more easily
  MetadataBatch* metadata = static_cast<MetadataBatch*>(send_initial_metadata);
  // Inject tracing context into metadata
  if (metadata != nullptr) {
    // Create a simple tracer to inject context
    ConcreteDistributedTracingTracer tracer(config_);
    tracer.InjectContextIntoMetadata(metadata);
  }
  span_->RecordAnnotation("Sent initial metadata");
}

void DistributedTracingClientCallAttemptTracer::RecordSendTrailingMetadata(
    grpc_metadata_batch* send_trailing_metadata) {
  if (!span_->IsSampled()) return;
  span_->RecordAnnotation("Sent trailing metadata");
}

void DistributedTracingClientCallAttemptTracer::RecordSendMessage(
    const Message& send_message) {
  if (!span_->IsSampled()) return;
  std::string annotation = "Sent message";
  if (config_.include_message_sizes) {
    annotation = absl::StrCat(annotation, ", size=", send_message.Length());
  }
  span_->RecordAnnotation(annotation);
}

void DistributedTracingClientCallAttemptTracer::RecordSendCompressedMessage(
    const Message& send_compressed_message) {
  if (!span_->IsSampled()) return;
  std::string annotation = "Sent compressed message";
  if (config_.include_message_sizes) {
    annotation = absl::StrCat(annotation, ", size=", send_compressed_message.Length());
  }
  span_->RecordAnnotation(annotation);
}

void DistributedTracingClientCallAttemptTracer::RecordReceivedInitialMetadata(
    grpc_metadata_batch* recv_initial_metadata) {
  if (!span_->IsSampled()) return;
  span_->RecordAnnotation("Received initial metadata");
  // Extract and record peer information if configured
  if (config_.include_peer_info && recv_initial_metadata != nullptr) {
    MetadataBatch* metadata = static_cast<MetadataBatch*>(recv_initial_metadata);
    auto peer_metadata = metadata->get_pointer(GRPC_MDKEY_PEER);
    if (peer_metadata != nullptr) {
      span_->AddAttribute("peer", peer_metadata->as_string_view());
    }
  }
}

void DistributedTracingClientCallAttemptTracer::RecordReceivedMessage(
    const Message& recv_message) {
  if (!span_->IsSampled()) return;
  std::string annotation = "Received message";
  if (config_.include_message_sizes) {
    annotation = absl::StrCat(annotation, ", size=", recv_message.Length());
  }
  span_->RecordAnnotation(annotation);
}

void DistributedTracingClientCallAttemptTracer::RecordReceivedDecompressedMessage(
    const Message& recv_decompressed_message) {
  if (!span_->IsSampled()) return;
  std::string annotation = "Received decompressed message";
  if (config_.include_message_sizes) {
    annotation = absl::StrCat(annotation, ", size=", recv_decompressed_message.Length());
  }
  span_->RecordAnnotation(annotation);
}

void DistributedTracingClientCallAttemptTracer::RecordCancel(
    grpc_error_handle cancel_error) {
  if (!span_->IsSampled()) return;
  span_->RecordAnnotation(absl::StrCat("Call cancelled: ", grpc_error_std_string(cancel_error)));
  span_->SetStatus(absl::CancelledError());
}

void DistributedTracingClientCallAttemptTracer::RecordIncomingBytes(
    const TransportByteSize& transport_byte_size) {
  if (!span_->IsSampled()) return;
  if (config_.include_message_sizes) {
    span_->RecordAnnotation(absl::StrCat("Received bytes: ", transport_byte_size.length));
  }
}

void DistributedTracingClientCallAttemptTracer::RecordOutgoingBytes(
    const TransportByteSize& transport_byte_size) {
  if (!span_->IsSampled()) return;
  if (config_.include_message_sizes) {
    span_->RecordAnnotation(absl::StrCat("Sent bytes: ", transport_byte_size.length));
  }
}

std::shared_ptr<TcpCallTracer> DistributedTracingClientCallAttemptTracer::StartNewTcpTrace() {
  // We could implement TCP level tracing here if needed
  return nullptr;
}

void DistributedTracingClientCallAttemptTracer::RecordReceivedTrailingMetadata(
    absl::Status status, grpc_metadata_batch* recv_trailing_metadata,
    const grpc_transport_stream_stats* transport_stream_stats) {
  if (!span_->IsSampled()) return;
  span_->RecordAnnotation("Received trailing metadata");
  span_->SetStatus(status);
  // Record additional stream statistics if available
  if (transport_stream_stats != nullptr) {
    span_->AddAttribute("sent_bytes", absl::StrCat(transport_stream_stats->outgoing.bytes_total));
    span_->AddAttribute("received_bytes", absl::StrCat(transport_stream_stats->incoming.bytes_total));
    span_->AddAttribute("sent_messages", absl::StrCat(transport_stream_stats->outgoing.message_count));
    span_->AddAttribute("received_messages", absl::StrCat(transport_stream_stats->incoming.message_count));
  }
}

void DistributedTracingClientCallAttemptTracer::RecordEnd() {
  if (!span_->IsSampled() || is_ended_) return;
  span_->End();
  is_ended_ = true;
}

void DistributedTracingClientCallAttemptTracer::SetOptionalLabel(
    OptionalLabelKey key, RefCountedStringValue value) {
  if (!span_->IsSampled()) return;
  std::string key_str;
  switch (key) {
    case OptionalLabelKey::kAuthority: key_str = "authority";
      break;
    case OptionalLabelKey::kPath: key_str = "path";
      break;
    case OptionalLabelKey::kMethod: key_str = "method";
      break;
    case OptionalLabelKey::kStatus: key_str = "status";
      break;
  }
  span_->AddAttribute(key_str, value.get());
}

void DistributedTracingClientCallAttemptTracer::RecordAnnotation(absl::string_view annotation) {
  if (span_ != nullptr) {
    span_->RecordAnnotation(annotation);
  }
}

void DistributedTracingClientCallAttemptTracer::RecordAnnotation(const Annotation& annotation) {
  if (span_ != nullptr) {
    span_->RecordAnnotation(annotation.text());
  }
}

std::string DistributedTracingClientCallAttemptTracer::TraceId() {
  return span_ != nullptr ? span_->TraceId() : "";
}

std::string DistributedTracingClientCallAttemptTracer::SpanId() {
  return span_ != nullptr ? span_->SpanId() : "";
}

bool DistributedTracingClientCallAttemptTracer::IsSampled() {
  return span_ != nullptr && span_->IsSampled();
}

// DistributedTracingServerCallTracer implementation
DistributedTracingServerCallTracer::DistributedTracingServerCallTracer(
    std::unique_ptr<DistributedTracingTracer> tracer,
    const DistributedTracingConfig& config)
    : tracer_(std::move(tracer)),
      config_(config) {
}

DistributedTracingServerCallTracer::~DistributedTracingServerCallTracer() {
  if (!is_ended_) {
    End(nullptr);
  }
}

void DistributedTracingServerCallTracer::RecordSendInitialMetadata(
    grpc_metadata_batch* send_initial_metadata) {
  if (!tracer_->IsSampled()) return;
  tracer_->RecordAnnotation("Sent initial metadata");
}

void DistributedTracingServerCallTracer::RecordSendTrailingMetadata(
    grpc_metadata_batch* send_trailing_metadata) {
  if (!tracer_->IsSampled()) return;
  tracer_->RecordAnnotation("Sent trailing metadata");
}

void DistributedTracingServerCallTracer::RecordSendMessage(
    const Message& send_message) {
  if (!tracer_->IsSampled()) return;
  std::string annotation = "Sent message";
  if (config_.include_message_sizes) {
    annotation = absl::StrCat(annotation, ", size=", send_message.Length());
  }
  tracer_->RecordAnnotation(annotation);
}

void DistributedTracingServerCallTracer::RecordSendCompressedMessage(
    const Message& send_compressed_message) {
  if (!tracer_->IsSampled()) return;
  std::string annotation = "Sent compressed message";
  if (config_.include_message_sizes) {
    annotation = absl::StrCat(annotation, ", size=", send_compressed_message.Length());
  }
  tracer_->RecordAnnotation(annotation);
}

void DistributedTracingServerCallTracer::RecordReceivedInitialMetadata(
    grpc_metadata_batch* recv_initial_metadata) {
  if (!tracer_->IsSampled()) return;
  tracer_->RecordAnnotation("Received initial metadata");
  // Propagate context from metadata
  if (recv_initial_metadata != nullptr) {
    MetadataBatch* metadata = static_cast<MetadataBatch*>(recv_initial_metadata);
    tracer_->PropagateContextFromMetadata(*metadata);
    // Extract and record peer information if configured
    if (config_.include_peer_info) {
      auto peer_metadata = metadata->get_pointer(GRPC_MDKEY_PEER);
      if (peer_metadata != nullptr) {
        tracer_->CurrentSpan()->AddAttribute("peer", peer_metadata->as_string_view());
      }
    }
  }
}

void DistributedTracingServerCallTracer::RecordReceivedMessage(
    const Message& recv_message) {
  if (!tracer_->IsSampled()) return;
  std::string annotation = "Received message";
  if (config_.include_message_sizes) {
    annotation = absl::StrCat(annotation, ", size=", recv_message.Length());
  }
  tracer_->RecordAnnotation(annotation);
}

void DistributedTracingServerCallTracer::RecordReceivedDecompressedMessage(
    const Message& recv_decompressed_message) {
  if (!tracer_->IsSampled()) return;
  std::string annotation = "Received decompressed message";
  if (config_.include_message_sizes) {
    annotation = absl::StrCat(annotation, ", size=", recv_decompressed_message.Length());
  }
  tracer_->RecordAnnotation(annotation);
}

void DistributedTracingServerCallTracer::RecordCancel(
    grpc_error_handle cancel_error) {
  if (!tracer_->IsSampled()) return;
  tracer_->RecordAnnotation(absl::StrCat("Call cancelled: ", grpc_error_std_string(cancel_error)));
  if (tracer_->CurrentSpan() != nullptr) {
    tracer_->CurrentSpan()->SetStatus(absl::CancelledError());
  }
}

void DistributedTracingServerCallTracer::RecordIncomingBytes(
    const TransportByteSize& transport_byte_size) {
  if (!tracer_->IsSampled()) return;
  if (config_.include_message_sizes) {
    tracer_->RecordAnnotation(absl::StrCat("Received bytes: ", transport_byte_size.length));
  }
}

void DistributedTracingServerCallTracer::RecordOutgoingBytes(
    const TransportByteSize& transport_byte_size) {
  if (!tracer_->IsSampled()) return;
  if (config_.include_message_sizes) {
    tracer_->RecordAnnotation(absl::StrCat("Sent bytes: ", transport_byte_size.length));
  }
}

std::shared_ptr<TcpCallTracer> DistributedTracingServerCallTracer::StartNewTcpTrace() {
  // We could implement TCP level tracing here if needed
  return nullptr;
}

void DistributedTracingServerCallTracer::RecordReceivedTrailingMetadata(
    grpc_metadata_batch* recv_trailing_metadata) {
  if (!tracer_->IsSampled()) return;
  tracer_->RecordAnnotation("Received trailing metadata");
}

void DistributedTracingServerCallTracer::RecordEnd(const grpc_call_final_info* final_info) {
  if (!tracer_->IsSampled() || is_ended_) return;
  if (tracer_->CurrentSpan() != nullptr) {
    // Set status from final info
    if (final_info != nullptr) {
      absl::Status status = absl::Status(static_cast<absl::StatusCode>(final_info->final_status),
                                         final_info->error_message != nullptr ? final_info->error_message : "");
      tracer_->CurrentSpan()->SetStatus(status);
      // Record additional stream statistics if available
      if (final_info->stats != nullptr) {
        tracer_->CurrentSpan()->AddAttribute("sent_bytes", absl::StrCat(final_info->stats->outgoing.bytes_total));
        tracer_->CurrentSpan()->AddAttribute("received_bytes", absl::StrCat(final_info->stats->incoming.bytes_total));
        tracer_->CurrentSpan()->AddAttribute("sent_messages", absl::StrCat(final_info->stats->outgoing.message_count));
        tracer_->CurrentSpan()->AddAttribute("received_messages", absl::StrCat(final_info->stats->incoming.message_count));
      }
    }
    tracer_->CurrentSpan()->End();
  }
  is_ended_ = true;
}

void DistributedTracingServerCallTracer::RecordAnnotation(absl::string_view annotation) {
  tracer_->RecordAnnotation(annotation);
}

void DistributedTracingServerCallTracer::RecordAnnotation(const Annotation& annotation) {
  tracer_->RecordAnnotation(annotation);
}

std::string DistributedTracingServerCallTracer::TraceId() {
  return tracer_->TraceId();
}

std::string DistributedTracingServerCallTracer::SpanId() {
  return tracer_->SpanId();
}

bool DistributedTracingServerCallTracer::IsSampled() {
  return tracer_->IsSampled();
}

// DistributedTracingServerCallTracerFactory implementation
DistributedTracingServerCallTracerFactory::~DistributedTracingServerCallTracerFactory() {
}

ServerCallTracerInterface* 
DistributedTracingServerCallTracerFactory::CreateNewServerCallTracer(
    Arena* arena, const ChannelArgs& channel_args) {
  if (!IsEnabled(channel_args)) {
    return nullptr;
  }
  // Create a distributed tracing tracer
  DistributedTracingConfig config = 
      DistributedTracingTracerFactory::ParseConfig(channel_args);
  auto tracer = absl::make_unique<ConcreteDistributedTracingTracer>(config);
  // Start a new span for the server call
  auto span = tracer->StartSpan("unknown_method");
  // Create a server call tracer
  auto server_tracer = arena->New<DistributedTracingServerCallTracer>(
      std::move(tracer),
      config);
  return server_tracer;
}

bool DistributedTracingServerCallTracerFactory::IsServerTraced(
    const ChannelArgs& channel_args) {
  return IsEnabled(channel_args);
}

bool DistributedTracingServerCallTracerFactory::IsEnabled(
    const ChannelArgs& channel_args) {
  return channel_args.GetBool(GRPC_ARG_ENABLE_DISTRIBUTED_TRACING).value_or(false);
}

void DistributedTracingServerCallTracerFactory::Register() {
  // Register the server call tracer factory
  ServerCallTracerFactory::RegisterGlobal(
      absl::make_unique<DistributedTracingServerCallTracerFactory>());
}

}  // namespace grpc_core
