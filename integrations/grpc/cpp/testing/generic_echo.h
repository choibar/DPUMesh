#ifndef DPUMESH_GRPC_TESTING_GENERIC_ECHO_H
#define DPUMESH_GRPC_TESTING_GENERIC_ECHO_H

// A unary echo without protobuf: a message is its raw bytes.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <string>
#include <utility>
#include <vector>

#include <grpcpp/client_context.h>
#include <grpcpp/generic/callback_generic_service.h>
#include <grpcpp/generic/generic_stub.h>
#include <grpcpp/support/byte_buffer.h>
#include <grpcpp/support/slice.h>

namespace dpumesh::grpc::testing {

inline ::grpc::ByteBuffer ToBuffer(const std::string& bytes) {
  const ::grpc::Slice slice(bytes);
  return ::grpc::ByteBuffer(&slice, 1);
}

inline bool FromBuffer(const ::grpc::ByteBuffer& buffer, std::string* bytes) {
  std::vector<::grpc::Slice> slices;
  if (!buffer.Dump(&slices).ok()) return false;
  bytes->clear();
  for (const ::grpc::Slice& slice : slices) {
    bytes->append(reinterpret_cast<const char*>(slice.begin()), slice.size());
  }
  return true;
}

// Answers each call to `method` with its request.
class EchoService final : public ::grpc::CallbackGenericService {
 public:
  explicit EchoService(std::string method) : method_(std::move(method)) {}

  // Calls that ended with their response sent.
  int64_t served() const { return served_.load(std::memory_order_relaxed); }

 private:
  class Call final : public ::grpc::ServerGenericBidiReactor {
   public:
    Call(EchoService* service, ::grpc::GenericCallbackServerContext* context)
        : service_(service), context_(context) {
      if (context->method() == service->method_) {
        StartRead(&message_);
      } else {
        Finish({::grpc::StatusCode::UNIMPLEMENTED, "unknown method"});
      }
    }
    void OnReadDone(bool ok) override {
      if (ok) {
        answered_ = true;
        StartWriteAndFinish(&message_, {}, ::grpc::Status::OK);
      } else {
        Finish({::grpc::StatusCode::INVALID_ARGUMENT, "no request"});
      }
    }
    void OnDone() override {
      if (answered_ && !context_->IsCancelled()) {
        service_->served_.fetch_add(1, std::memory_order_relaxed);
      }
      delete this;
    }

   private:
    EchoService* const service_;
    ::grpc::GenericCallbackServerContext* const context_;
    ::grpc::ByteBuffer message_;
    bool answered_ = false;
  };

  ::grpc::ServerGenericBidiReactor* CreateReactor(
      ::grpc::GenericCallbackServerContext* context) override {
    return new Call(this, context);
  }

  const std::string method_;
  std::atomic<int64_t> served_{0};
};

// Calls the echo and waits. An OK status means the response equals `payload`.
inline ::grpc::Status CallEcho(::grpc::GenericStub* stub,
                               const std::string& method,
                               const std::string& payload,
                               std::chrono::nanoseconds timeout) {
  ::grpc::ClientContext context;
  context.set_deadline(
      std::chrono::system_clock::now() +
      std::chrono::duration_cast<std::chrono::system_clock::duration>(timeout));
  const ::grpc::ByteBuffer request = ToBuffer(payload);
  ::grpc::ByteBuffer response;
  std::promise<::grpc::Status> done;
  stub->UnaryCall(
      &context, method, ::grpc::StubOptions(), &request, &response,
      [&done](::grpc::Status status) { done.set_value(std::move(status)); });
  const ::grpc::Status status = done.get_future().get();
  if (!status.ok()) return status;
  std::string echoed;
  if (!FromBuffer(response, &echoed) || echoed != payload) {
    return {::grpc::StatusCode::DATA_LOSS, "payload mismatch"};
  }
  return status;
}

}  // namespace dpumesh::grpc::testing

#endif  // DPUMESH_GRPC_TESTING_GENERIC_ECHO_H
