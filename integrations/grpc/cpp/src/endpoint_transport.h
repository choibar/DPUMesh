#ifndef DPUMESH_GRPC_ENDPOINT_TRANSPORT_H
#define DPUMESH_GRPC_ENDPOINT_TRANSPORT_H

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <utility>

#include "absl/functional/function_ref.h"
#include "absl/status/status.h"
#include "absl/types/span.h"

namespace dpumesh::grpc {

// Queued receive bytes above which a sink asks its reactor to hold the native
// receive credit.
inline constexpr size_t kReceiveHighWaterBytes = 1024 * 1024;

// Writes every byte of a buffer whose length the caller has passed along.
using FillBuffer = absl::FunctionRef<void(uint8_t* destination)>;

// Result of handing one run of receives to a sink.
struct ReceiveOutcome {
  absl::Status status;
  // True while the sink holds more queued bytes than its high-water mark. The
  // reactor then keeps the receives' credit until a read drains the queue, and
  // the transport lands no further bytes on this connection.
  bool hold_credit = false;
};

// Receives one connection's events from its reactor: the gRPC endpoint, or a
// language binding through the stream C ABI. The reactor holds a sink weakly
// and locks it for each event, and never calls it while holding the
// connection's transmit lock.
class ConnectionSink {
 public:
  virtual ~ConnectionSink() = default;

  // Takes `length` received bytes, which `fill` writes. One call carries a
  // whole run of receives.
  virtual ReceiveOutcome OnIncomingData(size_t length, FillBuffer fill) = 0;
  ReceiveOutcome OnIncomingData(absl::Span<const uint8_t> bytes) {
    return OnIncomingData(bytes.size(), [bytes](uint8_t* destination) {
      std::memcpy(destination, bytes.data(), bytes.size());
    });
  }
  // Hands over `length` received bytes already in memory; `release(arg)` frees
  // them once the sink is done with them. The default copies them.
  virtual ReceiveOutcome OnIncomingBuffer(uint8_t* data, size_t length,
                                          void (*release)(void*), void* arg) {
    ReceiveOutcome outcome = OnIncomingData(absl::MakeConstSpan(data, length));
    release(arg);
    return outcome;
  }
  virtual void OnWritable() = 0;
  virtual void OnRemoteEof() = 0;
  virtual void OnTransportError(absl::Status status) = 0;
};

enum class PostCode {
  kAccepted,
  // No transmit credit: OnWritable follows once one returns.
  kWouldBlock,
  kFailed,
};

struct PostResult {
  PostCode code;
  absl::Status status;  // the failure of kFailed

  static PostResult Accepted() { return {PostCode::kAccepted, {}}; }
  static PostResult WouldBlock() { return {PostCode::kWouldBlock, {}}; }
  static PostResult Failed(absl::Status status) {
    return {PostCode::kFailed, std::move(status)};
  }
};

// One connection as its consumer sees it: the EventEngine endpoint or a stream
// binding. Post() runs on whichever thread writes: the writer's own or, after
// backpressure, the reactor that delivers OnWritable. No call invokes the sink
// inline.
class EndpointTransport {
 public:
  virtual ~EndpointTransport() = default;
  virtual void BindSink(std::weak_ptr<ConnectionSink> sink) = 0;
  virtual size_t MaxPostSize() const = 0;
  // Reserves `length` bytes of registered transmit space, has `fill` write them
  // and submits them, all under the connection's transmit lock, so `fill` must
  // not call into the transport. `fill` runs only when the result is kAccepted
  // or the submission failed.
  virtual PostResult Post(size_t length, FillBuffer fill) = 0;
  // Returns the receive credit withheld above the sink's high-water mark.
  virtual void ResumeReceive() = 0;
  virtual void Close() = 0;
};

}  // namespace dpumesh::grpc

#endif  // DPUMESH_GRPC_ENDPOINT_TRANSPORT_H
