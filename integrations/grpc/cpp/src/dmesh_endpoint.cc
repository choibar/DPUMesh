#include "dmesh_endpoint.h"

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

#include <grpc/event_engine/internal/memory_allocator_impl.h>
#include <grpc/event_engine/memory_request.h>
#include <grpc/event_engine/slice.h>
#include <grpc/event_engine/slice_buffer.h>
#include <grpc/slice.h>

#include "absl/strings/str_cat.h"

namespace dpumesh::grpc {
namespace {

using Callback = absl::AnyInvocable<void(absl::Status)>;
using EventEngine = grpc_event_engine::experimental::EventEngine;
using MemoryAllocator = grpc_event_engine::experimental::MemoryAllocator;
using MemoryRequest = grpc_event_engine::experimental::MemoryRequest;
using Slice = grpc_event_engine::experimental::Slice;
using SliceBuffer = grpc_event_engine::experimental::SliceBuffer;

// Posts one pass over a write issues before it lets the reactor take the
// endpoint lock.
constexpr int kPostsPerPass = 16;

struct PendingRead {
  Callback callback;
  SliceBuffer* buffer;
};

// A write under way: the cursor stands at its first unposted byte.
struct PendingWrite {
  PendingWrite(Callback callback, SliceBuffer* data)
      : callback(std::move(callback)), data(data), unposted(data->Length()) {}

  // Copies the next `length` bytes to `destination`.
  void CopyNext(uint8_t* destination, size_t length) {
    unposted -= length;
    while (length > 0) {
      const Slice& slice = (*data)[slice_index];
      const size_t count = std::min(length, slice.size() - slice_offset);
      std::memcpy(destination, slice.data() + slice_offset, count);
      destination += count;
      length -= count;
      slice_offset += count;
      if (slice_offset == slice.size()) {
        ++slice_index;
        slice_offset = 0;
      }
    }
  }

  Callback callback;
  SliceBuffer* data;
  size_t unposted;
  size_t slice_index = 0;
  size_t slice_offset = 0;
};

// The callbacks one event completes, run after the endpoint lock is released.
struct Completions {
  Callback on_read;
  Callback on_write;
  absl::Status status;

  void Run() {
    if (on_read) on_read(status);
    if (on_write) on_write(status);
  }

  void RunOn(Executor* executor) {
    for (Callback* callback : {&on_read, &on_write}) {
      if (!*callback) continue;
      executor->Run(
          [callback = std::move(*callback), status = status]() mutable {
            callback(std::move(status));
          });
    }
  }
};

class UnlimitedAllocator final
    : public grpc_event_engine::experimental::internal::MemoryAllocatorImpl {
 public:
  size_t Reserve(MemoryRequest request) override { return request.max(); }
  grpc_slice MakeSlice(MemoryRequest request) override {
    return grpc_slice_malloc(request.max());
  }
  void Release(size_t /*bytes*/) override {}
  void Shutdown() override {}
};

}  // namespace

MemoryAllocator MakeUnlimitedAllocator() {
  return MemoryAllocator(std::make_shared<UnlimitedAllocator>());
}

// The endpoint's state, which is also its connection's sink. The endpoint is
// the only owner; the reactor locks its weak reference for each event, so an
// event under way keeps the state valid while the endpoint goes. A completion
// may destroy the endpoint, so no member is touched once one has run.
class DmeshEndpoint::State final : public ConnectionSink {
 public:
  State(std::unique_ptr<EndpointTransport> transport,
        std::shared_ptr<Executor> callback_executor, MemoryAllocator allocator)
      : transport_(std::move(transport)),
        callback_executor_(std::move(callback_executor)),
        allocator_(std::move(allocator)) {
    if (transport_ == nullptr || callback_executor_ == nullptr ||
        !allocator_.IsValid()) {
      std::abort();
    }
  }

  void Bind(std::weak_ptr<ConnectionSink> self) {
    transport_->BindSink(std::move(self));
  }

  bool Read(Callback on_read, SliceBuffer* buffer);
  bool Write(Callback on_writable, SliceBuffer* data);

  using ConnectionSink::OnIncomingData;
  // Copies the bytes into one gRPC slice.
  ReceiveOutcome OnIncomingData(size_t length, FillBuffer fill) override;
  // Adopts the buffer as a gRPC slice, without a copy.
  ReceiveOutcome OnIncomingBuffer(uint8_t* data, size_t length,
                                  void (*release)(void*), void* arg) override;
  void OnWritable() override;
  void OnRemoteEof() override;
  void OnTransportError(absl::Status status) override;

 private:
  enum class Life {
    kOpen,
    // The peer finished sending; writes continue.
    kPeerClosed,
    // Terminal: the transport is closed and nothing is pending.
    kFailed,
  };

  // The outcome of a receive the endpoint refuses because its input closed.
  static ReceiveOutcome InputClosed() {
    return {absl::FailedPreconditionError(
        "received DPUmesh data after endpoint input closed")};
  }

  void RunLater(Callback callback, absl::Status status) {
    Completions{std::move(callback), {}, std::move(status)}.RunOn(
        callback_executor_.get());
  }

  // Posts the pending write until it finishes, blocks or fails. Returns the
  // callback of a finished write; a failure has run its completions.
  Callback PumpWrite();

  // The methods below require mu_.
  Completions FailLocked(absl::Status status);
  Callback TakeReadLocked();
  PostResult PostPassLocked();
  ReceiveOutcome DeliverLocked(Slice slice, Completions* completions);

  std::mutex mu_;
  const std::unique_ptr<EndpointTransport> transport_;
  const std::shared_ptr<Executor> callback_executor_;
  // Outlives receive_queue_, whose slices it made.
  MemoryAllocator allocator_;
  std::vector<Slice> receive_queue_;
  size_t queued_bytes_ = 0;
  std::optional<PendingRead> pending_read_;
  std::optional<PendingWrite> pending_write_;
  // The pending write waits for OnWritable.
  bool write_parked_ = false;
  Life life_ = Life::kOpen;
  // Why reads end, once life_ is not kOpen, and writes, once it is kFailed.
  absl::Status end_status_;
};

Completions DmeshEndpoint::State::FailLocked(absl::Status status) {
  life_ = Life::kFailed;
  end_status_ = std::move(status);
  Completions completions{TakeReadLocked(), {}, end_status_};
  if (pending_write_.has_value()) {
    pending_write_->data->Clear();
    completions.on_write = std::move(pending_write_->callback);
    pending_write_.reset();
    write_parked_ = false;
  }
  return completions;
}

Callback DmeshEndpoint::State::TakeReadLocked() {
  if (!pending_read_.has_value()) return {};
  Callback callback = std::move(pending_read_->callback);
  pending_read_.reset();
  return callback;
}

// Posts at most kPostsPerPass times. The result is that of the last post.
PostResult DmeshEndpoint::State::PostPassLocked() {
  const size_t max_post_size = transport_->MaxPostSize();
  if (max_post_size == 0) {
    return PostResult::Failed(
        absl::InternalError("DPUmesh transport reported max post size 0"));
  }
  PendingWrite& write = *pending_write_;
  PostResult result = PostResult::Accepted();
  for (int posts = 0; posts < kPostsPerPass && write.unposted > 0; ++posts) {
    const size_t length = std::min(write.unposted, max_post_size);
    result = transport_->Post(length, [&write, length](uint8_t* destination) {
      write.CopyNext(destination, length);
    });
    if (result.code != PostCode::kAccepted) break;
  }
  return result;
}

Callback DmeshEndpoint::State::PumpWrite() {
  Completions failure;
  for (;;) {
    std::lock_guard<std::mutex> lock(mu_);
    // An event between two passes may have failed the endpoint.
    if (!pending_write_.has_value()) return {};
    PostResult result = PostPassLocked();
    if (result.code == PostCode::kWouldBlock) {
      write_parked_ = true;
      return {};
    }
    if (result.code == PostCode::kFailed) {
      failure = FailLocked(std::move(result.status));
      break;
    }
    if (pending_write_->unposted == 0) {
      pending_write_->data->Clear();
      Callback callback = std::move(pending_write_->callback);
      pending_write_.reset();
      return callback;
    }
  }
  transport_->Close();
  failure.Run();
  return {};
}

// Completes the pending read with `slice` or queues it.
ReceiveOutcome DmeshEndpoint::State::DeliverLocked(Slice slice,
                                                   Completions* completions) {
  if (pending_read_.has_value()) {
    pending_read_->buffer->Append(std::move(slice));
    completions->on_read = TakeReadLocked();
    return {};
  }
  queued_bytes_ += slice.size();
  receive_queue_.push_back(std::move(slice));
  return {absl::OkStatus(), queued_bytes_ > kReceiveHighWaterBytes};
}

ReceiveOutcome DmeshEndpoint::State::OnIncomingData(size_t length,
                                                    FillBuffer fill) {
  Completions completions;
  ReceiveOutcome outcome;
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (life_ != Life::kOpen) return InputClosed();
    grpc_slice slice = allocator_.MakeSlice(MemoryRequest(length));
    const size_t allocated = GRPC_SLICE_LENGTH(slice);
    if (allocated == length) {
      fill(GRPC_SLICE_START_PTR(slice));
      outcome = DeliverLocked(Slice(slice), &completions);
    } else {
      grpc_slice_unref(slice);
      outcome.status = absl::ResourceExhaustedError(
          absl::StrCat("gRPC allocator returned ", allocated, " bytes for a ",
                       length, " byte DPUmesh receive"));
      completions = FailLocked(outcome.status);
    }
  }
  if (!outcome.status.ok()) transport_->Close();
  completions.Run();
  return outcome;
}

ReceiveOutcome DmeshEndpoint::State::OnIncomingBuffer(uint8_t* data,
                                                      size_t length,
                                                      void (*release)(void*),
                                                      void* arg) {
  Slice slice(grpc_slice_new_with_user_data(data, length, release, arg));
  Completions completions;
  ReceiveOutcome outcome;
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (life_ != Life::kOpen) return InputClosed();
    outcome = DeliverLocked(std::move(slice), &completions);
  }
  completions.Run();
  return outcome;
}

void DmeshEndpoint::State::OnWritable() {
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (!write_parked_) return;
    write_parked_ = false;
  }
  if (Callback done = PumpWrite()) done(absl::OkStatus());
}

void DmeshEndpoint::State::OnRemoteEof() {
  Completions completions;
  bool failed = false;
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (life_ != Life::kOpen) return;
    if (write_parked_) {
      // The capacity the write waits for was backed by the departed peer's
      // credits, so no OnWritable will come.
      completions = FailLocked(absl::UnavailableError(
          "DPUmesh peer closed while transmit was blocked"));
      failed = true;
    } else {
      life_ = Life::kPeerClosed;
      end_status_ = absl::UnavailableError("DPUmesh peer closed");
      completions = {TakeReadLocked(), {}, end_status_};
    }
  }
  if (failed) transport_->Close();
  completions.RunOn(callback_executor_.get());
}

void DmeshEndpoint::State::OnTransportError(absl::Status status) {
  Completions completions;
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (life_ == Life::kFailed) return;
    completions = FailLocked(std::move(status));
  }
  transport_->Close();
  completions.RunOn(callback_executor_.get());
}

bool DmeshEndpoint::State::Read(Callback on_read, SliceBuffer* buffer) {
  bool resume_receive = false;
  absl::Status status;
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (pending_read_.has_value()) std::abort();
    if (!receive_queue_.empty()) {
      for (Slice& slice : receive_queue_) buffer->Append(std::move(slice));
      receive_queue_.clear();
      resume_receive = queued_bytes_ > kReceiveHighWaterBytes;
      queued_bytes_ = 0;
    } else if (life_ == Life::kOpen) {
      pending_read_.emplace(PendingRead{std::move(on_read), buffer});
      return false;
    } else {
      status = end_status_;
    }
  }
  if (!status.ok()) {
    RunLater(std::move(on_read), std::move(status));
    return false;
  }
  if (resume_receive) transport_->ResumeReceive();
  return true;
}

bool DmeshEndpoint::State::Write(Callback on_writable, SliceBuffer* data) {
  if (data->Length() == 0) return true;
  absl::Status status;
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (pending_write_.has_value()) std::abort();
    if (life_ == Life::kFailed) {
      data->Clear();
      status = end_status_;
    } else {
      pending_write_.emplace(std::move(on_writable), data);
    }
  }
  if (!status.ok()) {
    RunLater(std::move(on_writable), std::move(status));
    return false;
  }
  // A write that finishes here is reported by the result, not by its callback.
  return PumpWrite() != nullptr;
}

DmeshEndpoint::DmeshEndpoint(std::unique_ptr<EndpointTransport> transport,
                             std::shared_ptr<Executor> callback_executor,
                             MemoryAllocator allocator,
                             EventEngine::ResolvedAddress peer_address,
                             EventEngine::ResolvedAddress local_address)
    : state_(std::make_shared<State>(std::move(transport),
                                     std::move(callback_executor),
                                     std::move(allocator))),
      peer_address_(peer_address),
      local_address_(local_address) {
  state_->Bind(state_);
}

DmeshEndpoint::~DmeshEndpoint() {
  state_->OnTransportError(absl::CancelledError("DPUmesh endpoint destroyed"));
}

bool DmeshEndpoint::Read(Callback on_read, SliceBuffer* buffer,
                         ReadArgs /*args*/) {
  return state_->Read(std::move(on_read), buffer);
}

bool DmeshEndpoint::Write(Callback on_writable, SliceBuffer* data,
                          WriteArgs /*args*/) {
  return state_->Write(std::move(on_writable), data);
}

const EventEngine::ResolvedAddress& DmeshEndpoint::GetPeerAddress() const {
  return peer_address_;
}

const EventEngine::ResolvedAddress& DmeshEndpoint::GetLocalAddress() const {
  return local_address_;
}

std::shared_ptr<EventEngine::Endpoint::TelemetryInfo>
DmeshEndpoint::GetTelemetryInfo() const {
  return nullptr;
}

}  // namespace dpumesh::grpc
