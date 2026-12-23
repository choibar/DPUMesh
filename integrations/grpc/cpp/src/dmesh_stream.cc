#include "dpumesh_stream.h"

#include <errno.h>

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <cstring>
#include <functional>
#include <memory>
#include <string>
#include <utility>

#include "absl/status/status.h"
#include "dmesh_runtime.h"
#include "dmesh_stream_internal.h"
#include "endpoint_transport.h"

namespace dpumesh::grpc {
namespace {

int ErrnoOf(const absl::Status& status) {
  switch (status.code()) {
    case absl::StatusCode::kOk:
      return 0;
    case absl::StatusCode::kUnavailable:
      return EPIPE;
    case absl::StatusCode::kResourceExhausted:
      return ENOBUFS;
    case absl::StatusCode::kInvalidArgument:
      return EINVAL;
    case absl::StatusCode::kCancelled:
      return ECANCELED;
    default:
      return EIO;
  }
}

int ErrnoOf(const PostResult& result) {
  return result.code == PostCode::kWouldBlock ? EAGAIN : ErrnoOf(result.status);
}

// Delivers one stream's reactor events to a binding's callbacks. The reactor
// holds it weakly and locks it for each event, so the destructor, which sends
// `released`, runs only once no callback is under way.
class CallbackSink final : public ConnectionSink {
 public:
  CallbackSink(const dms_stream_callbacks& callbacks, void* ctx)
      : callbacks_(callbacks), ctx_(ctx) {}

  ~CallbackSink() override {
    if (callbacks_.released != nullptr) callbacks_.released(ctx_);
  }

  // Stops deliveries once the binding closed its handle. A callback that
  // already passed the check still completes.
  void Detach() { detached_.store(true, std::memory_order_release); }

  ReceiveOutcome OnIncomingData(size_t length, FillBuffer fill) override {
    if (detached()) return {};
    void* const buffer = callbacks_.recv_alloc(ctx_, length);
    if (buffer == nullptr) {
      return {absl::ResourceExhaustedError("binding refused a receive buffer")};
    }
    fill(static_cast<uint8_t*>(buffer));
    const int result = callbacks_.recv(ctx_, buffer, length);
    return {absl::OkStatus(), result == DMS_RECV_HOLD};
  }

  void OnWritable() override {
    if (!detached()) callbacks_.writable(ctx_);
  }

  void OnRemoteEof() override {
    if (!detached()) callbacks_.eof(ctx_);
  }

  void OnTransportError(absl::Status status) override {
    if (detached()) return;
    const std::string message(status.message());
    callbacks_.error(ctx_, ErrnoOf(status), message.c_str());
  }

 private:
  bool detached() const { return detached_.load(std::memory_order_acquire); }

  const dms_stream_callbacks callbacks_;
  void* const ctx_;
  std::atomic<bool> detached_{false};
};

}  // namespace
}  // namespace dpumesh::grpc

using dpumesh::grpc::DmeshReactor;
using dpumesh::grpc::DmeshRuntime;
using dpumesh::grpc::ErrnoOf;
using dpumesh::grpc::PostCode;
using dpumesh::grpc::PostResult;

struct dms_runtime {
  std::shared_ptr<DmeshRuntime> runtime;
};

struct dms_stream {
  explicit dms_stream(DmeshReactor::ConnectedTransport connected)
      : transport(std::move(connected.transport)),
        abort(std::move(connected.abort)) {}

  const std::unique_ptr<dpumesh::grpc::EndpointTransport> transport;
  const std::function<void()> abort;
  // Set by dms_stream_bind().
  std::shared_ptr<dpumesh::grpc::CallbackSink> sink;
};

dms_runtime* dpumesh::grpc::OpenStreamRuntime(std::unique_ptr<DmeshApiOps> ops,
                                              char* err, size_t err_len) {
  auto runtime = DmeshRuntime::Create(std::move(ops));
  if (runtime.ok()) return new dms_runtime{*std::move(runtime)};
  if (err != nullptr) {
    std::snprintf(err, err_len, "%s", runtime.status().ToString().c_str());
  }
  errno = ErrnoOf(runtime.status());
  return nullptr;
}

extern "C" {

int dms_abi_version(void) { return DMS_ABI_VERSION; }

void dms_runtime_close(dms_runtime* rt) { delete rt; }

size_t dms_runtime_post_max(const dms_runtime* rt) {
  return static_cast<size_t>(rt->runtime->post_max());
}

void dms_connect(dms_runtime* rt, const char* service, dms_connect_fn done,
                 void* ctx) {
  rt->runtime->Connect(
      service != nullptr ? service : "",
      [done, ctx](absl::StatusOr<DmeshReactor::ConnectedTransport> connected) {
        if (connected.ok()) {
          done(ctx, new dms_stream(*std::move(connected)), 0, nullptr);
          return;
        }
        const std::string message(connected.status().message());
        const int err = ErrnoOf(connected.status());
        done(ctx, nullptr, err == EPIPE ? ECONNREFUSED : err, message.c_str());
      });
}

int dms_listen(dms_runtime* rt, dms_accept_fn accept, void* ctx) {
  DmeshReactor::AcceptCallback callback;
  if (accept != nullptr) {
    callback = [accept, ctx](DmeshReactor::ConnectedTransport connected) {
      accept(ctx, new dms_stream(std::move(connected)));
    };
  }
  return -ErrnoOf(rt->runtime->SetAcceptCallback(std::move(callback)));
}

int dms_stream_bind(dms_stream* s, const dms_stream_callbacks* cb, void* ctx) {
  if (s->sink != nullptr) return -EALREADY;
  if (cb == nullptr || cb->recv_alloc == nullptr || cb->recv == nullptr ||
      cb->writable == nullptr || cb->eof == nullptr || cb->error == nullptr) {
    return -EINVAL;
  }
  s->sink = std::make_shared<dpumesh::grpc::CallbackSink>(*cb, ctx);
  s->transport->BindSink(s->sink);
  return 0;
}

ssize_t dms_stream_write(dms_stream* s, const void* data, size_t len) {
  if (s->sink == nullptr) return -EINVAL;
  const size_t post_max = s->transport->MaxPostSize();
  size_t written = 0;
  while (written < len) {
    const uint8_t* const next = static_cast<const uint8_t*>(data) + written;
    const size_t count = std::min(len - written, post_max);
    const PostResult result =
        s->transport->Post(count, [next, count](uint8_t* destination) {
          std::memcpy(destination, next, count);
        });
    if (result.code != PostCode::kAccepted) {
      if (written == 0) return -ErrnoOf(result);
      break;
    }
    written += count;
  }
  return static_cast<ssize_t>(written);
}

ssize_t dms_stream_post(dms_stream* s, size_t len,
                        void (*fill)(void* ctx, void* dst, size_t len),
                        void* ctx) {
  if (s->sink == nullptr || fill == nullptr) return -EINVAL;
  if (len == 0 || len > s->transport->MaxPostSize()) return -EMSGSIZE;
  const PostResult result = s->transport->Post(
      len,
      [fill, ctx, len](uint8_t* destination) { fill(ctx, destination, len); });
  return result.code == PostCode::kAccepted ? static_cast<ssize_t>(len)
                                            : -ErrnoOf(result);
}

void dms_stream_resume(dms_stream* s) { s->transport->ResumeReceive(); }

void dms_stream_close(dms_stream* s) {
  if (s->sink != nullptr) s->sink->Detach();
  s->transport->Close();
  delete s;
}

void dms_stream_abort(dms_stream* s) {
  if (s->sink != nullptr) s->sink->Detach();
  s->abort();
  delete s;
}

}  // extern "C"
