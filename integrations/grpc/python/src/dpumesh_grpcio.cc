// gRPC C-core over DPUMesh for grpcio. The C++ adapter's client EventEngine and
// endpoint (integrations/grpc/cpp/src) run over the stream C ABI, so grpcio
// built with this file needs no DPUMesh library until a DPUMesh channel or
// listener is used. A server takes the streams the DPU routes to it through a
// C-core passive listener.
#include "dpumesh_grpcio.h"

#include <arpa/inet.h>
#include <errno.h>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include <grpc/event_engine/event_engine.h>
#include <grpc/impl/channel_arg_names.h>
#include <grpc/passive_listener.h>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "client_event_engine.h"
#include "dmesh_endpoint.h"
#include "dpumesh_stream_binding.h"
#include "src/core/ext/transport/chttp2/server/chttp2_server.h"
#include "src/core/server/server.h"

namespace dpumesh::grpcio {
namespace {

using dpumesh::grpc::ConnectionSink;
using dpumesh::grpc::DmeshClientEventEngine;
using dpumesh::grpc::DmeshEndpoint;
using dpumesh::grpc::EndpointTransport;
using dpumesh::grpc::Executor;
using dpumesh::grpc::FillBuffer;
using dpumesh::grpc::PostResult;
using EventEngine = grpc_event_engine::experimental::EventEngine;
using PassiveListener = grpc_core::experimental::PassiveListenerImpl;

void CopyError(const absl::Status& status, char* err, size_t err_len) {
  std::snprintf(err, err_len, "%s", std::string(status.message()).c_str());
}

// ---- the process's runtime ----

StreamApi g_api;
std::mutex g_runtime_mu;
dms_runtime* g_runtime = nullptr;  // guarded by g_runtime_mu
bool g_closed = false;             // guarded by g_runtime_mu
size_t g_post_max = 0;             // set before the first stream exists

// Opens the runtime on first use.
absl::StatusOr<dms_runtime*> Runtime() {
  std::lock_guard<std::mutex> lock(g_runtime_mu);
  if (g_runtime != nullptr) return g_runtime;
  if (g_closed) {
    return absl::UnavailableError("the DPUMesh runtime is closed");
  }
  std::string load_error;
  if (!g_api.Load(&load_error)) return absl::UnavailableError(load_error);
  char err[256] = {0};
  g_runtime = g_api.runtime_open(err, sizeof(err));
  if (g_runtime == nullptr) {
    return absl::UnavailableError(absl::StrCat("DPUMesh runtime: ", err));
  }
  g_post_max = g_api.runtime_post_max(g_runtime);
  return g_runtime;
}

// ---- one stream as an endpoint's transport ----

// A bound stream's callback context, which `released` frees.
struct Binding {
  std::weak_ptr<ConnectionSink> sink;

  static std::shared_ptr<ConnectionSink> SinkOf(void* ctx) {
    return static_cast<Binding*>(ctx)->sink.lock();
  }

  static void* AllocateReceive(void* /*ctx*/, size_t len) {
    return std::malloc(len);
  }
  // The endpoint adopts the buffer as a gRPC slice and frees it with the slice.
  static int Receive(void* ctx, void* buf, size_t len) {
    const auto sink = SinkOf(ctx);
    if (sink == nullptr) {
      std::free(buf);
      return DMS_RECV_OK;
    }
    const auto outcome =
        sink->OnIncomingBuffer(static_cast<uint8_t*>(buf), len, std::free, buf);
    return outcome.hold_credit ? DMS_RECV_HOLD : DMS_RECV_OK;
  }
  static void Writable(void* ctx) {
    if (const auto sink = SinkOf(ctx)) sink->OnWritable();
  }
  static void Eof(void* ctx) {
    if (const auto sink = SinkOf(ctx)) sink->OnRemoteEof();
  }
  static void Error(void* ctx, int err, const char* message) {
    if (const auto sink = SinkOf(ctx)) {
      sink->OnTransportError(absl::UnavailableError(absl::StrCat(
          "DPUMesh stream failed: ", message, " (errno ", err, ")")));
    }
  }
  static void Released(void* ctx) { delete static_cast<Binding*>(ctx); }

  static constexpr dms_stream_callbacks kCallbacks = {
      AllocateReceive, Receive, Writable, Eof, Error, Released};
};

class StreamTransport final : public EndpointTransport {
 public:
  explicit StreamTransport(std::shared_ptr<SharedStream> stream)
      : stream_(std::move(stream)) {}

  ~StreamTransport() override { Close(); }

  void BindSink(std::weak_ptr<ConnectionSink> sink) override {
    auto binding = std::make_unique<Binding>(Binding{std::move(sink)});
    stream_->With([&binding](dms_stream* handle) {
      if (g_api.stream_bind(handle, &Binding::kCallbacks, binding.get()) == 0) {
        (void)binding.release();
      }
    });
  }

  size_t MaxPostSize() const override { return g_post_max; }

  PostResult Post(size_t length, FillBuffer fill) override {
    ssize_t posted = -EPIPE;
    stream_->With([&](dms_stream* handle) {
      posted = g_api.stream_post(
          handle, length,
          [](void* ctx, void* destination, size_t /*len*/) {
            (*static_cast<FillBuffer*>(ctx))(
                static_cast<uint8_t*>(destination));
          },
          &fill);
    });
    if (posted >= 0) return PostResult::Accepted();
    if (posted == -EAGAIN) return PostResult::WouldBlock();
    if (posted == -EPIPE) {
      return PostResult::Failed(
          absl::UnavailableError("DPUMesh stream is closed"));
    }
    return PostResult::Failed(absl::InternalError(absl::StrCat(
        "dms_stream_post failed: ", std::strerror(static_cast<int>(-posted)))));
  }

  void ResumeReceive() override { stream_->With(g_api.stream_resume); }

  void Close() override { stream_->End(g_api.stream_close); }

 private:
  const std::shared_ptr<SharedStream> stream_;
};

// Runs deferred endpoint completions on the default EventEngine's threads.
class EngineExecutor final : public Executor {
 public:
  void Run(absl::AnyInvocable<void()> task) override {
    engine_->Run(std::move(task));
  }

 private:
  const std::shared_ptr<EventEngine> engine_ =
      grpc_event_engine::experimental::GetDefaultEventEngine();
};

std::shared_ptr<Executor> CallbackExecutor() {
  static const auto executor = std::make_shared<EngineExecutor>();
  return executor;
}

// The stream ABI names no peer.
EventEngine::ResolvedAddress LoopbackAddress() {
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  return EventEngine::ResolvedAddress(
      reinterpret_cast<const sockaddr*>(&address), sizeof(address));
}

// ---- client ----

// On the runtime's callback thread.
void OnConnected(void* ctx, dms_stream* handle, int err, const char* message) {
  const std::unique_ptr<DmeshClientEventEngine::DialCallback> done(
      static_cast<DmeshClientEventEngine::DialCallback*>(ctx));
  if (handle == nullptr) {
    (*done)(absl::UnavailableError(absl::StrCat(
        "DPUMesh connect failed: ", message, " (errno ", err, ")")));
    return;
  }
  auto stream = std::make_shared<SharedStream>(handle);
  (*done)(DmeshClientEventEngine::Connection{
      std::make_unique<StreamTransport>(stream),
      [stream] { stream->End(g_api.stream_abort); }, LoopbackAddress(),
      LoopbackAddress()});
}

void Dial(const std::string& service,
          DmeshClientEventEngine::DialCallback done) {
  const auto runtime = Runtime();
  if (!runtime.ok()) {
    CallbackExecutor()->Run(
        [done = std::move(done), status = runtime.status()]() mutable {
          done(std::move(status));
        });
    return;
  }
  g_api.connect(*runtime, service.c_str(), OnConnected,
                new DmeshClientEventEngine::DialCallback(std::move(done)));
}

// ---- server ----

struct ServerListener {
  const std::shared_ptr<PassiveListener> passive =
      std::make_shared<PassiveListener>();
  std::atomic<bool> serving{false};
};

// On the runtime's callback thread.
void OnAccepted(void* ctx, dms_stream* handle) {
  auto* const listener = static_cast<ServerListener*>(ctx);
  if (!listener->serving.load()) {
    g_api.stream_abort(handle);
    return;
  }
  // A stopped server refuses the endpoint, which then closes its stream.
  (void)listener->passive->AcceptConnectedEndpoint(
      std::make_unique<DmeshEndpoint>(
          std::make_unique<StreamTransport>(
              std::make_shared<SharedStream>(handle)),
          CallbackExecutor(), dpumesh::grpc::MakeUnlimitedAllocator(),
          LoopbackAddress(), LoopbackAddress()));
}

}  // namespace
}  // namespace dpumesh::grpcio

using namespace dpumesh::grpcio;

extern "C" grpc_channel* dpumesh_channel_create(const char* target,
                                                grpc_channel_credentials* creds,
                                                const grpc_channel_args* args,
                                                char* err, size_t err_len) {
  const auto runtime = Runtime();
  if (!runtime.ok()) {
    CopyError(runtime.status(), err, err_len);
    return nullptr;
  }
  if (dpumesh::grpc::HasChannelArgument(*args, GRPC_ARG_EVENT_ENGINE)) {
    std::snprintf(err, err_len, "a DPUMesh channel owns GRPC_ARG_EVENT_ENGINE");
    return nullptr;
  }
  std::vector<grpc_arg> channel_args(args->args, args->args + args->num_args);
  std::shared_ptr<EventEngine> engine =
      std::make_shared<DmeshClientEventEngine>(
          [service =
               std::string(target)](DmeshClientEventEngine::DialCallback done) {
            Dial(service, std::move(done));
          },
          CallbackExecutor());
  channel_args.push_back(grpc_channel_arg_pointer_create(
      const_cast<char*>(GRPC_ARG_EVENT_ENGINE), &engine,
      grpc_event_engine::experimental::grpc_event_engine_arg_vtable()));
  if (!dpumesh::grpc::HasChannelArgument(*args, GRPC_ARG_DEFAULT_AUTHORITY)) {
    channel_args.push_back(grpc_channel_arg_string_create(
        const_cast<char*>(GRPC_ARG_DEFAULT_AUTHORITY),
        const_cast<char*>(target)));
  }
  const grpc_channel_args merged{channel_args.size(), channel_args.data()};
  return grpc_channel_create(dpumesh::grpc::kSyntheticTarget, creds, &merged);
}

extern "C" void* dpumesh_server_add_listener(grpc_server* server, char* err,
                                             size_t err_len) {
  auto listener = std::make_unique<ServerListener>();
  grpc_server_credentials* const creds =
      grpc_insecure_server_credentials_create();
  const absl::Status status = grpc_server_add_passive_listener(
      grpc_core::Server::FromC(server), creds, listener->passive);
  grpc_server_credentials_release(creds);
  if (!status.ok()) {
    CopyError(status, err, err_len);
    return nullptr;
  }
  // Kept for the process's life: an accept already queued may still name it.
  return listener.release();
}

extern "C" int dpumesh_server_serve(void* handle, char* err, size_t err_len) {
  const auto runtime = Runtime();
  if (!runtime.ok()) {
    CopyError(runtime.status(), err, err_len);
    return -1;
  }
  auto* const listener = static_cast<ServerListener*>(handle);
  listener->serving.store(true);
  const int result = g_api.listen(*runtime, OnAccepted, listener);
  if (result != 0) {
    listener->serving.store(false);
    std::snprintf(err, err_len, "dms_listen failed: %s",
                  std::strerror(-result));
    return -1;
  }
  return 0;
}

extern "C" void dpumesh_server_stop(void* handle) {
  static_cast<ServerListener*>(handle)->serving.store(false);
  std::lock_guard<std::mutex> lock(g_runtime_mu);
  if (g_runtime != nullptr) g_api.listen(g_runtime, nullptr, nullptr);
}

extern "C" void dpumesh_close(void) {
  std::lock_guard<std::mutex> lock(g_runtime_mu);
  g_closed = true;
  if (g_runtime == nullptr) return;
  g_api.runtime_close(g_runtime);
  g_runtime = nullptr;
}
