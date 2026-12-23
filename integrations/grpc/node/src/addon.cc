// N-API binding of the stream C ABI (integrations/grpc/cpp/include/
// dpumesh_stream.h) for lib/index.js. Stream events arrive on the runtime's
// threads and reach JavaScript in order through one threadsafe function.
#include <errno.h>
#include <node_api.h>

#include <atomic>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>

#include "dpumesh_stream_binding.h"

namespace {

// Bytes handed to JavaScript but not yet pushed into its socket, above which a
// stream withholds receive credit even before the socket asks it to.
constexpr size_t kInflightHighWater = 1 << 20;

// As EVENT in lib/index.js.
enum class EventKind : uint32_t {
  kAccept = 1,
  kConnect = 2,
  kData = 3,
  kWritable = 4,
  kEof = 5,
  kError = 6,
  kReleased = 7,
};

struct Event {
  EventKind kind;
  uint32_t id;             // the stream; for kConnect, the request
  uint32_t connected = 0;  // kConnect: the new stream, or 0 on failure
  void* data = nullptr;    // kData: from malloc
  size_t length = 0;
  int err = 0;
  std::string message;

  Event(EventKind event_kind, uint32_t event_id)
      : kind(event_kind), id(event_id) {}
  Event(const Event&) = delete;
  Event& operator=(const Event&) = delete;
  ~Event() { std::free(data); }
};

struct Stream {
  const uint32_t id;
  dpumesh::SharedStream handle;
  std::atomic<size_t> inflight{0};    // bytes in queued kData events
  std::atomic<bool> paused{false};    // the socket's read buffer is full
  std::atomic<bool> withheld{false};  // receive credit awaits a resume

  Stream(uint32_t stream_id, dms_stream* stream)
      : id(stream_id), handle(stream) {}
};

dpumesh::StreamApi g_api;
dms_runtime* g_runtime = nullptr;
napi_threadsafe_function g_dispatch = nullptr;
std::atomic<uint32_t> g_next_id{1};
std::mutex g_streams_mu;
// Streams are added on the runtime's callback thread. Only the JavaScript
// thread looks them up, and removes each at its `released` event.
std::unordered_map<uint32_t, std::unique_ptr<Stream>> g_streams;

Stream* FindStream(uint32_t id) {
  std::lock_guard<std::mutex> lock(g_streams_mu);
  const auto found = g_streams.find(id);
  return found == g_streams.end() ? nullptr : found->second.get();
}

void PostEvent(std::unique_ptr<Event> event) {
  if (napi_call_threadsafe_function(g_dispatch, event.get(),
                                    napi_tsfn_nonblocking) == napi_ok) {
    (void)event.release();
  }
}

void PostStreamEvent(EventKind kind, void* stream) {
  PostEvent(std::make_unique<Event>(kind, static_cast<Stream*>(stream)->id));
}

// ---- stream callbacks, on a reactor thread ----

void* OnRecvAlloc(void* /*ctx*/, size_t len) { return std::malloc(len); }

int OnRecv(void* ctx, void* buf, size_t len) {
  auto* const stream = static_cast<Stream*>(ctx);
  const size_t inflight = stream->inflight.fetch_add(len) + len;
  const bool withhold = stream->paused.load() || inflight > kInflightHighWater;
  // Before the event: the read that follows it resumes withheld credit.
  if (withhold) stream->withheld.store(true);
  auto event = std::make_unique<Event>(EventKind::kData, stream->id);
  event->data = buf;
  event->length = len;
  PostEvent(std::move(event));
  return withhold ? DMS_RECV_HOLD : DMS_RECV_OK;
}

void OnWritable(void* ctx) { PostStreamEvent(EventKind::kWritable, ctx); }
void OnEof(void* ctx) { PostStreamEvent(EventKind::kEof, ctx); }

void OnError(void* ctx, int err, const char* message) {
  auto event =
      std::make_unique<Event>(EventKind::kError, static_cast<Stream*>(ctx)->id);
  event->err = err;
  event->message = message;
  PostEvent(std::move(event));
}

void OnReleased(void* ctx) { PostStreamEvent(EventKind::kReleased, ctx); }

const dms_stream_callbacks kCallbacks = {OnRecvAlloc, OnRecv,  OnWritable,
                                         OnEof,       OnError, OnReleased};

// ---- runtime callbacks, on the callback thread ----

Stream* AddStream(dms_stream* handle) {
  const uint32_t id = g_next_id.fetch_add(1);
  std::lock_guard<std::mutex> lock(g_streams_mu);
  return g_streams.emplace(id, std::make_unique<Stream>(id, handle))
      .first->second.get();
}

// Called once JavaScript has been told of the stream, so it learns of the
// stream before any of the stream's events.
void BindStream(Stream* stream, dms_stream* handle) {
  if (g_api.stream_bind(handle, &kCallbacks, stream) == 0) return;
  // An unbound stream has no `released` callback.
  stream->handle.End(g_api.stream_abort);
  OnReleased(stream);
}

void OnAccept(void* /*ctx*/, dms_stream* handle) {
  Stream* const stream = AddStream(handle);
  PostStreamEvent(EventKind::kAccept, stream);
  BindStream(stream, handle);
}

// `ctx` is the JavaScript side's request number.
void OnConnect(void* ctx, dms_stream* handle, int err, const char* message) {
  auto event = std::make_unique<Event>(
      EventKind::kConnect,
      static_cast<uint32_t>(reinterpret_cast<uintptr_t>(ctx)));
  if (handle == nullptr) {
    event->err = err;
    event->message = message;
    PostEvent(std::move(event));
    return;
  }
  Stream* const stream = AddStream(handle);
  event->connected = stream->id;
  PostEvent(std::move(event));
  BindStream(stream, handle);
}

// ---- event delivery, on the JavaScript thread ----

napi_value ToString(napi_env env, const std::string& text) {
  napi_value result;
  napi_create_string_utf8(env, text.data(), text.size(), &result);
  return result;
}

// Hands the event's bytes to a Buffer that frees them.
napi_value ToBuffer(napi_env env, Event* event) {
  napi_value buffer;
  const napi_status status = napi_create_external_buffer(
      env, event->length, event->data,
      [](napi_env, void* data, void*) { std::free(data); }, nullptr, &buffer);
  if (status == napi_ok) {
    event->data = nullptr;
  } else {
    napi_create_buffer_copy(env, event->length, event->data, nullptr, &buffer);
  }
  return buffer;
}

// Calls dispatch(kind, id, value, message).
void DispatchEvent(napi_env env, napi_value dispatch, void* /*context*/,
                   void* data) {
  const std::unique_ptr<Event> event(static_cast<Event*>(data));
  if (env == nullptr) return;  // the environment is shutting down
  napi_value arguments[4];
  napi_create_uint32(env, static_cast<uint32_t>(event->kind), &arguments[0]);
  napi_create_uint32(env, event->id, &arguments[1]);
  napi_get_undefined(env, &arguments[2]);
  napi_get_undefined(env, &arguments[3]);
  switch (event->kind) {
    case EventKind::kConnect:
      napi_create_uint32(env, event->connected, &arguments[2]);
      arguments[3] = ToString(env, event->message);
      break;
    case EventKind::kData:
      FindStream(event->id)->inflight.fetch_sub(event->length);
      arguments[2] = ToBuffer(env, event.get());
      break;
    case EventKind::kError:
      napi_create_int32(env, event->err, &arguments[2]);
      arguments[3] = ToString(env, event->message);
      break;
    case EventKind::kReleased: {
      std::lock_guard<std::mutex> lock(g_streams_mu);
      g_streams.erase(event->id);
      break;
    }
    default:
      break;
  }
  napi_value global;
  napi_get_global(env, &global);
  napi_call_function(env, global, dispatch, 4, arguments, nullptr);
}

// ---- functions for JavaScript; one that returns nullptr returns undefined
// ----

napi_value Throw(napi_env env, const std::string& message) {
  napi_throw_error(env, nullptr, message.c_str());
  return nullptr;
}

// A call's first three arguments, each converted on use.
class Arguments {
 public:
  Arguments(napi_env env, napi_callback_info info) : env_(env) {
    size_t count = 3;
    napi_get_cb_info(env, info, &count, values_, nullptr, nullptr);
  }

  napi_value operator[](size_t index) const { return values_[index]; }

  uint32_t Uint32(size_t index) const {
    uint32_t value = 0;
    napi_get_value_uint32(env_, values_[index], &value);
    return value;
  }

  bool Bool(size_t index) const {
    bool value = false;
    napi_get_value_bool(env_, values_[index], &value);
    return value;
  }

 private:
  const napi_env env_;
  napi_value values_[3];
};

// open(dispatch) -> post_max
napi_value Open(napi_env env, napi_callback_info info) {
  const Arguments arguments(env, info);
  if (g_runtime != nullptr) return Throw(env, "DPUMesh runtime already open");
  std::string load_error;
  if (!g_api.Load(&load_error)) return Throw(env, load_error);
  if (napi_create_threadsafe_function(
          env, arguments[0], nullptr, ToString(env, "dpumesh"), 0, 1, nullptr,
          nullptr, nullptr, DispatchEvent, &g_dispatch) != napi_ok) {
    return Throw(env, "napi_create_threadsafe_function failed");
  }
  // JavaScript refs it while anything that can still receive events is live.
  napi_unref_threadsafe_function(env, g_dispatch);
  char err[256] = {0};
  g_runtime = g_api.runtime_open(err, sizeof(err));
  if (g_runtime == nullptr) {
    napi_release_threadsafe_function(g_dispatch, napi_tsfn_abort);
    return Throw(env, std::string("DPUMesh runtime: ") + err);
  }
  napi_value post_max;
  napi_create_uint32(
      env, static_cast<uint32_t>(g_api.runtime_post_max(g_runtime)), &post_max);
  return post_max;
}

// close(): fails live streams and closes the channel.
napi_value Close(napi_env /*env*/, napi_callback_info /*info*/) {
  if (g_runtime != nullptr) g_api.runtime_close(g_runtime);
  g_runtime = nullptr;
  return nullptr;
}

// ref(enabled): whether pending events keep the process alive.
napi_value Ref(napi_env env, napi_callback_info info) {
  const bool enabled = Arguments(env, info).Bool(0);
  if (enabled) {
    napi_ref_threadsafe_function(env, g_dispatch);
  } else {
    napi_unref_threadsafe_function(env, g_dispatch);
  }
  return nullptr;
}

// listen(enabled)
napi_value Listen(napi_env env, napi_callback_info info) {
  const bool enabled = Arguments(env, info).Bool(0);
  if (g_runtime == nullptr) return Throw(env, "DPUMesh runtime is not open");
  const int result =
      g_api.listen(g_runtime, enabled ? OnAccept : nullptr, nullptr);
  if (result != 0) {
    return Throw(env,
                 std::string("dms_listen failed: ") + std::strerror(-result));
  }
  return nullptr;
}

// connect(service, request)
napi_value Connect(napi_env env, napi_callback_info info) {
  const Arguments arguments(env, info);
  if (g_runtime == nullptr) return Throw(env, "DPUMesh runtime is not open");
  char service[512] = {0};
  napi_get_value_string_utf8(env, arguments[0], service, sizeof(service),
                             nullptr);
  g_api.connect(
      g_runtime, service, OnConnect,
      reinterpret_cast<void*>(static_cast<uintptr_t>(arguments.Uint32(1))));
  return nullptr;
}

// write(id, buffer, offset) -> bytes accepted, or a negative errno value
napi_value Write(napi_env env, napi_callback_info info) {
  const Arguments arguments(env, info);
  void* data = nullptr;
  size_t length = 0;
  napi_get_buffer_info(env, arguments[1], &data, &length);
  const uint32_t offset = arguments.Uint32(2);
  ssize_t written = -EPIPE;
  if (Stream* const stream = FindStream(arguments.Uint32(0))) {
    stream->handle.With([&](dms_stream* handle) {
      written = g_api.stream_write(handle, static_cast<char*>(data) + offset,
                                   length - offset);
    });
  }
  napi_value result;
  napi_create_int64(env, written, &result);
  return result;
}

// pause(id, paused): a paused socket withholds the next receive's credit;
// unpausing returns credit already withheld.
napi_value Pause(napi_env env, napi_callback_info info) {
  const Arguments arguments(env, info);
  const bool paused = arguments.Bool(1);
  if (Stream* const stream = FindStream(arguments.Uint32(0))) {
    stream->paused.store(paused);
    if (!paused && stream->withheld.exchange(false)) {
      stream->handle.With(g_api.stream_resume);
    }
  }
  return nullptr;
}

// end(id, abort): closes after the written bytes, or resets.
napi_value End(napi_env env, napi_callback_info info) {
  const Arguments arguments(env, info);
  if (Stream* const stream = FindStream(arguments.Uint32(0))) {
    stream->handle.End(arguments.Bool(1) ? g_api.stream_abort
                                         : g_api.stream_close);
  }
  return nullptr;
}

napi_value Init(napi_env env, napi_value exports) {
  const struct {
    const char* name;
    napi_callback callback;
  } functions[] = {
      {"open", Open},       {"close", Close}, {"ref", Ref},
      {"listen", Listen},   {"write", Write}, {"pause", Pause},
      {"connect", Connect}, {"end", End},
  };
  for (const auto& [name, callback] : functions) {
    napi_value function;
    napi_create_function(env, name, NAPI_AUTO_LENGTH, callback, nullptr,
                         &function);
    napi_set_named_property(env, exports, name, function);
  }
  return exports;
}

}  // namespace

NAPI_MODULE(NODE_GYP_MODULE_NAME, Init)
