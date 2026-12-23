#ifndef DPUMESH_GRPC_CLIENT_EVENT_ENGINE_H
#define DPUMESH_GRPC_CLIENT_EVENT_ENGINE_H

// The client side of gRPC over DPUmesh, for the C++ adapter and for grpcio.
// Header-only: the grpcio build adds a fixed list of source files.

#include <atomic>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <utility>

#include <grpc/event_engine/event_engine.h>
#include <grpc/event_engine/memory_allocator.h>
#include <grpc/grpc.h>

#include "absl/functional/any_invocable.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "dmesh_endpoint.h"
#include "endpoint_transport.h"
#include "executor.h"

namespace dpumesh::grpc {

// What a DPUmesh channel tells gRPC to resolve and connect to. The channel's
// event engine dials the service instead and ignores the address.
inline constexpr char kSyntheticTarget[] = "ipv4:127.0.0.1:1";

inline bool HasChannelArgument(const grpc_channel_args& args, const char* key) {
  for (size_t i = 0; i < args.num_args; ++i) {
    if (std::strcmp(args.args[i].key, key) == 0) return true;
  }
  return false;
}

// One channel's EventEngine: Connect() opens a DPUmesh connection to the
// channel's service, so gRPC keeps its own connection management and
// reconnects. Everything else is the default engine's.
class DmeshClientEventEngine final
    : public grpc_event_engine::experimental::EventEngine {
 public:
  using EndpointConfig = grpc_event_engine::experimental::EndpointConfig;
  using MemoryAllocator = grpc_event_engine::experimental::MemoryAllocator;
  using MemoryAllocatorFactory =
      grpc_event_engine::experimental::MemoryAllocatorFactory;

  struct Connection {
    std::unique_ptr<EndpointTransport> transport;
    // Resets the connection, whether or not `transport` still exists. Any
    // thread may call it, and any number of times.
    std::function<void()> abort;
    ResolvedAddress peer_address;
    ResolvedAddress local_address;
  };
  using DialCallback = absl::AnyInvocable<void(absl::StatusOr<Connection>)>;
  // Dials the channel's service. The callback must not run inline.
  using Dial = std::function<void(DialCallback)>;

  DmeshClientEventEngine(Dial dial, std::shared_ptr<Executor> callback_executor)
      : dial_(std::move(dial)),
        callback_executor_(std::move(callback_executor)),
        delegate_(grpc_event_engine::experimental::GetDefaultEventEngine()) {}

  ~DmeshClientEventEngine() override {
    AbortConnections();
    for (const auto& [id, attempt] : attempts_) {
      delegate_->Cancel(attempt.timer);
    }
  }

  ConnectionHandle Connect(OnConnectCallback on_connect,
                           const ResolvedAddress& /*address*/,
                           const EndpointConfig& /*config*/,
                           MemoryAllocator allocator,
                           Duration timeout) override {
    const uint64_t id = next_id_.fetch_add(1, std::memory_order_relaxed);
    const auto weak_self = weak_from_this();
    {
      std::lock_guard<std::mutex> lock(mu_);
      if (closing_) {
        delegate_->Run([on_connect = std::move(on_connect)]() mutable {
          on_connect(absl::CancelledError("DPUmesh channel is being released"));
        });
        return ConnectionHandle::kInvalid;
      }
      const TaskHandle timer = delegate_->RunAfter(timeout, [weak_self, id] {
        if (auto self = Lock(weak_self)) self->FinishTimeout(id);
      });
      attempts_.emplace(id, Attempt{std::move(on_connect), timer});
    }
    dial_([weak_self, id, allocator = std::move(allocator)](
              absl::StatusOr<Connection> connection) mutable {
      if (auto self = Lock(weak_self)) {
        self->FinishDial(id, std::move(allocator), std::move(connection));
      } else if (connection.ok()) {
        connection->abort();
      }
    });
    return ConnectionHandle{
        {reinterpret_cast<intptr_t>(this), static_cast<intptr_t>(id)}};
  }

  bool CancelConnect(ConnectionHandle handle) override {
    return handle.keys[0] == reinterpret_cast<intptr_t>(this) &&
           TakeAttempt(static_cast<uint64_t>(handle.keys[1])) != nullptr;
  }

  // Resets every connection and refuses new ones. gRPC may keep an endpoint
  // for long after its channel is gone; its native connection must not stay.
  void AbortConnections() {
    std::unordered_map<uint64_t, std::function<void()>> aborts;
    {
      std::lock_guard<std::mutex> lock(mu_);
      closing_ = true;
      aborts.swap(aborts_);
    }
    for (const auto& [id, abort] : aborts) abort();
  }

  bool IsWorkerThread() override { return delegate_->IsWorkerThread(); }
  absl::StatusOr<std::unique_ptr<DNSResolver>> GetDNSResolver(
      const DNSResolver::ResolverOptions& options) override {
    return delegate_->GetDNSResolver(options);
  }
  absl::StatusOr<std::unique_ptr<Listener>> CreateListener(
      Listener::AcceptCallback on_accept,
      absl::AnyInvocable<void(absl::Status)> on_shutdown,
      const EndpointConfig& config,
      std::unique_ptr<MemoryAllocatorFactory> allocator_factory) override {
    return delegate_->CreateListener(std::move(on_accept),
                                     std::move(on_shutdown), config,
                                     std::move(allocator_factory));
  }
  void Run(Closure* closure) override { delegate_->Run(closure); }
  void Run(absl::AnyInvocable<void()> closure) override {
    delegate_->Run(std::move(closure));
  }
  TaskHandle RunAfter(Duration when, Closure* closure) override {
    return delegate_->RunAfter(when, closure);
  }
  TaskHandle RunAfter(Duration when,
                      absl::AnyInvocable<void()> closure) override {
    return delegate_->RunAfter(when, std::move(closure));
  }
  bool Cancel(TaskHandle handle) override { return delegate_->Cancel(handle); }

 private:
  // A Connect() that gRPC still waits for.
  struct Attempt {
    OnConnectCallback on_connect;
    TaskHandle timer;
  };

  // A client endpoint's transport. gRPC drops a client endpoint to abandon its
  // connection, a failed handshake included, so closing it resets the
  // connection instead of delivering the bytes already written.
  class Transport final : public EndpointTransport {
   public:
    Transport(std::unique_ptr<EndpointTransport> delegate,
              std::function<void()> abort, std::function<void()> on_destroy)
        : delegate_(std::move(delegate)),
          abort_(std::move(abort)),
          on_destroy_(std::move(on_destroy)) {}
    ~Transport() override {
      abort_();
      on_destroy_();
    }

    void BindSink(std::weak_ptr<ConnectionSink> sink) override {
      delegate_->BindSink(std::move(sink));
    }
    size_t MaxPostSize() const override { return delegate_->MaxPostSize(); }
    PostResult Post(size_t length, FillBuffer fill) override {
      return delegate_->Post(length, fill);
    }
    void ResumeReceive() override { delegate_->ResumeReceive(); }
    void Close() override { abort_(); }

   private:
    const std::unique_ptr<EndpointTransport> delegate_;
    const std::function<void()> abort_;
    const std::function<void()> on_destroy_;
  };

  static std::shared_ptr<DmeshClientEventEngine> Lock(
      const std::weak_ptr<EventEngine>& engine) {
    return std::static_pointer_cast<DmeshClientEventEngine>(engine.lock());
  }

  // Ends an attempt and returns its callback, which is empty when the attempt
  // has ended before: it connects, times out or is cancelled only once.
  OnConnectCallback TakeAttempt(uint64_t id) {
    std::lock_guard<std::mutex> lock(mu_);
    const auto found = attempts_.find(id);
    if (found == attempts_.end()) return {};
    delegate_->Cancel(found->second.timer);
    OnConnectCallback on_connect = std::move(found->second.on_connect);
    attempts_.erase(found);
    return on_connect;
  }

  void FinishTimeout(uint64_t id) {
    if (auto on_connect = TakeAttempt(id)) {
      on_connect(absl::DeadlineExceededError(
          "DPUmesh connection attempt exceeded the gRPC deadline"));
    }
  }

  void FinishDial(uint64_t id, MemoryAllocator allocator,
                  absl::StatusOr<Connection> connection) {
    OnConnectCallback on_connect = TakeAttempt(id);
    if (!connection.ok()) {
      if (on_connect) on_connect(connection.status());
      return;
    }
    // Without an endpoint nothing else would end the connection.
    if (!on_connect || !Track(id, connection->abort)) {
      connection->abort();
      return;
    }
    auto transport = std::make_unique<Transport>(
        std::move(connection->transport), std::move(connection->abort),
        [weak_self = weak_from_this(), id] {
          if (auto self = Lock(weak_self)) self->Forget(id);
        });
    on_connect(std::make_unique<DmeshEndpoint>(
        std::move(transport), callback_executor_, std::move(allocator),
        connection->peer_address, connection->local_address));
  }

  // False once the channel is released.
  bool Track(uint64_t id, std::function<void()> abort) {
    std::lock_guard<std::mutex> lock(mu_);
    if (closing_) return false;
    aborts_.emplace(id, std::move(abort));
    return true;
  }

  void Forget(uint64_t id) {
    std::lock_guard<std::mutex> lock(mu_);
    aborts_.erase(id);
  }

  const Dial dial_;
  const std::shared_ptr<Executor> callback_executor_;
  const std::shared_ptr<EventEngine> delegate_;
  std::atomic<uint64_t> next_id_{1};
  std::mutex mu_;
  bool closing_ = false;
  std::unordered_map<uint64_t, Attempt> attempts_;
  // How to end each live connection.
  std::unordered_map<uint64_t, std::function<void()>> aborts_;
};

}  // namespace dpumesh::grpc

#endif  // DPUMESH_GRPC_CLIENT_EVENT_ENGINE_H
