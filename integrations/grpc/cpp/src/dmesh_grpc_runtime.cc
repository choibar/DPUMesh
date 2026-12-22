#include "dmesh_grpc_runtime.h"

#include <arpa/inet.h>

#include <cstdint>
#include <mutex>
#include <utility>

#include <grpc/event_engine/event_engine.h>
#include <grpc/impl/channel_arg_names.h>
#include <grpcpp/create_channel.h>

#include "client_event_engine.h"
#include "dmesh_endpoint.h"

namespace dpumesh::grpc {
namespace {

using EventEngine = grpc_event_engine::experimental::EventEngine;

// 127.0.0.<pod>:port; 127.0.0.0 for a pod the host does not learn (its own,
// or a client's peer).
EventEngine::ResolvedAddress NativeAddress(int pod, uint16_t port) {
  const uint32_t host = pod > 0 && pod <= 255 ? static_cast<uint32_t>(pod) : 0;
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_port = htons(port);
  address.sin_addr.s_addr = htonl(0x7f000000u | host);
  return EventEngine::ResolvedAddress(
      reinterpret_cast<const sockaddr*>(&address), sizeof(address));
}

EventEngine::ResolvedAddress PeerAddress(
    const DmeshReactor::ConnectedTransport& connected) {
  return NativeAddress(connected.peer_pod, connected.peer_port);
}

EventEngine::ResolvedAddress LocalAddress(
    const DmeshReactor::ConnectedTransport& connected) {
  return NativeAddress(DMESH_POD_BLANK, connected.local_port);
}

DmeshClientEventEngine::Dial DialThrough(std::shared_ptr<DmeshRuntime> runtime,
                                         const std::string& target) {
  return [runtime = std::move(runtime),
          target](DmeshClientEventEngine::DialCallback done) {
    runtime->Connect(
        target, [done = std::move(done)](
                    absl::StatusOr<DmeshReactor::ConnectedTransport>
                        connected) mutable {
          if (!connected.ok()) {
            done(connected.status());
            return;
          }
          done(DmeshClientEventEngine::Connection{
              std::move(connected->transport), std::move(connected->abort),
              PeerAddress(*connected), LocalAddress(*connected)});
        });
  };
}

// grpc::Channel has no public shutdown operation, so the application holds its
// channel through this owner, which ends the native connections with it.
struct DmeshChannelOwner {
  ~DmeshChannelOwner() {
    // The channel first, so it dials no reconnect behind the reset.
    channel.reset();
    event_engine->AbortConnections();
  }

  std::shared_ptr<DmeshClientEventEngine> event_engine;
  std::shared_ptr<::grpc::Channel> channel;
};

}  // namespace

namespace internal {

void SetDefaultAuthorityIfAbsent(const std::string& target,
                                 ::grpc::ChannelArguments* args) {
  if (!HasChannelArgument(args->c_channel_args(), GRPC_ARG_DEFAULT_AUTHORITY)) {
    args->SetString(GRPC_ARG_DEFAULT_AUTHORITY, target);
  }
}

}  // namespace internal

absl::StatusOr<std::shared_ptr<::grpc::Channel>> CreateDmeshChannel(
    std::shared_ptr<DmeshRuntime> runtime, const std::string& target,
    const std::shared_ptr<::grpc::ChannelCredentials>& creds,
    const ::grpc::ChannelArguments& args) {
  if (runtime == nullptr || target.empty() || creds == nullptr) {
    return absl::InvalidArgumentError(
        "DPUmesh gRPC channel requires runtime, target and credentials");
  }
  if (HasChannelArgument(args.c_channel_args(), GRPC_ARG_EVENT_ENGINE)) {
    return absl::InvalidArgumentError(
        "DPUmesh gRPC owns the channel EventEngine; a caller-supplied "
        "GRPC_ARG_EVENT_ENGINE is not supported");
  }

  auto owner = std::make_shared<DmeshChannelOwner>();
  const std::shared_ptr<Executor> callback_executor =
      runtime->callback_executor();
  owner->event_engine = std::make_shared<DmeshClientEventEngine>(
      DialThrough(std::move(runtime), target), callback_executor);

  ::grpc::ChannelArguments channel_args = args;
  internal::SetDefaultAuthorityIfAbsent(target, &channel_args);
  std::shared_ptr<EventEngine> event_engine = owner->event_engine;
  channel_args.SetPointerWithVtable(
      GRPC_ARG_EVENT_ENGINE, &event_engine,
      grpc_event_engine::experimental::grpc_event_engine_arg_vtable());
  owner->channel =
      ::grpc::CreateCustomChannel(kSyntheticTarget, creds, channel_args);
  ::grpc::Channel* const channel = owner->channel.get();
  return std::shared_ptr<::grpc::Channel>(std::move(owner), channel);
}

struct DmeshGrpcServerAttachment::State {
  void Accept(DmeshReactor::ConnectedTransport connected) {
    std::lock_guard<std::mutex> lock(mu);
    if (!attached) return;
    const absl::Status status = Inject(std::move(connected));
    if (!status.ok() && on_error) on_error(status);
  }

  absl::Status Inject(DmeshReactor::ConnectedTransport connected) {
    auto allocator = allocator_factory();
    if (!allocator.IsValid()) {
      return absl::ResourceExhaustedError(
          "DPUmesh gRPC allocator factory returned an invalid allocator");
    }
    const auto peer = PeerAddress(connected);
    const auto local = LocalAddress(connected);
    return listener->AcceptConnectedEndpoint(std::make_unique<DmeshEndpoint>(
        std::move(connected.transport), callback_executor, std::move(allocator),
        peer, local));
  }

  ::grpc::experimental::PassiveListener* const listener;
  const std::shared_ptr<Executor> callback_executor;
  const MemoryAllocatorFactory allocator_factory;
  const GrpcServerAcceptErrorCallback on_error;
  // Held across an injection, so Detach() waits for one under way.
  std::mutex mu{};
  bool attached = true;
};

DmeshGrpcServerAttachment::DmeshGrpcServerAttachment(
    std::shared_ptr<DmeshRuntime> runtime, std::shared_ptr<State> state)
    : runtime_(std::move(runtime)), state_(std::move(state)) {}

DmeshGrpcServerAttachment::~DmeshGrpcServerAttachment() { Detach(); }

void DmeshGrpcServerAttachment::Detach() {
  if (state_ == nullptr) return;
  {
    std::lock_guard<std::mutex> lock(state_->mu);
    state_->attached = false;
  }
  (void)runtime_->SetAcceptCallback({});
  state_.reset();
  runtime_.reset();
}

absl::StatusOr<std::unique_ptr<DmeshGrpcServerAttachment>>
AttachDmeshGrpcServer(std::shared_ptr<DmeshRuntime> runtime,
                      ::grpc::experimental::PassiveListener* passive_listener,
                      MemoryAllocatorFactory allocator_factory,
                      GrpcServerAcceptErrorCallback on_error) {
  if (runtime == nullptr || passive_listener == nullptr) {
    return absl::InvalidArgumentError(
        "DPUmesh gRPC server attachment requires runtime and listener");
  }
  if (!allocator_factory) allocator_factory = MakeUnlimitedAllocator;

  auto state = std::shared_ptr<DmeshGrpcServerAttachment::State>(
      new DmeshGrpcServerAttachment::State{
          passive_listener, runtime->callback_executor(),
          std::move(allocator_factory), std::move(on_error)});
  const absl::Status status = runtime->SetAcceptCallback(
      [state](DmeshReactor::ConnectedTransport connected) {
        state->Accept(std::move(connected));
      });
  if (!status.ok()) return status;
  return std::unique_ptr<DmeshGrpcServerAttachment>(
      new DmeshGrpcServerAttachment(std::move(runtime), std::move(state)));
}

}  // namespace dpumesh::grpc
