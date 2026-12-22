#ifndef DPUMESH_GRPC_DMESH_GRPC_RUNTIME_H
#define DPUMESH_GRPC_DMESH_GRPC_RUNTIME_H

#include <functional>
#include <memory>
#include <string>

#include <grpc/event_engine/memory_allocator.h>
#include <grpcpp/channel.h>
#include <grpcpp/passive_listener.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/support/channel_arguments.h>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "dmesh_runtime.h"

namespace dpumesh::grpc {

namespace internal {

// Sets `target` as the authority only when the application omitted it.
void SetDefaultAuthorityIfAbsent(const std::string& target,
                                 ::grpc::ChannelArguments* args);

}  // namespace internal

// Lazy gRPC channel for a "<host>:<port>" service target. Each gRPC connection
// opens one QP. The channel shares ownership of the runtime, and DPUmesh owns
// GRPC_ARG_EVENT_ENGINE. Dropping the last returned shared_ptr resets its
// native QPs even if gRPC keeps internal Endpoint objects on its asynchronous
// cleanup schedule.
absl::StatusOr<std::shared_ptr<::grpc::Channel>> CreateDmeshChannel(
    std::shared_ptr<DmeshRuntime> runtime, const std::string& target,
    const std::shared_ptr<::grpc::ChannelCredentials>& creds,
    const ::grpc::ChannelArguments& args = {});

using MemoryAllocatorFactory =
    std::function<grpc_event_engine::experimental::MemoryAllocator()>;
using GrpcServerAcceptErrorCallback = std::function<void(const absl::Status&)>;

// Hands the runtime's inbound connections to a started gRPC PassiveListener
// until Detach(), which waits for a connection being handed over. The
// attachment shares ownership of the runtime; the listener must outlive it.
class DmeshGrpcServerAttachment final {
 public:
  ~DmeshGrpcServerAttachment();

  DmeshGrpcServerAttachment(const DmeshGrpcServerAttachment&) = delete;
  DmeshGrpcServerAttachment& operator=(const DmeshGrpcServerAttachment&) =
      delete;

  // Not callable from the accept-error callback, which it would wait for.
  void Detach();

 private:
  struct State;

  friend absl::StatusOr<std::unique_ptr<DmeshGrpcServerAttachment>>
  AttachDmeshGrpcServer(std::shared_ptr<DmeshRuntime>,
                        ::grpc::experimental::PassiveListener*,
                        MemoryAllocatorFactory, GrpcServerAcceptErrorCallback);

  DmeshGrpcServerAttachment(std::shared_ptr<DmeshRuntime> runtime,
                            std::shared_ptr<State> state);

  std::shared_ptr<DmeshRuntime> runtime_;
  std::shared_ptr<State> state_;
};

// An omitted allocator factory uses malloc under no memory quota.
absl::StatusOr<std::unique_ptr<DmeshGrpcServerAttachment>>
AttachDmeshGrpcServer(std::shared_ptr<DmeshRuntime> runtime,
                      ::grpc::experimental::PassiveListener* passive_listener,
                      MemoryAllocatorFactory allocator_factory = {},
                      GrpcServerAcceptErrorCallback on_error = {});

}  // namespace dpumesh::grpc

#endif  // DPUMESH_GRPC_DMESH_GRPC_RUNTIME_H
