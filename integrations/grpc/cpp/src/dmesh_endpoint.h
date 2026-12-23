#ifndef DPUMESH_GRPC_DMESH_ENDPOINT_H
#define DPUMESH_GRPC_DMESH_ENDPOINT_H

#include <memory>

#include <grpc/event_engine/event_engine.h>
#include <grpc/event_engine/memory_allocator.h>

#include "absl/functional/any_invocable.h"
#include "absl/status/status.h"
#include "endpoint_transport.h"
#include "executor.h"

namespace dpumesh::grpc {

// One DPUmesh connection as a gRPC EventEngine endpoint. Read and write
// completions run on the thread that finishes the operation: the writer, or
// the reactor that delivers the event. The callback executor carries only the
// failures raised by Read()/Write() themselves, by EOF, by a transport error
// and by destruction.
class DmeshEndpoint final
    : public grpc_event_engine::experimental::EventEngine::Endpoint {
 public:
  using EventEngine = grpc_event_engine::experimental::EventEngine;
  using MemoryAllocator = grpc_event_engine::experimental::MemoryAllocator;
  using SliceBuffer = grpc_event_engine::experimental::SliceBuffer;

  DmeshEndpoint(std::unique_ptr<EndpointTransport> transport,
                std::shared_ptr<Executor> callback_executor,
                MemoryAllocator allocator,
                EventEngine::ResolvedAddress peer_address = {},
                EventEngine::ResolvedAddress local_address = {});
  ~DmeshEndpoint() override;

  DmeshEndpoint(const DmeshEndpoint&) = delete;
  DmeshEndpoint& operator=(const DmeshEndpoint&) = delete;

  bool Read(absl::AnyInvocable<void(absl::Status)> on_read, SliceBuffer* buffer,
            ReadArgs args) override;
  bool Write(absl::AnyInvocable<void(absl::Status)> on_writable,
             SliceBuffer* data, WriteArgs args) override;

  const EventEngine::ResolvedAddress& GetPeerAddress() const override;
  const EventEngine::ResolvedAddress& GetLocalAddress() const override;
  std::shared_ptr<TelemetryInfo> GetTelemetryInfo() const override;

 private:
  class State;

  const std::shared_ptr<State> state_;
  const EventEngine::ResolvedAddress peer_address_;
  const EventEngine::ResolvedAddress local_address_;
};

// Exact-size malloc slices under no memory quota, for endpoints gRPC hands no
// allocator.
grpc_event_engine::experimental::MemoryAllocator MakeUnlimitedAllocator();

}  // namespace dpumesh::grpc

#endif  // DPUMESH_GRPC_DMESH_ENDPOINT_H
