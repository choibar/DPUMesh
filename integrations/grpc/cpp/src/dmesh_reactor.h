#ifndef DPUMESH_GRPC_DMESH_REACTOR_H
#define DPUMESH_GRPC_DMESH_REACTOR_H

#include <cstdint>
#include <functional>
#include <memory>
#include <string>

#include "absl/functional/any_invocable.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "dmesh_api_ops.h"
#include "endpoint_transport.h"
#include "executor.h"

namespace dpumesh::grpc {

class SpareFlows;

// One shard of QPs and its single owner thread. The owner waits on its QPs'
// fds, is the sole caller of dmesh_poll_qp() for them and owns their
// lifecycle; no QP is destroyed while a returned event batch can still name
// it. One reactor also listens: it waits on the channel's fd and accepts.
// Transmit operations run on the writing thread or on the owner delivering
// TX_READY, under a per-connection lock, which the owner also takes before it
// destroys that connection's QP.
class DmeshReactor final {
 public:
  // Each field is sampled independently.
  struct Stats {
    // Receives that exceeded the per-connection credit-retention cap. The
    // connection is failed closed so its receive queue stays bounded.
    uint64_t receive_credit_hold_dropped = 0;
    // Drains that ended on the per-iteration poll budget with the QP non-empty.
    uint64_t drain_budget_exhausted = 0;
  };

  struct ConnectedTransport {
    std::unique_ptr<EndpointTransport> transport;
    // Resets the connection, whether or not `transport` still exists.
    std::function<void()> abort;
    // The two ends as the native API names them. The peer pair stays unset on
    // a client QP: the DPU selects the backend, so the host learns no peer pod.
    uint16_t local_port = 0;
    int peer_pod = -1;
    uint16_t peer_port = 0;
  };

  using ConnectCallback =
      absl::AnyInvocable<void(absl::StatusOr<ConnectedTransport>)>;
  using AcceptCallback = std::function<void(ConnectedTransport)>;
  // Places a stream the channel accepted on a reactor.
  using InboundRouter = std::function<void(dmesh_qp_t*)>;

  // `ops`, `channel` and `spare_flows` must outlive the reactor.
  static absl::StatusOr<std::unique_ptr<DmeshReactor>> Create(
      DmeshApiOps* ops, dmesh_channel_t* channel, int post_max,
      std::shared_ptr<Executor> callback_executor, SpareFlows* spare_flows);

  ~DmeshReactor();

  DmeshReactor(const DmeshReactor&) = delete;
  DmeshReactor& operator=(const DmeshReactor&) = delete;

  // Dials `service` on the owner thread; the callback executor delivers the
  // result.
  void Connect(std::string service, ConnectCallback callback);

  // Makes this the reactor that waits on the channel's fd: the session's
  // control work and the inbound streams, each handed to `route` on the owner
  // thread. Returns once the owner watches the fd.
  absl::Status Listen(InboundRouter route);

  // Takes an accepted QP: serves it with the accept callback, or destroys it
  // when none is installed. False when the reactor is shutting down; the QP
  // stays the caller's.
  bool Adopt(dmesh_qp_t* qp);

  // Installs or replaces the callback for inbound connections, which the
  // callback executor delivers; an empty one rejects them. Returns once the
  // owner has applied the change, so a caller may then advertise readiness.
  absl::Status SetAcceptCallback(AcceptCallback callback);

  // Idempotent. Existing connections receive a terminal error and their QPs
  // are closed on the owner thread before it exits.
  void Shutdown();

  Stats stats() const;

 private:
  class Impl;

  explicit DmeshReactor(std::shared_ptr<Impl> impl);

  const std::shared_ptr<Impl> impl_;
};

}  // namespace dpumesh::grpc

#endif  // DPUMESH_GRPC_DMESH_REACTOR_H
