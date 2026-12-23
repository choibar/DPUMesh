// Native operations that connect a process to itself: every dialed QP becomes
// an inbound stream the same process accepts. libdpumesh_stream_loopback.so
// exports the stream C ABI over them, so the language adapters run real gRPC
// clients and servers in their tests without a DOCA device.
//
// A sender whose peer holds `window` credits gets EAGAIN and, once one
// returns, TX_READY; a destroyed QP sends its peer RECV_FIN.
// DPUMESH_LOOPBACK_POST_MAX and DPUMESH_LOOPBACK_WINDOW override the post size
// (8064) and the window (64).
#include <errno.h>

#include <cstdlib>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include "dmesh_stream_internal.h"
#include "memory_dmesh_ops.h"

namespace dpumesh::grpc::testing {
namespace {

int PositiveEnv(const char* name, int fallback) {
  const char* value = std::getenv(name);
  const int parsed = value != nullptr ? std::atoi(value) : 0;
  return parsed > 0 ? parsed : fallback;
}

class LoopbackDmeshApiOps final : public MemoryDmeshApiOps {
 public:
  LoopbackDmeshApiOps()
      : MemoryDmeshApiOps(PositiveEnv("DPUMESH_LOOPBACK_POST_MAX", 8064)),
        window_(PositiveEnv("DPUMESH_LOOPBACK_WINDOW", 64)) {}

  dmesh_qp_t* CreateQp(dmesh_channel_t* /*channel*/,
                       const char* /*target*/) override {
    std::lock_guard<std::mutex> lock(mu_);
    auto client = std::make_unique<LoopbackQp>();
    auto server = std::make_unique<LoopbackQp>();
    client->peer = server.get();
    server->peer = client.get();
    LoopbackQp* const dialed = client.get();
    LoopbackQp* const accepted = server.get();
    AddQp(std::move(client), DMESH_ROLE_CLIENT);
    AddQp(std::move(server), DMESH_ROLE_SERVER);
    accepted->value.remote_pod = 1;  // this process, the loopback's only pod
    accepted->value.remote_port = dialed->value.local_port;
    Offer(accepted);
    return &dialed->value;
  }

  // The loopback never asks for a spare.
  int SpareReady(dmesh_qp_t* /*qp*/) override {
    errno = ENOTSUP;
    return -1;
  }

 private:
  struct LoopbackQp final : Qp {
    LoopbackQp* peer = nullptr;
    int credits_held = 0;  // for receives the peer sent
    bool blocked = false;  // an Alloc() found no credit
  };

  int BeforeAlloc(Qp* qp) override {
    auto* const sender = static_cast<LoopbackQp*>(qp);
    const LoopbackQp* const receiver = sender->peer;
    if (receiver->fd < 0 || receiver->credits_held < window_) return 0;
    sender->blocked = true;
    return EAGAIN;
  }

  // Bytes for a departed peer vanish, as on a reset stream.
  int Send(Qp* qp, std::vector<uint8_t> bytes) override {
    LoopbackQp* const receiver = static_cast<LoopbackQp*>(qp)->peer;
    if (receiver->fd < 0) return 0;
    ++receiver->credits_held;
    PushReceive(receiver, std::move(bytes));
    return 0;
  }

  void AfterRelease(Qp* qp) override {
    auto* const receiver = static_cast<LoopbackQp*>(qp);
    --receiver->credits_held;
    Unblock(receiver->peer);
  }

  void AfterDestroy(Qp* qp, bool /*aborted*/) override {
    LoopbackQp* const peer = static_cast<LoopbackQp*>(qp)->peer;
    if (peer->fd < 0) return;
    PushEvent(peer, DMESH_EVENT_RECV_FIN);
    Unblock(peer);
  }

  void Unblock(LoopbackQp* sender) {
    if (sender->fd < 0 || !sender->blocked) return;
    sender->blocked = false;
    PushEvent(sender, DMESH_EVENT_TX_READY);
  }

  const int window_;
};

}  // namespace
}  // namespace dpumesh::grpc::testing

extern "C" dms_runtime* dms_runtime_open(char* err, size_t err_len) {
  return dpumesh::grpc::OpenStreamRuntime(
      std::make_unique<dpumesh::grpc::testing::LoopbackDmeshApiOps>(), err,
      err_len);
}
