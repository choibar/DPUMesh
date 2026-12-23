#ifndef DPUMESH_GRPC_SPARE_FLOWS_H
#define DPUMESH_GRPC_SPARE_FLOWS_H

#include <chrono>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>

#include "dmesh_api_ops.h"

namespace dpumesh::grpc {

// The flows opened for DMESH_EVENT_PREPARE, each held for its service's next
// dial, which may land on any reactor. Opening a flow waits for the DPU, so it
// happens on a thread of its own: the source reactor keeps delivering the
// stream being moved. A spare carries no bytes; the client that takes it runs
// the whole HTTP/2 handshake.
class SpareFlows final {
 public:
  SpareFlows(DmeshApiOps* ops, dmesh_channel_t* channel);
  ~SpareFlows();

  // Opens a flow to `target` for the next dial of `service`, unless one is
  // open or being opened.
  void Prepare(const std::string& service, const std::string& target);

  // The flow held for `service`, now the caller's, or nullptr.
  dmesh_qp_t* Take(const std::string& service);

 private:
  using Clock = std::chrono::steady_clock;
  struct Spare {
    dmesh_qp_t* qp = nullptr;  // nullptr until the flow is open
    Clock::time_point expires;
  };
  struct Request {
    std::string service;
    std::string target;
  };

  void ThreadMain();
  // The methods below require `lock` on mu_ and release it around native calls
  // that may wait.
  void OpenNext(std::unique_lock<std::mutex>* lock);
  void Destroy(dmesh_qp_t* qp, std::unique_lock<std::mutex>* lock);

  DmeshApiOps* const ops_;
  dmesh_channel_t* const channel_;
  std::mutex mu_;
  std::condition_variable changed_;
  std::unordered_map<std::string, Spare> spares_;
  std::deque<Request> requests_;
  bool stopping_ = false;
  std::thread worker_;
};

}  // namespace dpumesh::grpc

#endif  // DPUMESH_GRPC_SPARE_FLOWS_H
