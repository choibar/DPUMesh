#ifndef DPUMESH_GRPC_DMESH_RUNTIME_H
#define DPUMESH_GRPC_DMESH_RUNTIME_H

#include <atomic>
#include <cstddef>
#include <memory>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "dmesh_api_ops.h"
#include "dmesh_reactor.h"
#include "executor.h"
#include "spare_flows.h"

namespace dpumesh::grpc {

// The process's DPUmesh channel, N independent reactors and one callback
// executor. The first reactor also waits on the channel; connections, dialed
// or accepted, are spread round-robin over the reactors. A connection's
// receives and TX-ready events stay on its reactor; the callback executor
// carries connect and accept deliveries and the endpoint completions that
// DmeshEndpoint defers.
class DmeshRuntime final {
 public:
  struct Options {
    size_t reactor_count = 1;
  };

  // The largest reactor count DPUMESH_REACTORS may ask for.
  static constexpr size_t kMaxReactors = 64;

  // Without `options`, DPUMESH_REACTORS sets the reactor count (1 when it is
  // unset). Without `callback_executor`, the runtime makes one with a worker
  // thread of its own.
  static absl::StatusOr<std::shared_ptr<DmeshRuntime>> Create(
      std::unique_ptr<DmeshApiOps> ops,
      std::shared_ptr<Executor> callback_executor = nullptr);
  static absl::StatusOr<std::shared_ptr<DmeshRuntime>> Create(
      std::unique_ptr<DmeshApiOps> ops, Options options,
      std::shared_ptr<Executor> callback_executor = nullptr);

  ~DmeshRuntime();

  DmeshRuntime(const DmeshRuntime&) = delete;
  DmeshRuntime& operator=(const DmeshRuntime&) = delete;

  void Connect(std::string service, DmeshReactor::ConnectCallback callback);
  absl::Status SetAcceptCallback(DmeshReactor::AcceptCallback callback);
  int post_max() const { return post_max_; }
  size_t reactor_count() const { return reactors_.size(); }
  const std::shared_ptr<Executor>& callback_executor() const {
    return callback_executor_;
  }
  // Summed over every reactor.
  DmeshReactor::Stats stats() const;

 private:
  DmeshRuntime(std::unique_ptr<DmeshApiOps> ops, dmesh_channel_t* channel,
               int post_max, std::shared_ptr<Executor> callback_executor);

  absl::Status Start(size_t reactor_count);
  DmeshReactor& NextReactor();

  const std::unique_ptr<DmeshApiOps> ops_;
  dmesh_channel_t* const channel_;
  const int post_max_;
  const std::shared_ptr<Executor> callback_executor_;
  std::unique_ptr<SpareFlows> spare_flows_;
  std::vector<std::unique_ptr<DmeshReactor>> reactors_;
  std::atomic<size_t> next_reactor_{0};
};

}  // namespace dpumesh::grpc

#endif  // DPUMESH_GRPC_DMESH_RUNTIME_H
