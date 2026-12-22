#ifndef DPUMESH_GRPC_THREAD_EXECUTOR_H
#define DPUMESH_GRPC_THREAD_EXECUTOR_H

#include <condition_variable>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#include "absl/functional/any_invocable.h"
#include "executor.h"

namespace dpumesh::grpc {

// One worker thread that runs tasks in order; it claims the whole queue per
// wake. The destructor runs the tasks already queued and refuses later ones.
class ThreadExecutor final : public Executor {
 public:
  ThreadExecutor();
  ~ThreadExecutor() override;

  void Run(absl::AnyInvocable<void()> task) override;

 private:
  // Co-owned by the worker, which keeps it alive across a detached shutdown.
  struct State {
    std::mutex mu;
    std::condition_variable changed;
    std::vector<absl::AnyInvocable<void()>> queue;
    bool stopping = false;
  };

  static void ThreadMain(const std::shared_ptr<State>& state);

  const std::shared_ptr<State> state_;
  std::thread worker_;
};

}  // namespace dpumesh::grpc

#endif  // DPUMESH_GRPC_THREAD_EXECUTOR_H
