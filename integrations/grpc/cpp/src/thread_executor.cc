#include "thread_executor.h"

#include <pthread.h>

#include <utility>

namespace dpumesh::grpc {

ThreadExecutor::ThreadExecutor()
    : state_(std::make_shared<State>()),
      worker_([state = state_] { ThreadMain(state); }) {}

ThreadExecutor::~ThreadExecutor() {
  {
    std::lock_guard<std::mutex> lock(state_->mu);
    state_->stopping = true;
  }
  state_->changed.notify_one();
  // A task may drop the last reference to its own executor.
  if (worker_.get_id() == std::this_thread::get_id()) {
    worker_.detach();
  } else {
    worker_.join();
  }
}

void ThreadExecutor::Run(absl::AnyInvocable<void()> task) {
  {
    std::lock_guard<std::mutex> lock(state_->mu);
    if (state_->stopping) return;
    state_->queue.push_back(std::move(task));
  }
  state_->changed.notify_one();
}

void ThreadExecutor::ThreadMain(const std::shared_ptr<State>& state) {
  pthread_setname_np(pthread_self(), "dmesh-callback");
  std::vector<absl::AnyInvocable<void()>> batch;
  for (;;) {
    {
      std::unique_lock<std::mutex> lock(state->mu);
      state->changed.wait(
          lock, [&state] { return state->stopping || !state->queue.empty(); });
      if (state->queue.empty()) return;
      batch.swap(state->queue);
    }
    for (auto& task : batch) task();
    batch.clear();
  }
}

}  // namespace dpumesh::grpc
