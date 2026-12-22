#ifndef DPUMESH_GRPC_TESTS_MANUAL_EXECUTOR_H
#define DPUMESH_GRPC_TESTS_MANUAL_EXECUTOR_H

#include <cstddef>
#include <deque>
#include <mutex>
#include <utility>

#include "absl/functional/any_invocable.h"
#include "executor.h"

namespace dpumesh::grpc::testing {

// Holds tasks until the test runs them.
class ManualExecutor final : public Executor {
 public:
  void Run(absl::AnyInvocable<void()> task) override {
    std::lock_guard<std::mutex> lock(mu_);
    tasks_.push_back(std::move(task));
  }

  size_t size() const {
    std::lock_guard<std::mutex> lock(mu_);
    return tasks_.size();
  }

  // Runs the queued tasks and those they queue.
  void RunAll() {
    std::unique_lock<std::mutex> lock(mu_);
    while (!tasks_.empty()) {
      absl::AnyInvocable<void()> task = std::move(tasks_.front());
      tasks_.pop_front();
      lock.unlock();
      task();
      task = nullptr;
      lock.lock();
    }
  }

 private:
  mutable std::mutex mu_;
  std::deque<absl::AnyInvocable<void()>> tasks_;
};

}  // namespace dpumesh::grpc::testing

#endif  // DPUMESH_GRPC_TESTS_MANUAL_EXECUTOR_H
