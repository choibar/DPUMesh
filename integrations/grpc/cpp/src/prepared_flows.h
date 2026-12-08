#ifndef DPUMESH_GRPC_PREPARED_FLOWS_H
#define DPUMESH_GRPC_PREPARED_FLOWS_H

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "dmesh_api_ops.h"

namespace dpumesh::grpc {

// Runtime-wide, unpolled native flows. Reconnect may land on any reactor.
// Native OPEN can wait for READY, so prepare on a control thread: the source
// reactor must keep delivering existing RPCs while the target is being built.
// The eventual client owns the full HTTP handshake; no bytes are fabricated.
class PreparedFlows final {
 public:
  explicit PreparedFlows(DmeshApiOps* ops) : ops_(ops), worker_([this] { Run(); }) {}
  ~PreparedFlows() {
    {
      std::lock_guard<std::mutex> lock(mu_);
      stopping_ = true;
    }
    changed_.notify_one();
    worker_.join();
    for (const auto& entry : flows_) ops_->DestroyQp(entry.second.qp);
  }

  void Prepare(dmesh_channel_t* channel, const std::string& service,
               const std::string& target) {
    std::lock_guard<std::mutex> lock(mu_);
    if (stopping_ || service.empty() || target.empty() || flows_.count(service) ||
        preparing_.count(service) || flows_.size() + preparing_.size() >= 32)
      return;
    preparing_.insert(service);
    pending_.push_back(Pending{channel, service, target});
    changed_.notify_one();
  }

  dmesh_qp_t* Take(const std::string& service) {
    std::unique_lock<std::mutex> lock(mu_);
    auto entry = flows_.find(service);
    if (entry == flows_.end()) return nullptr;
    auto* qp = entry->second.qp;
    const bool expired = Clock::now() >= entry->second.expires;
    flows_.erase(entry);
    if (!expired) return qp;
    lock.unlock();
    ops_->DestroyQp(qp);
    return nullptr;
  }

 private:
  using Clock = std::chrono::steady_clock;
  struct Entry { dmesh_qp_t* qp; Clock::time_point expires; };
  struct Pending { dmesh_channel_t* channel; std::string service, target; };

  void Run() {
    std::unique_lock<std::mutex> lock(mu_);
    while (!stopping_) {
      auto wake = Clock::time_point::max();
      dmesh_qp_t* expired = nullptr;
      for (auto entry = flows_.begin(); entry != flows_.end(); ++entry) {
        if (Clock::now() >= entry->second.expires) {
          expired = entry->second.qp;
          flows_.erase(entry);
          break;
        }
        wake = std::min(wake, entry->second.expires);
      }
      if (expired != nullptr) {
        lock.unlock();
        ops_->DestroyQp(expired);
        lock.lock();
        continue;
      }
      if (pending_.empty()) {
        if (wake == Clock::time_point::max()) changed_.wait(lock);
        else changed_.wait_until(lock, wake);
        continue;
      }
      auto request = std::move(pending_.front());
      pending_.pop_front();
      lock.unlock();
      // CreateQp returns only after the DPU's transport READY.
      auto* qp = ops_->CreateQp(request.channel, request.target.c_str());
      lock.lock();
      preparing_.erase(request.service);
      if (qp == nullptr) continue; // Keep the source serving on any failure.
      if (!stopping_) {
        flows_.emplace(request.service, Entry{qp, Clock::now() + std::chrono::seconds(10)});
        // Publish before ACK: the GOAWAY this triggers may immediately redial.
        // Take cannot consume/destroy the QP until this control send completes.
        if (ops_->SpareReady(qp) == 0) continue;
        flows_.erase(request.service);
      }
      lock.unlock();
      ops_->DestroyQp(qp);
      lock.lock();
    }
  }

  DmeshApiOps* const ops_;
  std::mutex mu_;
  std::condition_variable changed_;
  std::unordered_map<std::string, Entry> flows_;
  std::unordered_set<std::string> preparing_;
  std::deque<Pending> pending_;
  bool stopping_ = false;
  std::thread worker_;
};

}  // namespace dpumesh::grpc
#endif
