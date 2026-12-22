#include "spare_flows.h"

#include <algorithm>
#include <utility>

namespace dpumesh::grpc {
namespace {

constexpr size_t kMaxSpares = 32;
constexpr std::chrono::seconds kSpareLifetime(10);

}  // namespace

SpareFlows::SpareFlows(DmeshApiOps* ops, dmesh_channel_t* channel)
    : ops_(ops), channel_(channel), worker_([this] { ThreadMain(); }) {}

SpareFlows::~SpareFlows() {
  {
    std::lock_guard<std::mutex> lock(mu_);
    stopping_ = true;
  }
  changed_.notify_one();
  worker_.join();
  for (const auto& [service, spare] : spares_) {
    if (spare.qp != nullptr) ops_->DestroyQp(spare.qp);
  }
}

void SpareFlows::Prepare(const std::string& service,
                         const std::string& target) {
  std::lock_guard<std::mutex> lock(mu_);
  if (spares_.size() >= kMaxSpares) return;
  if (!spares_.emplace(service, Spare{}).second) return;
  requests_.push_back(Request{service, target});
  changed_.notify_one();
}

dmesh_qp_t* SpareFlows::Take(const std::string& service) {
  std::unique_lock<std::mutex> lock(mu_);
  const auto found = spares_.find(service);
  if (found == spares_.end() || found->second.qp == nullptr) return nullptr;
  const Spare spare = found->second;
  spares_.erase(found);
  if (Clock::now() < spare.expires) return spare.qp;
  Destroy(spare.qp, &lock);
  return nullptr;
}

void SpareFlows::ThreadMain() {
  std::unique_lock<std::mutex> lock(mu_);
  while (!stopping_) {
    if (!requests_.empty()) {
      OpenNext(&lock);
      continue;
    }
    // With no request left every spare is open.
    const auto oldest = std::min_element(
        spares_.begin(), spares_.end(), [](const auto& a, const auto& b) {
          return a.second.expires < b.second.expires;
        });
    if (oldest == spares_.end()) {
      changed_.wait(lock);
    } else if (const Spare spare = oldest->second;
               Clock::now() < spare.expires) {
      changed_.wait_until(lock, spare.expires);
    } else {
      spares_.erase(oldest);
      Destroy(spare.qp, &lock);
    }
  }
}

void SpareFlows::OpenNext(std::unique_lock<std::mutex>* lock) {
  const Request request = std::move(requests_.front());
  requests_.pop_front();
  lock->unlock();
  dmesh_qp_t* const qp = ops_->CreateQp(channel_, request.target.c_str());
  lock->lock();
  const auto spare = spares_.find(request.service);
  if (qp != nullptr && !stopping_) {
    // Held before the answer: the GOAWAY it triggers may redial at once.
    spare->second = Spare{qp, Clock::now() + kSpareLifetime};
    if (ops_->SpareReady(qp) == 0) return;
  }
  // The source stream keeps serving without a spare.
  spares_.erase(spare);
  if (qp != nullptr) Destroy(qp, lock);
}

void SpareFlows::Destroy(dmesh_qp_t* qp, std::unique_lock<std::mutex>* lock) {
  lock->unlock();
  ops_->DestroyQp(qp);
  lock->lock();
}

}  // namespace dpumesh::grpc
