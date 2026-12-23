#include "fake_dmesh_ops.h"

#include <errno.h>

#include <mutex>
#include <utility>

#include "forwarding_dmesh_ops.h"

namespace dpumesh::grpc::testing {

using Lock = std::lock_guard<std::mutex>;

std::unique_ptr<DmeshApiOps> FakeDmesh::Ops(std::shared_ptr<FakeDmesh> fake) {
  return std::make_unique<ForwardingDmeshApiOps>(std::move(fake));
}

void FakeDmesh::FailNextCreateQp(int error) {
  Lock lock(mu_);
  next_create_error_ = error;
}

void FakeDmesh::BlockCreates(bool blocked) {
  Lock lock(mu_);
  creates_blocked_ = blocked;
  creates_unblocked_.notify_all();
}

void FakeDmesh::SetAllocError(dmesh_qp_t* qp, int error) {
  Lock lock(mu_);
  Live(qp)->alloc_error = error;
}

void FakeDmesh::FailNextPost(dmesh_qp_t* qp, int error) {
  Lock lock(mu_);
  Live(qp)->next_post_error = error;
}

void FakeDmesh::FailNextPoll(dmesh_qp_t* qp, int error) {
  Lock lock(mu_);
  Live(qp)->next_poll_error = error;
  Raise(Live(qp)->fd);
}

void FakeDmesh::InjectReceives(dmesh_qp_t* qp,
                               const std::vector<std::string>& receives) {
  Lock lock(mu_);
  Qp* const live = Live(qp);
  if (live == nullptr) return;
  for (const std::string& bytes : receives) {
    PushReceive(live, {bytes.begin(), bytes.end()});
  }
}

void FakeDmesh::InjectEvent(dmesh_qp_t* qp, dmesh_event_type_t type) {
  Lock lock(mu_);
  if (Qp* const live = Live(qp)) PushEvent(live, type);
}

void FakeDmesh::InjectPrepare(dmesh_qp_t* qp, const std::string& target) {
  Lock lock(mu_);
  FakeQp* const live = Live(qp);
  live->prepare_targets.push_back(target);
  PushEvent(live, DMESH_EVENT_PREPARE, live->prepare_targets.back().data(),
            target.size());
}

dmesh_qp_t* FakeDmesh::InjectConnection(const std::string& first_bytes) {
  Lock lock(mu_);
  auto owned = std::make_unique<FakeQp>();
  FakeQp* const qp = owned.get();
  AddQp(std::move(owned), DMESH_ROLE_SERVER);
  if (!first_bytes.empty()) {
    PushReceive(qp, {first_bytes.begin(), first_bytes.end()});
  }
  Offer(qp);
  return &qp->value;
}

FakeDmesh::Counts FakeDmesh::counts() const {
  Lock lock(mu_);
  return counts_;
}

std::vector<FakeDmesh::Dial> FakeDmesh::Dials() const {
  Lock lock(mu_);
  return dials_;
}

std::vector<std::string> FakeDmesh::Posts(dmesh_qp_t* qp) const {
  Lock lock(mu_);
  return Any(qp).posts;
}

size_t FakeDmesh::AllocCalls(dmesh_qp_t* qp) const {
  Lock lock(mu_);
  return Any(qp).alloc_calls;
}

std::thread::id FakeDmesh::PollThread(dmesh_qp_t* qp) const {
  Lock lock(mu_);
  return Any(qp).poll_thread;
}

int FakeDmesh::DestroyChannel(dmesh_channel_t* channel) {
  const int result = MemoryDmeshApiOps::DestroyChannel(channel);
  Lock lock(mu_);
  if (result == 0) ++counts_.channel_destroys;
  return result;
}

dmesh_qp_t* FakeDmesh::CreateQp(dmesh_channel_t* /*channel*/,
                                const char* target) {
  std::unique_lock<std::mutex> lock(mu_);
  ++counts_.creates;
  creates_unblocked_.wait(lock, [this] { return !creates_blocked_; });
  if (next_create_error_ != 0) {
    errno = std::exchange(next_create_error_, 0);
    return nullptr;
  }
  auto qp = std::make_unique<FakeQp>();
  dmesh_qp_t* const handle = &qp->value;
  AddQp(std::move(qp), DMESH_ROLE_CLIENT);
  dials_.push_back(Dial{target, handle});
  return handle;
}

int FakeDmesh::SpareReady(dmesh_qp_t* qp) {
  Lock lock(mu_);
  if (Live(qp) == nullptr) return -1;
  ++counts_.spares_ready;
  return 0;
}

int FakeDmesh::PollQp(dmesh_qp_t* handle, dmesh_event_t* events,
                      int max_events) {
  {
    Lock lock(mu_);
    FakeQp* const qp = Live(handle);
    if (qp == nullptr) return -1;
    qp->batch_in_use = false;
    const std::thread::id caller = std::this_thread::get_id();
    if (qp->poll_thread == std::thread::id()) qp->poll_thread = caller;
    if (qp->poll_thread != caller) ++counts_.foreign_polls;
    if (qp->next_poll_error != 0) {
      errno = std::exchange(qp->next_poll_error, 0);
      return -1;
    }
  }
  const int count = MemoryDmeshApiOps::PollQp(handle, events, max_events);
  Lock lock(mu_);
  Live(handle)->batch_in_use = count > 0;
  return count;
}

int FakeDmesh::BeforeAlloc(Qp* qp) {
  auto* const fake = static_cast<FakeQp*>(qp);
  ++fake->alloc_calls;
  return fake->alloc_error;
}

int FakeDmesh::Send(Qp* qp, std::vector<uint8_t> bytes) {
  auto* const fake = static_cast<FakeQp*>(qp);
  if (fake->next_post_error != 0) {
    return std::exchange(fake->next_post_error, 0);
  }
  fake->posts.emplace_back(bytes.begin(), bytes.end());
  return 0;
}

void FakeDmesh::AfterRelease(Qp* /*receiver*/) { ++counts_.releases; }

void FakeDmesh::AfterDestroy(Qp* qp, bool aborted) {
  ++counts_.destroys;
  if (aborted) ++counts_.aborts;
  if (static_cast<FakeQp*>(qp)->batch_in_use) ++counts_.mid_batch_destroys;
}

}  // namespace dpumesh::grpc::testing
