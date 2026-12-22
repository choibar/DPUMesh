#ifndef DPUMESH_GRPC_TESTS_FAKE_DMESH_OPS_H
#define DPUMESH_GRPC_TESTS_FAKE_DMESH_OPS_H

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "memory_dmesh_ops.h"

namespace dpumesh::grpc::testing {

// Native operations a test drives: it plays the peer, injects faults and reads
// what the adapter did.
class FakeDmesh final : public MemoryDmeshApiOps {
 public:
  explicit FakeDmesh(int post_max = 65536) : MemoryDmeshApiOps(post_max) {}

  // The operations to give a runtime; the fake itself stays with the test.
  static std::unique_ptr<DmeshApiOps> Ops(std::shared_ptr<FakeDmesh> fake);

  // ---- faults; an error is an errno value ----

  void FailNextCreateQp(int error);
  // Keeps CreateQp() from returning.
  void BlockCreates(bool blocked);
  // Every allocation fails until the error is 0 again.
  void SetAllocError(dmesh_qp_t* qp, int error);
  void FailNextPost(dmesh_qp_t* qp, int error);
  void FailNextPoll(dmesh_qp_t* qp, int error);

  // ---- the peer; events for a destroyed QP are dropped ----

  // Queued together, so one poll can return them all.
  void InjectReceives(dmesh_qp_t* qp, const std::vector<std::string>& receives);
  void InjectReceive(dmesh_qp_t* qp, const std::string& bytes) {
    InjectReceives(qp, {bytes});
  }
  // An event without a payload.
  void InjectEvent(dmesh_qp_t* qp, dmesh_event_type_t type);
  void InjectPrepare(dmesh_qp_t* qp, const std::string& target);
  // A stream for the channel to accept, holding `first_bytes` as a receive.
  dmesh_qp_t* InjectConnection(const std::string& first_bytes);

  // ---- what the adapter did ----

  struct Counts {
    size_t creates = 0;
    size_t spares_ready = 0;
    size_t releases = 0;
    size_t destroys = 0;  // aborts included
    size_t aborts = 0;
    size_t channel_destroys = 0;
    // Destroys while the last poll's events could still be in use.
    size_t mid_batch_destroys = 0;
    // Polls off the thread that polled the QP first.
    size_t foreign_polls = 0;
  };
  Counts counts() const;

  struct Dial {
    std::string target;
    dmesh_qp_t* qp;
  };
  std::vector<Dial> Dials() const;
  std::vector<std::string> Posts(dmesh_qp_t* qp) const;
  size_t AllocCalls(dmesh_qp_t* qp) const;
  // The thread that polls the QP; empty until it was polled.
  std::thread::id PollThread(dmesh_qp_t* qp) const;

  int DestroyChannel(dmesh_channel_t* channel) override;
  dmesh_qp_t* CreateQp(dmesh_channel_t* channel, const char* target) override;
  int SpareReady(dmesh_qp_t* qp) override;
  int PollQp(dmesh_qp_t* qp, dmesh_event_t* events, int max_events) override;

 private:
  struct FakeQp final : Qp {
    int alloc_error = 0;
    int next_post_error = 0;
    int next_poll_error = 0;
    size_t alloc_calls = 0;
    std::vector<std::string> posts;
    std::deque<std::string> prepare_targets;
    std::thread::id poll_thread;
    bool batch_in_use = false;
  };

  int BeforeAlloc(Qp* qp) override;
  int Send(Qp* qp, std::vector<uint8_t> bytes) override;
  void AfterRelease(Qp* receiver) override;
  void AfterDestroy(Qp* qp, bool aborted) override;

  FakeQp* Live(dmesh_qp_t* qp) { return static_cast<FakeQp*>(Find(qp)); }
  const FakeQp& Any(dmesh_qp_t* qp) const {
    return static_cast<const FakeQp&>(*FindAny(qp));
  }

  Counts counts_;
  std::vector<Dial> dials_;
  int next_create_error_ = 0;
  bool creates_blocked_ = false;
  std::condition_variable creates_unblocked_;
};

}  // namespace dpumesh::grpc::testing

#endif  // DPUMESH_GRPC_TESTS_FAKE_DMESH_OPS_H
