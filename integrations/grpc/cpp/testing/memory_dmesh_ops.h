#ifndef DPUMESH_GRPC_TESTING_MEMORY_DMESH_OPS_H
#define DPUMESH_GRPC_TESTING_MEMORY_DMESH_OPS_H

#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <vector>

#include "dmesh_api_ops.h"

namespace dpumesh::grpc::testing {

// The native API in memory, with the contract the reactor relies on: the
// channel's fd and each QP's fd are real eventfds, readable while an accept or
// a poll has something to return, which settle when it returns nothing; a RECV
// holds one credit until ReleaseRxBuffer(); a destroyed QP returns the credit
// of the receives it never polled. A subclass decides where dialed QPs lead
// and where posted bytes go.
class MemoryDmeshApiOps : public DmeshApiOps {
 public:
  ~MemoryDmeshApiOps() override;

  dmesh_channel_t* CreateChannel() override { return &channel_; }
  // EBUSY while a QP it handed out is live.
  int DestroyChannel(dmesh_channel_t* channel) override;
  int PostMax(dmesh_channel_t* channel) override;
  int ChannelFd(dmesh_channel_t* channel) override;
  dmesh_qp_t* Accept(dmesh_channel_t* channel) override;
  // Raises the fd once, so the first wait polls.
  int QpFd(dmesh_qp_t* qp) override;
  int DestroyQp(dmesh_qp_t* qp) override;
  int AbortQp(dmesh_qp_t* qp) override;
  void* Alloc(dmesh_qp_t* qp, uint32_t len) override;
  int PostSend(dmesh_qp_t* qp, const void* buffer, uint32_t len) override;
  int PollQp(dmesh_qp_t* qp, dmesh_event_t* events, int max_events) override;
  void ReleaseRxBuffer(dmesh_channel_t* channel, dmesh_event_t* event) override;

 protected:
  // Kept after its destruction, so a test can still ask about it.
  struct Qp {
    virtual ~Qp() = default;

    dmesh_qp_t value{};
    int fd = -1;  // closed and -1 once the QP is destroyed
    std::deque<dmesh_event_t> events;
    std::vector<uint8_t> reservation;
  };

  explicit MemoryDmeshApiOps(int post_max);

  // What a subclass adds, called with mu_ held. An int is 0 or an errno value.
  virtual int BeforeAlloc(Qp* /*qp*/) { return 0; }
  virtual int Send(Qp* qp, std::vector<uint8_t> bytes) = 0;
  virtual void AfterRelease(Qp* /*receiver*/) {}
  virtual void AfterDestroy(Qp* /*qp*/, bool /*aborted*/) {}

  // The methods below require mu_.
  void AddQp(std::unique_ptr<Qp> qp, int role);
  // Lets Accept() return `qp`.
  void Offer(Qp* qp);
  // The live QP, or nullptr with EINVAL.
  Qp* Find(dmesh_qp_t* qp);
  // Whether the QP was ever added, live or not.
  Qp* FindAny(dmesh_qp_t* qp) const;
  void PushEvent(Qp* qp, dmesh_event_type_t type, const void* buffer = nullptr,
                 size_t length = 0, int32_t token = -1);
  void PushReceive(Qp* qp, std::vector<uint8_t> bytes);

  static void Raise(int fd);

  mutable std::mutex mu_;
  dmesh_channel_t channel_{};
  const int channel_fd_;

 private:
  struct Receive {
    Qp* receiver;
    std::vector<uint8_t> bytes;
  };

  int Destroy(dmesh_qp_t* qp, bool abort);
  void Release(int32_t token);

  uint16_t next_port_ = 1;
  int32_t next_token_ = 1;
  // Streams no Accept() has returned yet.
  std::deque<Qp*> inbound_;
  std::unordered_map<dmesh_qp_t*, std::unique_ptr<Qp>> qps_;
  // The receives whose credit is out, by token.
  std::unordered_map<int32_t, Receive> receives_;
};

}  // namespace dpumesh::grpc::testing

#endif  // DPUMESH_GRPC_TESTING_MEMORY_DMESH_OPS_H
