#ifndef DPUMESH_GRPC_TESTING_FORWARDING_DMESH_OPS_H
#define DPUMESH_GRPC_TESTING_FORWARDING_DMESH_OPS_H

#include <memory>
#include <utility>

#include "dmesh_api_ops.h"

namespace dpumesh::grpc::testing {

// Passes every call on. A runtime owns its operations; through this the caller
// keeps `target` too, or overrides the calls it observes.
class ForwardingDmeshApiOps : public DmeshApiOps {
 public:
  explicit ForwardingDmeshApiOps(std::shared_ptr<DmeshApiOps> target)
      : target_(std::move(target)) {}

  dmesh_channel_t* CreateChannel() override { return target_->CreateChannel(); }
  int DestroyChannel(dmesh_channel_t* channel) override {
    return target_->DestroyChannel(channel);
  }
  int PostMax(dmesh_channel_t* channel) override {
    return target_->PostMax(channel);
  }
  int ChannelFd(dmesh_channel_t* channel) override {
    return target_->ChannelFd(channel);
  }
  dmesh_qp_t* Accept(dmesh_channel_t* channel) override {
    return target_->Accept(channel);
  }
  dmesh_qp_t* CreateQp(dmesh_channel_t* channel, const char* target) override {
    return target_->CreateQp(channel, target);
  }
  int QpFd(dmesh_qp_t* qp) override { return target_->QpFd(qp); }
  int SpareReady(dmesh_qp_t* qp) override { return target_->SpareReady(qp); }
  int DestroyQp(dmesh_qp_t* qp) override { return target_->DestroyQp(qp); }
  int AbortQp(dmesh_qp_t* qp) override { return target_->AbortQp(qp); }
  void* Alloc(dmesh_qp_t* qp, uint32_t len) override {
    return target_->Alloc(qp, len);
  }
  int PostSend(dmesh_qp_t* qp, const void* buffer, uint32_t len) override {
    return target_->PostSend(qp, buffer, len);
  }
  int PollQp(dmesh_qp_t* qp, dmesh_event_t* events, int max_events) override {
    return target_->PollQp(qp, events, max_events);
  }
  void ReleaseRxBuffer(dmesh_channel_t* channel,
                       dmesh_event_t* event) override {
    target_->ReleaseRxBuffer(channel, event);
  }

 private:
  const std::shared_ptr<DmeshApiOps> target_;
};

}  // namespace dpumesh::grpc::testing

#endif  // DPUMESH_GRPC_TESTING_FORWARDING_DMESH_OPS_H
