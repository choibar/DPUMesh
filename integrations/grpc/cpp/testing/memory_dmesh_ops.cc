#include "memory_dmesh_ops.h"

#include <errno.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include <algorithm>
#include <utility>

namespace dpumesh::grpc::testing {
namespace {

int MakeEventFd() { return ::eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK); }

void Settle(int fd) {
  uint64_t value;
  [[maybe_unused]] const ssize_t result = ::read(fd, &value, sizeof(value));
}

}  // namespace

MemoryDmeshApiOps::MemoryDmeshApiOps(int post_max)
    : channel_fd_(MakeEventFd()) {
  channel_.block_size = post_max;
}

MemoryDmeshApiOps::~MemoryDmeshApiOps() {
  for (const auto& [handle, qp] : qps_) {
    if (qp->fd >= 0) ::close(qp->fd);
  }
  ::close(channel_fd_);
}

int MemoryDmeshApiOps::DestroyChannel(dmesh_channel_t* /*channel*/) {
  std::lock_guard<std::mutex> lock(mu_);
  for (const auto& [handle, qp] : qps_) {
    const bool offered =
        std::find(inbound_.begin(), inbound_.end(), qp.get()) != inbound_.end();
    if (qp->fd >= 0 && !offered) {
      errno = EBUSY;
      return -1;
    }
  }
  return 0;
}

int MemoryDmeshApiOps::PostMax(dmesh_channel_t* channel) {
  return channel->block_size;
}

int MemoryDmeshApiOps::ChannelFd(dmesh_channel_t* /*channel*/) {
  return channel_fd_;
}

dmesh_qp_t* MemoryDmeshApiOps::Accept(dmesh_channel_t* /*channel*/) {
  std::lock_guard<std::mutex> lock(mu_);
  if (inbound_.empty()) {
    Settle(channel_fd_);
    errno = EAGAIN;
    return nullptr;
  }
  Qp* const qp = inbound_.front();
  inbound_.pop_front();
  return &qp->value;
}

int MemoryDmeshApiOps::QpFd(dmesh_qp_t* handle) {
  std::lock_guard<std::mutex> lock(mu_);
  const Qp* const qp = Find(handle);
  if (qp == nullptr) return -1;
  Raise(qp->fd);
  return qp->fd;
}

int MemoryDmeshApiOps::DestroyQp(dmesh_qp_t* qp) { return Destroy(qp, false); }

int MemoryDmeshApiOps::AbortQp(dmesh_qp_t* qp) { return Destroy(qp, true); }

int MemoryDmeshApiOps::Destroy(dmesh_qp_t* handle, bool abort) {
  std::lock_guard<std::mutex> lock(mu_);
  Qp* const qp = Find(handle);
  if (qp == nullptr) return -1;
  ::close(qp->fd);
  qp->fd = -1;
  for (const dmesh_event_t& event : qp->events) {
    if (event._rx_token >= 0) Release(event._rx_token);
  }
  qp->events.clear();
  AfterDestroy(qp, abort);
  return 0;
}

void* MemoryDmeshApiOps::Alloc(dmesh_qp_t* handle, uint32_t len) {
  std::lock_guard<std::mutex> lock(mu_);
  Qp* const qp = Find(handle);
  if (qp == nullptr) return nullptr;
  const bool valid =
      len != 0 && len <= static_cast<uint32_t>(channel_.block_size);
  const int error = valid ? BeforeAlloc(qp) : EINVAL;
  if (error != 0) {
    errno = error;
    return nullptr;
  }
  qp->reservation.assign(len, 0);
  return qp->reservation.data();
}

int MemoryDmeshApiOps::PostSend(dmesh_qp_t* handle, const void* buffer,
                                uint32_t len) {
  std::lock_guard<std::mutex> lock(mu_);
  Qp* const qp = Find(handle);
  if (qp == nullptr) return -1;
  std::vector<uint8_t> bytes = std::move(qp->reservation);
  qp->reservation.clear();
  const bool valid = len != 0 && len <= bytes.size() && buffer == bytes.data();
  int error = EINVAL;
  if (valid) {
    bytes.resize(len);
    error = Send(qp, std::move(bytes));
  }
  errno = error;
  return error == 0 ? 0 : -1;
}

int MemoryDmeshApiOps::PollQp(dmesh_qp_t* handle, dmesh_event_t* events,
                              int max_events) {
  std::lock_guard<std::mutex> lock(mu_);
  Qp* const qp = Find(handle);
  if (qp == nullptr) return -1;
  int count = 0;
  while (count < max_events && !qp->events.empty()) {
    events[count++] = qp->events.front();
    qp->events.pop_front();
  }
  if (count == 0) Settle(qp->fd);
  return count;
}

void MemoryDmeshApiOps::ReleaseRxBuffer(dmesh_channel_t* /*channel*/,
                                        dmesh_event_t* event) {
  std::lock_guard<std::mutex> lock(mu_);
  Release(event->_rx_token);
  event->_rx_token = -1;
  event->buf = nullptr;
}

void MemoryDmeshApiOps::Release(int32_t token) {
  const auto found = receives_.find(token);
  if (found == receives_.end()) return;
  Qp* const receiver = found->second.receiver;
  receives_.erase(found);
  AfterRelease(receiver);
}

void MemoryDmeshApiOps::AddQp(std::unique_ptr<Qp> qp, int role) {
  qp->fd = MakeEventFd();
  qp->value.ep = &channel_;
  qp->value.role = role;
  qp->value.local_port = next_port_++;
  qp->value.rx_slot = -1;
  dmesh_qp_t* const handle = &qp->value;
  qps_.emplace(handle, std::move(qp));
}

void MemoryDmeshApiOps::Offer(Qp* qp) {
  inbound_.push_back(qp);
  Raise(channel_fd_);
}

MemoryDmeshApiOps::Qp* MemoryDmeshApiOps::FindAny(dmesh_qp_t* qp) const {
  const auto found = qps_.find(qp);
  return found == qps_.end() ? nullptr : found->second.get();
}

MemoryDmeshApiOps::Qp* MemoryDmeshApiOps::Find(dmesh_qp_t* handle) {
  Qp* const qp = FindAny(handle);
  if (qp != nullptr && qp->fd >= 0) return qp;
  errno = EINVAL;
  return nullptr;
}

void MemoryDmeshApiOps::PushEvent(Qp* qp, dmesh_event_type_t type,
                                  const void* buffer, size_t length,
                                  int32_t token) {
  dmesh_event_t event{};
  event.qp = &qp->value;
  event.type = type;
  event.buf = static_cast<const uint8_t*>(buffer);
  event.len = static_cast<uint32_t>(length);
  event._rx_token = token;
  qp->events.push_back(event);
  Raise(qp->fd);
}

void MemoryDmeshApiOps::PushReceive(Qp* qp, std::vector<uint8_t> bytes) {
  const int32_t token = next_token_++;
  const auto& receive =
      receives_.emplace(token, Receive{qp, std::move(bytes)}).first->second;
  PushEvent(qp, DMESH_EVENT_RECV, receive.bytes.data(), receive.bytes.size(),
            token);
}

void MemoryDmeshApiOps::Raise(int fd) {
  const uint64_t one = 1;
  [[maybe_unused]] const ssize_t result = ::write(fd, &one, sizeof(one));
}

}  // namespace dpumesh::grpc::testing
