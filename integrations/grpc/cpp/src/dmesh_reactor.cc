#include "dmesh_reactor.h"

#include <errno.h>
#include <pthread.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <system_error>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "absl/strings/str_cat.h"
#include "absl/types/span.h"
#include "spare_flows.h"

namespace dpumesh::grpc {
namespace {

using Task = absl::AnyInvocable<void()>;

// Receive events one connection may hold credit for. Each flow has a window of
// its own, and the DPU lands at most 126 unread batches in it (its descriptor
// slots), so holding them all is bounded and a stalled reader gets
// backpressure, not a failed connection.
constexpr size_t kMaxHeldReceives = 128;

// Events one poll returns.
constexpr int kPollBatch = 64;

// Polls one loop iteration spends on a QP before it returns to the command
// queue, so a saturated QP still yields to commands, the other QPs and the
// stop request. Its fd stays readable, so the next wait returns it.
constexpr int kPollsPerDrain = 8;

// Ready fds one epoll_wait returns.
constexpr int kReadyBatch = 64;

absl::Status ErrnoStatus(const char* operation, int error_number) {
  const std::string message =
      absl::StrCat(operation, " failed: errno=", error_number, " (",
                   std::generic_category().message(error_number), ")");
  switch (error_number) {
    case ENOENT:
    case EBADMSG:
    case EIO:
      return absl::UnavailableError(message);
    case ENOMEM:
    case EMFILE:
    case ENOSPC:
      return absl::ResourceExhaustedError(message);
    case EINVAL:
      return absl::InternalError(message);
    default:
      return absl::UnknownError(message);
  }
}

absl::Status ShuttingDown() {
  return absl::UnavailableError("DPUmesh reactor is shutting down");
}

// One QP and its place between the reactor and a sink. Only the owner thread
// uses it, except where a member says otherwise.
struct Connection : std::enable_shared_from_this<Connection> {
  Connection(dmesh_qp_t* qp, int fd, std::string service)
      : qp(qp), fd(fd), service(std::move(service)) {}

  // Both end with the connection's close, which first sets `closing`.
  dmesh_qp_t* const qp;
  const int fd;
  // The dialed target, which is also a reconnect's spare key; empty on an
  // accepted connection.
  const std::string service;

  // Serializes transmits on any thread against the owner, the only writer of
  // `closing` and `remote_eof`; its own unlocked reads of them are safe. Never
  // held across a sink call: the endpoint takes its own lock first, so the
  // reverse order deadlocks.
  std::mutex transmit_mu;
  bool closing = false;
  bool remote_eof = false;

  std::weak_ptr<ConnectionSink> sink;
  // What arrived before a sink was bound.
  std::vector<uint8_t> unbound_bytes;
  absl::Status unbound_failure;
  // Receives whose credit is withheld while the sink's queue is above its
  // high-water mark.
  std::vector<dmesh_event_t> held_receives;
  // Reset the stream instead of closing it after the written bytes.
  bool abort = false;
  // Any thread: a close is queued or under way.
  std::atomic<bool> close_requested{false};
};

using ConnectionPtr = std::shared_ptr<Connection>;

}  // namespace

class DmeshReactor::Impl final
    : public std::enable_shared_from_this<DmeshReactor::Impl> {
 public:
  Impl(DmeshApiOps* ops, dmesh_channel_t* channel, int post_max,
       std::shared_ptr<Executor> callback_executor, SpareFlows* spare_flows)
      : ops_(ops),
        channel_(channel),
        post_max_(static_cast<size_t>(post_max)),
        callback_executor_(std::move(callback_executor)),
        spare_flows_(spare_flows) {}

  ~Impl() {
    if (command_fd_ >= 0) ::close(command_fd_);
    if (epoll_fd_ >= 0) ::close(epoll_fd_);
  }

  // ---- any thread ----

  absl::Status Start() {
    epoll_fd_ = ::epoll_create1(EPOLL_CLOEXEC);
    if (epoll_fd_ < 0) return ErrnoStatus("epoll_create1", errno);
    command_fd_ = ::eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    if (command_fd_ < 0) return ErrnoStatus("eventfd", errno);
    if (!Watch(command_fd_, &command_fd_)) {
      return ErrnoStatus("epoll_ctl", errno);
    }
    try {
      owner_thread_ = std::thread([self = shared_from_this()] {
        // Named so per-thread CPU shows the owner.
        pthread_setname_np(pthread_self(), "dmesh-reactor");
        self->ThreadMain();
      });
    } catch (const std::system_error& error) {
      return absl::InternalError(absl::StrCat(
          "failed to start DPUmesh reactor thread: ", error.what()));
    }
    return absl::OkStatus();
  }

  void Shutdown() {
    std::lock_guard<std::mutex> shutdown_lock(shutdown_mu_);
    if (!owner_thread_.joinable()) return;
    {
      std::lock_guard<std::mutex> lock(command_mu_);
      stopping_.store(true, std::memory_order_release);
      WakeOwner();
    }
    owner_thread_.join();
  }

  void Connect(std::string service, ConnectCallback callback) {
    if (service.empty()) {
      DeliverConnect(std::move(callback), absl::InvalidArgumentError(
                                              "DPUmesh service name is empty"));
      return;
    }
    // Shared so a refused command leaves the callback here.
    auto shared_callback =
        std::make_shared<ConnectCallback>(std::move(callback));
    const bool queued = Enqueue(
        [this, service = std::move(service), shared_callback]() mutable {
          DialOnOwner(std::move(service), std::move(*shared_callback));
        });
    if (!queued) DeliverConnect(std::move(*shared_callback), ShuttingDown());
  }

  absl::Status Listen(InboundRouter route) {
    return RunOnOwner([this, route = std::move(route)]() mutable {
      return ListenOnOwner(std::move(route));
    });
  }

  bool Adopt(dmesh_qp_t* qp) {
    return Enqueue([this, qp] { AdoptOnOwner(qp); });
  }

  absl::Status SetAcceptCallback(AcceptCallback callback) {
    return RunOnOwner([this, callback = std::move(callback)]() mutable {
      accept_callback_ = std::move(callback);
      return absl::OkStatus();
    });
  }

  Stats stats() const {
    return {receive_credit_hold_dropped_.load(std::memory_order_relaxed),
            drain_budget_exhausted_.load(std::memory_order_relaxed)};
  }

 private:
  // One connection's transport. It holds the reactor weakly, so it may outlive
  // the runtime.
  class Transport final : public EndpointTransport {
   public:
    Transport(std::weak_ptr<Impl> reactor, ConnectionPtr connection,
              size_t post_max)
        : reactor_(std::move(reactor)),
          connection_(std::move(connection)),
          post_max_(post_max) {}

    ~Transport() override { Close(); }

    void BindSink(std::weak_ptr<ConnectionSink> sink) override {
      if (auto reactor = reactor_.lock()) {
        reactor->BindSink(connection_, std::move(sink));
      }
    }

    size_t MaxPostSize() const override { return post_max_; }

    PostResult Post(size_t length, FillBuffer fill) override {
      if (auto reactor = reactor_.lock()) {
        return reactor->Post(connection_.get(), length, fill);
      }
      return PostResult::Failed(
          absl::UnavailableError("DPUmesh reactor no longer exists"));
    }

    void ResumeReceive() override {
      if (auto reactor = reactor_.lock()) reactor->ResumeReceive(connection_);
    }

    void Close() override {
      if (auto reactor = reactor_.lock()) {
        reactor->RequestClose(connection_, /*abort=*/false);
      }
    }

   private:
    const std::weak_ptr<Impl> reactor_;
    const ConnectionPtr connection_;
    const size_t post_max_;
  };

  // Queues `task` for the owner thread; false once the reactor shuts down. The
  // owner runs every queued task before it exits, so a task may name `this`.
  bool Enqueue(Task task) {
    std::lock_guard<std::mutex> lock(command_mu_);
    if (stopping_.load(std::memory_order_relaxed)) return false;
    // The eventfd stays signalled until the owner drains it, so only the first
    // task needs a wake.
    if (commands_.empty()) WakeOwner();
    commands_.push_back(std::move(task));
    return true;
  }

  void WakeOwner() {
    const uint64_t one = 1;
    [[maybe_unused]] const ssize_t written =
        ::write(command_fd_, &one, sizeof(one));
  }

  // Runs `task` on the owner thread and waits for its result.
  absl::Status RunOnOwner(absl::AnyInvocable<absl::Status()> task) {
    // Shared: the owner may still be inside set_value() when this returns.
    auto result = std::make_shared<std::promise<absl::Status>>();
    std::future<absl::Status> done = result->get_future();
    if (!Enqueue([task = std::move(task), result]() mutable {
          result->set_value(task());
        })) {
      return ShuttingDown();
    }
    return done.get();
  }

  void DeliverConnect(ConnectCallback callback,
                      absl::StatusOr<ConnectedTransport> result) {
    callback_executor_->Run(
        [callback = std::move(callback), result = std::move(result)]() mutable {
          callback(std::move(result));
        });
  }

  void BindSink(const ConnectionPtr& connection,
                std::weak_ptr<ConnectionSink> weak_sink) {
    if (Enqueue([this, connection, weak_sink] {
          BindSinkOnOwner(connection, weak_sink);
        })) {
      return;
    }
    callback_executor_->Run([weak_sink = std::move(weak_sink)] {
      if (auto sink = weak_sink.lock()) sink->OnTransportError(ShuttingDown());
    });
  }

  PostResult Post(Connection* connection, size_t length, FillBuffer fill) {
    // The lock spans reserve, fill and submit: a QP holds one reservation at a
    // time.
    std::lock_guard<std::mutex> lock(connection->transmit_mu);
    if (connection->closing) {
      return PostResult::Failed(
          absl::UnavailableError("DPUmesh connection is closed"));
    }
    void* const buffer =
        ops_->Alloc(connection->qp, static_cast<uint32_t>(length));
    if (buffer == nullptr) {
      const int error_number = errno;
      if (error_number != EAGAIN) {
        return PostResult::Failed(ErrnoStatus("dmesh_alloc", error_number));
      }
      if (!connection->remote_eof) return PostResult::WouldBlock();
      // A closed peer returns no more credits, so TX_READY would never come.
      return PostResult::Failed(absl::UnavailableError(
          "DPUmesh peer closed while transmit was blocked"));
    }
    fill(static_cast<uint8_t*>(buffer));
    if (ops_->PostSend(connection->qp, buffer, static_cast<uint32_t>(length)) !=
        0) {
      return PostResult::Failed(ErrnoStatus("dmesh_post_send", errno));
    }
    return PostResult::Accepted();
  }

  void ResumeReceive(const ConnectionPtr& connection) {
    Enqueue([this, connection] { ReleaseHeldCredits(connection.get()); });
  }

  // Closes the connection after its written bytes or, with `abort`, resets it.
  // The first request wins.
  void RequestClose(const ConnectionPtr& connection, bool abort) {
    if (connection->close_requested.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    Enqueue([this, connection, abort] {
      if (connection->closing) return;
      connection->abort = abort;
      BeginClose(connection);
    });
  }

  // ---- owner thread ----

  void ThreadMain() {
    epoll_event ready[kReadyBatch];
    for (;;) {
      const int count = ::epoll_wait(epoll_fd_, ready, kReadyBatch, -1);
      if (count < 0 && errno != EINTR) break;
      bool channel_ready = false;
      for (int i = 0; i < count; ++i) {
        const void* tag = ready[i].data.ptr;
        if (tag == &command_fd_) DrainCommandFd();
        if (tag == &channel_fd_) channel_ready = true;
      }

      RunCommands();
      if (stopping_.load(std::memory_order_acquire)) break;
      if (channel_ready) AcceptAll();
      for (int i = 0; i < count; ++i) {
        void* const tag = ready[i].data.ptr;
        if (tag == &command_fd_ || tag == &channel_fd_) continue;
        DrainQp(static_cast<Connection*>(tag)->shared_from_this());
      }
      DestroyClosingQps();
    }

    RunCommands();
    for (const auto& [qp, connection] : connections_) {
      FailConnection(connection,
                     absl::CancelledError("DPUmesh reactor shutdown"));
    }
    DestroyClosingQps();
  }

  void DrainCommandFd() {
    uint64_t value;
    [[maybe_unused]] const ssize_t consumed =
        ::read(command_fd_, &value, sizeof(value));
  }

  // Runs the commands queued so far. One queued meanwhile raises the command
  // fd again and runs in the next iteration.
  void RunCommands() {
    std::vector<Task> commands;
    {
      std::lock_guard<std::mutex> lock(command_mu_);
      commands.swap(commands_);
    }
    for (Task& command : commands) command();
  }

  bool Watch(int fd, void* tag) {
    epoll_event event{};
    event.events = EPOLLIN;
    event.data.ptr = tag;
    return ::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &event) == 0;
  }

  void Unwatch(int fd) {
    (void)::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
  }

  void DialOnOwner(std::string service, ConnectCallback callback) {
    if (stopping_.load(std::memory_order_acquire)) {
      DeliverConnect(std::move(callback), ShuttingDown());
      return;
    }
    dmesh_qp_t* qp = spare_flows_->Take(service);
    if (qp == nullptr) qp = ops_->CreateQp(channel_, service.c_str());
    if (qp == nullptr) {
      DeliverConnect(std::move(callback),
                     ErrnoStatus("dmesh_create_qp", errno));
      return;
    }
    DeliverConnect(std::move(callback), AddConnection(qp, std::move(service)));
  }

  absl::Status ListenOnOwner(InboundRouter route) {
    const int fd = ops_->ChannelFd(channel_);
    if (fd < 0) return ErrnoStatus("dmesh_channel_fd", errno);
    if (!Watch(fd, &channel_fd_)) return ErrnoStatus("epoll_ctl", errno);
    channel_fd_ = fd;
    route_ = std::move(route);
    return absl::OkStatus();
  }

  // The channel's work and its inbound streams. A session that is gone stops
  // the watch: each QP's own poll then reports the loss.
  void AcceptAll() {
    while (dmesh_qp_t* qp = ops_->Accept(channel_)) route_(qp);
    if (errno != EAGAIN) Unwatch(channel_fd_);
  }

  void AdoptOnOwner(dmesh_qp_t* qp) {
    if (!accept_callback_ || stopping_.load(std::memory_order_acquire)) {
      ops_->DestroyQp(qp);
      return;
    }
    auto connected = AddConnection(qp, /*service=*/"");
    if (!connected.ok()) return;
    callback_executor_->Run([callback = accept_callback_,
                             connected = std::move(*connected)]() mutable {
      callback(std::move(connected));
    });
  }

  // Owns a new QP and watches its fd; on failure the QP is destroyed.
  absl::StatusOr<ConnectedTransport> AddConnection(dmesh_qp_t* qp,
                                                   std::string service) {
    const int fd = ops_->QpFd(qp);
    if (fd < 0) {
      const absl::Status status = ErrnoStatus("dmesh_qp_fd", errno);
      ops_->DestroyQp(qp);
      return status;
    }
    auto connection = std::make_shared<Connection>(qp, fd, std::move(service));
    if (!Watch(fd, connection.get())) {
      const absl::Status status = ErrnoStatus("epoll_ctl", errno);
      ops_->DestroyQp(qp);
      return status;
    }
    connections_.emplace(qp, connection);

    ConnectedTransport connected;
    connected.transport =
        std::make_unique<Transport>(weak_from_this(), connection, post_max_);
    connected.abort = [weak_reactor = weak_from_this(), connection] {
      if (auto reactor = weak_reactor.lock()) {
        reactor->RequestClose(connection, /*abort=*/true);
      }
    };
    connected.local_port = qp->local_port;
    connected.peer_pod = qp->remote_pod;
    connected.peer_port = qp->remote_port;
    return connected;
  }

  // Delivers what arrived before `weak_sink` was bound.
  void BindSinkOnOwner(const ConnectionPtr& connection,
                       const std::weak_ptr<ConnectionSink>& weak_sink) {
    connection->sink = weak_sink;
    const auto sink = weak_sink.lock();
    if (sink == nullptr) return;
    const std::vector<uint8_t> bytes = std::move(connection->unbound_bytes);
    if (!bytes.empty()) {
      const ReceiveOutcome outcome = sink->OnIncomingData(bytes);
      if (!outcome.status.ok()) {
        FailConnection(connection, outcome.status);
        return;
      }
    }
    if (!connection->unbound_failure.ok()) {
      sink->OnTransportError(connection->unbound_failure);
    } else if (connection->remote_eof) {
      sink->OnRemoteEof();
    } else if (connection->closing) {
      sink->OnTransportError(
          absl::UnavailableError("DPUmesh connection closed before binding"));
    }
  }

  // Polls the QP until it is empty, which settles its fd for the next wait, or
  // the budget is spent.
  void DrainQp(const ConnectionPtr& connection) {
    for (int poll = 0; poll < kPollsPerDrain; ++poll) {
      const int count =
          ops_->PollQp(connection->qp, events_.data(), kPollBatch);
      if (count == 0) return;
      if (count < 0) {
        FailConnection(connection, ErrnoStatus("dmesh_poll_qp", errno));
        return;
      }
      // A run of receives reaches the sink as one delivery.
      dmesh_event_t* const end = events_.data() + count;
      for (dmesh_event_t* event = events_.data(); event != end;) {
        dmesh_event_t* const run_end =
            std::find_if(event, end, [](const dmesh_event_t& candidate) {
              return candidate.type != DMESH_EVENT_RECV;
            });
        if (run_end == event) {
          HandleControlEvent(connection, *event);
          ++event;
        } else {
          HandleReceives(connection, absl::MakeSpan(event, run_end));
          event = run_end;
        }
      }
    }
    drain_budget_exhausted_.fetch_add(1, std::memory_order_relaxed);
  }

  void HandleReceives(const ConnectionPtr& connection,
                      absl::Span<dmesh_event_t> receives) {
    if (connection->closing) {
      ReleaseCredits(receives);
      return;
    }
    if (connection->remote_eof) {
      ReleaseCredits(receives);
      FailConnection(
          connection,
          absl::UnavailableError("DPUmesh delivered data after remote FIN"));
      return;
    }
    const auto sink = connection->sink.lock();
    if (sink == nullptr) {
      KeepUntilBound(connection, receives);
      return;
    }

    size_t length = 0;
    for (const dmesh_event_t& receive : receives) length += receive.len;
    const ReceiveOutcome outcome =
        sink->OnIncomingData(length, [receives](uint8_t* destination) {
          for (const dmesh_event_t& receive : receives) {
            std::memcpy(destination, receive.buf, receive.len);
            destination += receive.len;
          }
        });
    if (outcome.hold_credit) {
      HoldCredits(connection, receives);
    } else {
      ReleaseCredits(receives);
    }
    if (!outcome.status.ok()) FailConnection(connection, outcome.status);
  }

  // Copies receives that precede the sink. Connect and accept delivery are
  // asynchronous, so a stalled callback executor must not turn that gap into
  // an unbounded queue.
  void KeepUntilBound(const ConnectionPtr& connection,
                      absl::Span<dmesh_event_t> receives) {
    std::vector<uint8_t>& bytes = connection->unbound_bytes;
    for (const dmesh_event_t& receive : receives) {
      if (receive.len > kReceiveHighWaterBytes - bytes.size()) {
        FailConnection(
            connection,
            absl::ResourceExhaustedError(
                "DPUmesh endpoint binding did not keep up with receive data"));
        break;
      }
      bytes.insert(bytes.end(), receive.buf, receive.buf + receive.len);
    }
    ReleaseCredits(receives);
  }

  // Withholds the receives' credit, so the transport lands no more bytes for
  // the connection until a read drains the sink's queue. A peer that keeps
  // sending would grow that queue without a bound, so the cap fails closed.
  void HoldCredits(const ConnectionPtr& connection,
                   absl::Span<dmesh_event_t> receives) {
    std::vector<dmesh_event_t>& held = connection->held_receives;
    const size_t kept =
        std::min(receives.size(), kMaxHeldReceives - held.size());
    held.insert(held.end(), receives.begin(), receives.begin() + kept);
    if (kept == receives.size()) return;
    receive_credit_hold_dropped_.fetch_add(receives.size() - kept,
                                           std::memory_order_relaxed);
    ReleaseCredits(receives.subspan(kept));
    FailConnection(
        connection,
        absl::ResourceExhaustedError(
            "DPUmesh receive backpressure retention limit exceeded"));
  }

  void ReleaseCredits(absl::Span<dmesh_event_t> receives) {
    for (dmesh_event_t& receive : receives) {
      ops_->ReleaseRxBuffer(channel_, &receive);
    }
  }

  void ReleaseHeldCredits(Connection* connection) {
    ReleaseCredits(absl::MakeSpan(connection->held_receives));
    connection->held_receives.clear();
  }

  // Every event but RECV.
  void HandleControlEvent(const ConnectionPtr& connection,
                          const dmesh_event_t& event) {
    if (connection->closing) return;
    switch (event.type) {
      case DMESH_EVENT_TX_READY:
        // The endpoint knows whether a write waits for it.
        if (auto sink = connection->sink.lock()) sink->OnWritable();
        return;
      case DMESH_EVENT_TX_ERROR:
        FailConnection(connection, absl::UnavailableError(
                                       "DPUmesh background transmit failed"));
        return;
      case DMESH_EVENT_RECV_FIN: {
        if (connection->remote_eof) return;
        {
          // A post that blocks from here on fails instead of waiting. The
          // endpoint itself fails a write that already waits.
          std::lock_guard<std::mutex> lock(connection->transmit_mu);
          connection->remote_eof = true;
        }
        if (auto sink = connection->sink.lock()) sink->OnRemoteEof();
        return;
      }
      case DMESH_EVENT_PREPARE:
        if (connection->remote_eof) return;
        spare_flows_->Prepare(
            connection->service,
            std::string(reinterpret_cast<const char*>(event.buf), event.len));
        return;
      case DMESH_EVENT_SCALE:  // clients of this adapter do not scale
        return;
      default:
        FailConnection(connection,
                       absl::InternalError("unknown DPUmesh event type"));
    }
  }

  void FailConnection(const ConnectionPtr& connection, absl::Status status) {
    if (connection->closing) return;
    BeginClose(connection);
    if (auto sink = connection->sink.lock()) {
      sink->OnTransportError(std::move(status));
    } else {
      connection->unbound_failure = std::move(status);
    }
  }

  // Stops the connection's transmits and queues its QP's destruction for the
  // end of the loop iteration, when no event batch can name it.
  void BeginClose(const ConnectionPtr& connection) {
    connection->close_requested.store(true, std::memory_order_release);
    {
      std::lock_guard<std::mutex> lock(connection->transmit_mu);
      connection->closing = true;
    }
    closing_connections_.push_back(connection);
  }

  void DestroyClosingQps() {
    for (const ConnectionPtr& connection : closing_connections_) {
      ReleaseHeldCredits(connection.get());
      Unwatch(connection->fd);
      if (connection->abort) {
        ops_->AbortQp(connection->qp);
      } else {
        ops_->DestroyQp(connection->qp);
      }
      connections_.erase(connection->qp);
    }
    closing_connections_.clear();
  }

  DmeshApiOps* const ops_;
  dmesh_channel_t* const channel_;
  const size_t post_max_;
  const std::shared_ptr<Executor> callback_executor_;
  SpareFlows* const spare_flows_;

  std::atomic<uint64_t> receive_credit_hold_dropped_{0};
  std::atomic<uint64_t> drain_budget_exhausted_{0};

  std::mutex shutdown_mu_;
  std::thread owner_thread_;

  std::mutex command_mu_;
  std::vector<Task> commands_;
  // Set under command_mu_, so no command is queued behind it.
  std::atomic<bool> stopping_{false};
  // An eventfd, raised when commands_ or stopping_ needs the owner.
  int command_fd_ = -1;

  // The owner's epoll set holds the command fd, every live QP's fd and, on the
  // listening reactor, the channel's fd. Their tags are &command_fd_, the
  // Connection and &channel_fd_.
  int epoll_fd_ = -1;
  int channel_fd_ = -1;
  InboundRouter route_;
  AcceptCallback accept_callback_;
  std::array<dmesh_event_t, kPollBatch> events_;
  std::unordered_map<dmesh_qp_t*, ConnectionPtr> connections_;
  std::vector<ConnectionPtr> closing_connections_;
};

absl::StatusOr<std::unique_ptr<DmeshReactor>> DmeshReactor::Create(
    DmeshApiOps* ops, dmesh_channel_t* channel, int post_max,
    std::shared_ptr<Executor> callback_executor, SpareFlows* spare_flows) {
  auto impl = std::make_shared<Impl>(ops, channel, post_max,
                                     std::move(callback_executor), spare_flows);
  const absl::Status status = impl->Start();
  if (!status.ok()) return status;
  return std::unique_ptr<DmeshReactor>(new DmeshReactor(std::move(impl)));
}

DmeshReactor::DmeshReactor(std::shared_ptr<Impl> impl)
    : impl_(std::move(impl)) {}

DmeshReactor::~DmeshReactor() { Shutdown(); }

void DmeshReactor::Connect(std::string service, ConnectCallback callback) {
  impl_->Connect(std::move(service), std::move(callback));
}

absl::Status DmeshReactor::Listen(InboundRouter route) {
  return impl_->Listen(std::move(route));
}

bool DmeshReactor::Adopt(dmesh_qp_t* qp) { return impl_->Adopt(qp); }

absl::Status DmeshReactor::SetAcceptCallback(AcceptCallback callback) {
  return impl_->SetAcceptCallback(std::move(callback));
}

void DmeshReactor::Shutdown() { impl_->Shutdown(); }

DmeshReactor::Stats DmeshReactor::stats() const { return impl_->stats(); }

}  // namespace dpumesh::grpc
