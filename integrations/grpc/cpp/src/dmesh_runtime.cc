#include "dmesh_runtime.h"

#include <errno.h>

#include <cstdlib>
#include <memory>
#include <utility>

#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "thread_executor.h"
#include "prepared_flows.h"

namespace dpumesh::grpc {

DmeshRuntime::DmeshRuntime(
    std::unique_ptr<DmeshApiOps> ops, dmesh_channel_t* channel, int post_max,
    std::shared_ptr<Executor> callback_executor)
    : ops_(std::move(ops)),
      channel_(channel),
      post_max_(post_max),
      callback_executor_(std::move(callback_executor)) {}

absl::StatusOr<DmeshRuntime::Options> DmeshRuntime::OptionsFromEnvironment() {
  Options options;
  const char* value = std::getenv("DPUMESH_REACTORS");
  if (value == nullptr || *value == '\0') return options;
  char* end = nullptr;
  errno = 0;
  const unsigned long count = std::strtoul(value, &end, 10);
  if (errno != 0 || *end != '\0' || count == 0 || count > kMaxReactors) {
    return absl::InvalidArgumentError(absl::StrCat(
        "DPUMESH_REACTORS must be 1..", kMaxReactors, ", got \"", value, "\""));
  }
  options.reactor_count = count;
  return options;
}

absl::StatusOr<std::shared_ptr<DmeshRuntime>> DmeshRuntime::Create(
    std::unique_ptr<DmeshApiOps> ops) {
  return Create(std::move(ops), std::shared_ptr<Executor>());
}

absl::StatusOr<std::shared_ptr<DmeshRuntime>> DmeshRuntime::Create(
    std::unique_ptr<DmeshApiOps> ops, Options options) {
  return Create(std::move(ops), nullptr, options);
}

absl::StatusOr<std::shared_ptr<DmeshRuntime>> DmeshRuntime::Create(
    std::unique_ptr<DmeshApiOps> ops,
    std::shared_ptr<Executor> callback_executor) {
  auto options = OptionsFromEnvironment();
  if (!options.ok()) return options.status();
  return Create(std::move(ops), std::move(callback_executor), *options);
}

absl::StatusOr<std::shared_ptr<DmeshRuntime>> DmeshRuntime::Create(
    std::unique_ptr<DmeshApiOps> ops,
    std::shared_ptr<Executor> callback_executor, Options options) {
  if (ops == nullptr) {
    return absl::InvalidArgumentError("DPUmesh runtime requires native ops");
  }
  if (options.reactor_count == 0) {
    return absl::InvalidArgumentError(
        "DPUmesh runtime requires at least one reactor");
  }

  // Normal receive and TX_READY progress stays on the QP's reactor. One
  // callback executor, shared by every shard, carries connect/accept delivery
  // and the endpoint completions deliberately deferred by DmeshEndpoint.
  if (callback_executor == nullptr) {
    callback_executor = std::make_shared<ThreadExecutor>();
  }

  errno = 0;
  dmesh_channel_t* channel = ops->CreateChannel();
  if (channel == nullptr) {
    return absl::UnavailableError(absl::StrCat(
        "dmesh_create_channel failed: errno=", errno));
  }

  const int post_max = ops->PostMax(channel);
  if (post_max <= 0) {
    ops->DestroyChannel(channel);
    return absl::InternalError(absl::StrCat(
        "dmesh_post_max returned invalid value ", post_max));
  }

  auto runtime = std::shared_ptr<DmeshRuntime>(new DmeshRuntime(
      std::move(ops), channel, post_max, std::move(callback_executor)));
  runtime->reactors_.reserve(options.reactor_count);
  auto prepared = std::make_shared<PreparedFlows>(runtime->ops_.get());
  for (size_t i = 0; i < options.reactor_count; ++i) {
    auto reactor = DmeshReactor::Create(
        runtime->ops_.get(), channel, post_max, runtime->callback_executor_,
        options.reactor, prepared);
    if (!reactor.ok()) {
      runtime.reset();
      return reactor.status();
    }
    runtime->reactors_.push_back(std::move(*reactor));
  }
  // Only now, with every reactor in place to take what it accepts.
  DmeshRuntime* const self = runtime.get();
  const absl::Status listening = runtime->reactors_.front()->Listen(
      [self](dmesh_qp_t* qp) { self->Route(qp); });
  if (!listening.ok()) return listening;
  return runtime;
}

DmeshRuntime::~DmeshRuntime() {
  // The listening reactor first: it hands accepted streams to the others.
  if (!reactors_.empty()) reactors_.front()->Shutdown();
  reactors_.clear();
  if (channel_ != nullptr) {
    ops_->DestroyChannel(channel_);
    channel_ = nullptr;
  }
}

DmeshReactor& DmeshRuntime::NextReactor() {
  const size_t index =
      next_reactor_.fetch_add(1, std::memory_order_relaxed) % reactors_.size();
  return *reactors_[index];
}

void DmeshRuntime::Connect(std::string service,
                           DmeshReactor::ConnectCallback callback) {
  NextReactor().Connect(std::move(service), std::move(callback));
}

void DmeshRuntime::Route(dmesh_qp_t* qp) {
  if (!NextReactor().Adopt(qp)) ops_->DestroyQp(qp);
}

DmeshReactor::Stats DmeshRuntime::stats() const {
  DmeshReactor::Stats total;
  for (const auto& reactor : reactors_) {
    const DmeshReactor::Stats shard = reactor->stats();
    total.receive_credit_hold_dropped += shard.receive_credit_hold_dropped;
    total.drain_budget_exhausted += shard.drain_budget_exhausted;
  }
  return total;
}

absl::Status DmeshRuntime::SetAcceptCallback(
    DmeshReactor::AcceptCallback callback) {
  size_t installed = 0;
  for (; installed < reactors_.size(); ++installed) {
    const absl::Status status =
        reactors_[installed]->SetAcceptCallback(callback);
    if (!status.ok()) {
      while (installed > 0) {
        --installed;
        (void)reactors_[installed]->SetAcceptCallback({});
      }
      return status;
    }
  }
  return absl::OkStatus();
}

}  // namespace dpumesh::grpc
