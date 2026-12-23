#include "dmesh_runtime.h"

#include <errno.h>

#include <cstdlib>
#include <utility>

#include "absl/strings/str_cat.h"
#include "thread_executor.h"

namespace dpumesh::grpc {
namespace {

absl::StatusOr<DmeshRuntime::Options> OptionsFromEnvironment() {
  DmeshRuntime::Options options;
  const char* value = std::getenv("DPUMESH_REACTORS");
  if (value == nullptr || *value == '\0') return options;
  char* end = nullptr;
  errno = 0;
  options.reactor_count = std::strtoul(value, &end, 10);
  if (errno != 0 || *end != '\0' || options.reactor_count == 0 ||
      options.reactor_count > DmeshRuntime::kMaxReactors) {
    return absl::InvalidArgumentError(
        absl::StrCat("DPUMESH_REACTORS must be 1..", DmeshRuntime::kMaxReactors,
                     ", got \"", value, "\""));
  }
  return options;
}

}  // namespace

absl::StatusOr<std::shared_ptr<DmeshRuntime>> DmeshRuntime::Create(
    std::unique_ptr<DmeshApiOps> ops,
    std::shared_ptr<Executor> callback_executor) {
  const auto options = OptionsFromEnvironment();
  if (!options.ok()) return options.status();
  return Create(std::move(ops), *options, std::move(callback_executor));
}

absl::StatusOr<std::shared_ptr<DmeshRuntime>> DmeshRuntime::Create(
    std::unique_ptr<DmeshApiOps> ops, Options options,
    std::shared_ptr<Executor> callback_executor) {
  if (options.reactor_count == 0) {
    return absl::InvalidArgumentError(
        "DPUmesh runtime requires at least one reactor");
  }
  if (callback_executor == nullptr) {
    callback_executor = std::make_shared<ThreadExecutor>();
  }

  dmesh_channel_t* const channel = ops->CreateChannel();
  if (channel == nullptr) {
    return absl::UnavailableError(
        absl::StrCat("dmesh_create_channel failed: errno=", errno));
  }
  const int post_max = ops->PostMax(channel);
  auto runtime = std::shared_ptr<DmeshRuntime>(new DmeshRuntime(
      std::move(ops), channel, post_max, std::move(callback_executor)));
  const absl::Status status = runtime->Start(options.reactor_count);
  if (!status.ok()) return status;
  return runtime;
}

DmeshRuntime::DmeshRuntime(std::unique_ptr<DmeshApiOps> ops,
                           dmesh_channel_t* channel, int post_max,
                           std::shared_ptr<Executor> callback_executor)
    : ops_(std::move(ops)),
      channel_(channel),
      post_max_(post_max),
      callback_executor_(std::move(callback_executor)),
      spare_flows_(std::make_unique<SpareFlows>(ops_.get(), channel_)) {}

absl::Status DmeshRuntime::Start(size_t reactor_count) {
  for (size_t i = 0; i < reactor_count; ++i) {
    auto reactor = DmeshReactor::Create(ops_.get(), channel_, post_max_,
                                        callback_executor_, spare_flows_.get());
    if (!reactor.ok()) return reactor.status();
    reactors_.push_back(std::move(*reactor));
  }
  // Only now is every reactor in place to take what the first one accepts.
  return reactors_.front()->Listen([this](dmesh_qp_t* qp) {
    if (!NextReactor().Adopt(qp)) ops_->DestroyQp(qp);
  });
}

DmeshRuntime::~DmeshRuntime() {
  // The listening reactor first: it hands accepted streams to the others.
  if (!reactors_.empty()) reactors_.front()->Shutdown();
  reactors_.clear();
  spare_flows_.reset();
  ops_->DestroyChannel(channel_);
}

DmeshReactor& DmeshRuntime::NextReactor() {
  const size_t index = next_reactor_.fetch_add(1, std::memory_order_relaxed);
  return *reactors_[index % reactors_.size()];
}

void DmeshRuntime::Connect(std::string service,
                           DmeshReactor::ConnectCallback callback) {
  NextReactor().Connect(std::move(service), std::move(callback));
}

absl::Status DmeshRuntime::SetAcceptCallback(
    DmeshReactor::AcceptCallback callback) {
  for (const auto& reactor : reactors_) {
    const absl::Status status = reactor->SetAcceptCallback(callback);
    if (!status.ok()) return status;
  }
  return absl::OkStatus();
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

}  // namespace dpumesh::grpc
