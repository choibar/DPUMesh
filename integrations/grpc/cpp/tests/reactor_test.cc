// The reactor, the runtime and the gRPC bridges over a fake native channel.
#include <errno.h>
#include <stdlib.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <grpc/grpc.h>
#include <grpc/impl/channel_arg_names.h>
#include <grpcpp/security/credentials.h>

#include "absl/status/status.h"
#include "dmesh_endpoint.h"
#include "dmesh_grpc_runtime.h"
#include "dmesh_runtime.h"
#include "endpoint_operations.h"
#include "fake_dmesh_ops.h"
#include "manual_executor.h"
#include "test_support.h"

namespace dpumesh::grpc::testing {
namespace {

using namespace std::chrono_literals;

// A runtime whose callbacks the test runs itself.
struct RuntimeFixture {
  explicit RuntimeFixture(size_t reactor_count = 1, int post_max = 65536)
      : dmesh(std::make_shared<FakeDmesh>(post_max)) {
    DmeshRuntime::Options options;
    options.reactor_count = reactor_count;
    auto created =
        DmeshRuntime::Create(FakeDmesh::Ops(dmesh), options, callbacks);
    CHECK_TRUE(created.ok());
    runtime = std::move(*created);
  }

  // Runs the callbacks once `count` of them are queued.
  void RunCallbacks(size_t count = 1) {
    CHECK_EVENTUALLY(callbacks->size() >= count);
    callbacks->RunAll();
  }

  // The result arrives with the callbacks.
  void Connect() {
    runtime->Connect(
        "greeter",
        [this](absl::StatusOr<DmeshReactor::ConnectedTransport> connected) {
          if (connected.ok()) {
            connections.push_back(std::move(*connected));
          } else {
            connect_errors.push_back(connected.status());
          }
        });
  }

  void Accept() {
    CHECK_TRUE(runtime
                   ->SetAcceptCallback(
                       [this](DmeshReactor::ConnectedTransport accepted) {
                         connections.push_back(std::move(accepted));
                       })
                   .ok());
  }

  // An endpoint over the only connection so far.
  std::unique_ptr<DmeshEndpoint> MakeEndpoint() {
    CHECK_TRUE(connect_errors.empty());
    CHECK_EQ(connections.size(), size_t{1});
    return std::make_unique<DmeshEndpoint>(std::move(connections[0].transport),
                                           callbacks, MakeUnlimitedAllocator());
  }

  const std::shared_ptr<ManualExecutor> callbacks =
      std::make_shared<ManualExecutor>();
  const std::shared_ptr<FakeDmesh> dmesh;
  std::shared_ptr<DmeshRuntime> runtime;
  // Delivered to the test, dialed or accepted.
  std::vector<DmeshReactor::ConnectedTransport> connections;
  std::vector<absl::Status> connect_errors;
};

// One dialed connection behind a gRPC endpoint.
struct Fixture : RuntimeFixture {
  explicit Fixture(int post_max = 65536) : RuntimeFixture(1, post_max) {
    Connect();
    RunCallbacks();
    endpoint = MakeEndpoint();
    CHECK_EQ(dmesh->Dials().size(), size_t{1});
    qp = dmesh->Dials().front().qp;
  }

  // The reactor destroyed the QP, and not while its events were in use.
  void CheckDestroyed() {
    CHECK_EVENTUALLY(dmesh->counts().destroys == 1);
    CHECK_EQ(dmesh->counts().mid_batch_destroys, size_t{0});
  }

  std::unique_ptr<DmeshEndpoint> endpoint;
  dmesh_qp_t* qp = nullptr;
};

void TestTxCopiesAndSplitsAcrossPosts() {
  Fixture fixture(3);
  WriteOperation write(fixture.endpoint.get(), {"abcdefg"});
  CHECK_TRUE(write.synchronous);
  CHECK_EQ(write.result.calls(), 0);
  CHECK_EQ(write.buffer.Length(), size_t{0});
  CHECK_EQ(fixture.dmesh->Posts(fixture.qp),
           (std::vector<std::string>{"abc", "def", "g"}));
  CHECK_EQ(fixture.dmesh->counts().foreign_polls, size_t{0});
}

void TestTxEagainRetriesFromEvent() {
  Fixture fixture;
  fixture.dmesh->SetAllocError(fixture.qp, EAGAIN);
  WriteOperation write(fixture.endpoint.get(), {"retry"});
  CHECK_TRUE(!write.synchronous);

  std::this_thread::sleep_for(5ms);
  fixture.callbacks->RunAll();
  CHECK_EQ(fixture.dmesh->AllocCalls(fixture.qp), size_t{1});
  CHECK_TRUE(fixture.dmesh->Posts(fixture.qp).empty());

  fixture.dmesh->SetAllocError(fixture.qp, 0);
  fixture.dmesh->InjectEvent(fixture.qp, DMESH_EVENT_TX_READY);
  CHECK_EVENTUALLY(write.result.calls() == 1);
  CHECK_TRUE(write.result.status().ok());
  CHECK_EQ(fixture.dmesh->Posts(fixture.qp),
           (std::vector<std::string>{"retry"}));
  CHECK_EQ(fixture.dmesh->AllocCalls(fixture.qp), size_t{2});
}

void TestAsyncTxErrorFailsAndClosesEndpoint() {
  Fixture fixture;
  ReadOperation read(fixture.endpoint.get());
  CHECK_TRUE(!read.synchronous);
  fixture.dmesh->InjectEvent(fixture.qp, DMESH_EVENT_TX_ERROR);
  fixture.RunCallbacks();
  CHECK_EQ(read.result.code(), absl::StatusCode::kUnavailable);
  fixture.CheckDestroyed();
}

void TestReceiveAboveHighWaterHoldsCreditUntilRead() {
  Fixture fixture;
  const std::string chunk(64 * 1024, 'r');
  const size_t below_mark = kReceiveHighWaterBytes / chunk.size();

  // Below the high-water mark every receive returns its credit. Each chunk is
  // awaited on its own: chunks that arrive together share one credit decision.
  for (size_t i = 0; i < below_mark; ++i) {
    fixture.dmesh->InjectReceive(fixture.qp, chunk);
    CHECK_EVENTUALLY(fixture.dmesh->counts().releases == i + 1);
  }

  // Past the mark the reactor keeps the credit.
  const size_t receives = below_mark + 4;
  for (size_t i = below_mark; i < receives; ++i) {
    fixture.dmesh->InjectReceive(fixture.qp, chunk);
  }
  std::this_thread::sleep_for(50ms);
  CHECK_EQ(fixture.dmesh->counts().releases, below_mark);

  ReadOperation read(fixture.endpoint.get());
  CHECK_TRUE(read.synchronous);
  CHECK_EQ(read.result.calls(), 0);
  CHECK_EQ(read.buffer.Length(), chunk.size() * receives);
  CHECK_EVENTUALLY(fixture.dmesh->counts().releases == receives);
}

void TestRxCopiesBeforeReleasingCredit() {
  Fixture fixture;
  ReadOperation read(fixture.endpoint.get());
  CHECK_TRUE(!read.synchronous);

  fixture.dmesh->InjectReceive(fixture.qp, "incoming bytes");
  CHECK_EVENTUALLY(fixture.dmesh->counts().releases == 1);
  CHECK_EVENTUALLY(read.result.calls() == 1);
  CHECK_TRUE(read.result.status().ok());
  CHECK_EQ(read.bytes(), "incoming bytes");
  CHECK_EQ(fixture.callbacks->size(), size_t{0});
}

void TestPrebindDataAndFinAreReplayedInOrder() {
  RuntimeFixture fixture;
  fixture.Connect();
  CHECK_EVENTUALLY(fixture.callbacks->size() == 1);
  dmesh_qp_t* const qp = fixture.dmesh->Dials().front().qp;
  fixture.dmesh->InjectReceive(qp, "early data");
  fixture.dmesh->InjectEvent(qp, DMESH_EVENT_RECV_FIN);
  CHECK_EVENTUALLY(fixture.dmesh->counts().releases == 1);

  fixture.RunCallbacks();
  auto endpoint = fixture.MakeEndpoint();

  ReadOperation data(endpoint.get());
  if (!data.synchronous) {
    CHECK_EVENTUALLY(data.result.calls() == 1);
    CHECK_TRUE(data.result.status().ok());
  }
  CHECK_EQ(data.bytes(), "early data");

  ReadOperation eof(endpoint.get());
  CHECK_TRUE(!eof.synchronous);
  fixture.RunCallbacks();
  CHECK_EQ(eof.result.code(), absl::StatusCode::kUnavailable);

  endpoint.reset();
  CHECK_EVENTUALLY(fixture.dmesh->counts().destroys == 1);
}

void TestPrebindReceiveQueueIsBounded() {
  RuntimeFixture fixture;
  fixture.Connect();
  // The connect callback stays queued, so no endpoint binds.
  CHECK_EVENTUALLY(fixture.callbacks->size() == 1);
  dmesh_qp_t* const qp = fixture.dmesh->Dials().front().qp;

  const std::string chunk(64 * 1024, 'p');
  const size_t receives = kReceiveHighWaterBytes / chunk.size() + 1;
  for (size_t i = 0; i < receives; ++i) {
    fixture.dmesh->InjectReceive(qp, chunk);
  }
  CHECK_EVENTUALLY(fixture.dmesh->counts().destroys == 1);
  CHECK_EVENTUALLY(fixture.dmesh->counts().releases == receives);
  fixture.RunCallbacks();
}

void TestReceiveRetentionOverflowFailsClosed() {
  Fixture fixture;
  const std::string chunk(64 * 1024, 'b');
  const size_t to_high_water = kReceiveHighWaterBytes / chunk.size();
  // One receive past the 128 the reactor retains above the mark, as from a
  // transport that ignores the credit it was not given back.
  for (size_t i = 0; i < to_high_water + 129; ++i) {
    fixture.dmesh->InjectReceive(fixture.qp, chunk);
  }
  fixture.CheckDestroyed();
  CHECK_TRUE(fixture.runtime->stats().receive_credit_hold_dropped > 0);
}

void TestBatchedRxPreservesByteOrder() {
  Fixture fixture;
  fixture.dmesh->InjectReceives(fixture.qp, {"first", "-second", "-tail"});
  CHECK_EVENTUALLY(fixture.dmesh->counts().releases == 3);

  ReadOperation read(fixture.endpoint.get());
  CHECK_TRUE(read.synchronous);
  CHECK_EQ(read.result.calls(), 0);
  CHECK_EQ(read.bytes(), "first-second-tail");
}

void TestRemoteFinFailsPendingReadThenCloseIsDeferred() {
  Fixture fixture;
  ReadOperation read(fixture.endpoint.get());
  CHECK_TRUE(!read.synchronous);

  fixture.dmesh->InjectEvent(fixture.qp, DMESH_EVENT_RECV_FIN);
  fixture.RunCallbacks();
  CHECK_EQ(read.result.code(), absl::StatusCode::kUnavailable);
  CHECK_EQ(fixture.dmesh->counts().destroys, size_t{0});

  fixture.endpoint.reset();
  fixture.CheckDestroyed();
}

void TestPostFailureFailsEndpointAndClosesQp() {
  Fixture fixture;
  fixture.dmesh->FailNextPost(fixture.qp, EBADMSG);
  WriteOperation write(fixture.endpoint.get(), {"will fail"});
  CHECK_TRUE(!write.synchronous);
  CHECK_EQ(write.result.code(), absl::StatusCode::kUnavailable);
  fixture.CheckDestroyed();
}

void TestCloseCancelsPermanentlyBlockedWrite() {
  Fixture fixture;
  fixture.dmesh->SetAllocError(fixture.qp, EAGAIN);
  WriteOperation write(fixture.endpoint.get(), {"blocked"});
  CHECK_TRUE(!write.synchronous);

  fixture.endpoint.reset();
  fixture.callbacks->RunAll();
  CHECK_EQ(write.result.calls(), 1);
  CHECK_EQ(write.result.code(), absl::StatusCode::kCancelled);
  fixture.CheckDestroyed();
  std::this_thread::sleep_for(5ms);
  CHECK_EQ(fixture.dmesh->AllocCalls(fixture.qp), size_t{1});
}

void TestPeerFinFailsParkedWrite() {
  Fixture fixture;
  fixture.dmesh->SetAllocError(fixture.qp, EAGAIN);
  WriteOperation write(fixture.endpoint.get(), {"parked"});
  CHECK_TRUE(!write.synchronous);

  fixture.dmesh->InjectEvent(fixture.qp, DMESH_EVENT_RECV_FIN);
  fixture.RunCallbacks();
  CHECK_EQ(write.result.code(), absl::StatusCode::kUnavailable);
  fixture.CheckDestroyed();
}

void TestAllocBackpressureAfterPeerFinFailsWrite() {
  Fixture fixture;
  ReadOperation eof(fixture.endpoint.get());
  CHECK_TRUE(!eof.synchronous);
  fixture.dmesh->InjectEvent(fixture.qp, DMESH_EVENT_RECV_FIN);
  fixture.RunCallbacks();
  CHECK_EQ(eof.result.code(), absl::StatusCode::kUnavailable);

  fixture.dmesh->SetAllocError(fixture.qp, EAGAIN);
  WriteOperation write(fixture.endpoint.get(), {"after fin"});
  CHECK_TRUE(!write.synchronous);
  fixture.callbacks->RunAll();
  CHECK_EQ(write.result.calls(), 1);
  CHECK_EQ(write.result.code(), absl::StatusCode::kUnavailable);
  fixture.CheckDestroyed();
}

void TestLargeWriteCompletesAcrossPumpPasses() {
  Fixture fixture(3);
  const std::string payload(60, 'x');
  WriteOperation write(fixture.endpoint.get(), {payload});
  CHECK_TRUE(write.synchronous);
  CHECK_EQ(write.result.calls(), 0);
  CHECK_EQ(fixture.dmesh->Posts(fixture.qp),
           (std::vector<std::string>(20, "xxx")));
}

void TestQpPollFailureFailsAndClosesConnection() {
  Fixture fixture;
  ReadOperation read(fixture.endpoint.get());
  CHECK_TRUE(!read.synchronous);
  fixture.dmesh->FailNextPoll(fixture.qp, EIO);
  fixture.RunCallbacks();
  CHECK_EQ(read.result.code(), absl::StatusCode::kUnavailable);
  fixture.CheckDestroyed();
}

// Created without Options, a runtime takes its reactor count from
// DPUMESH_REACTORS and rejects a value outside 1..kMaxReactors.
void TestReactorCountFollowsEnvironment() {
  const auto reactor_count = []() -> absl::StatusOr<size_t> {
    auto created =
        DmeshRuntime::Create(FakeDmesh::Ops(std::make_shared<FakeDmesh>()));
    if (!created.ok()) return created.status();
    return (*created)->reactor_count();
  };
  const auto with = [&reactor_count](const char* value) {
    setenv("DPUMESH_REACTORS", value, 1);
    const auto count = reactor_count();
    unsetenv("DPUMESH_REACTORS");
    return count;
  };
  unsetenv("DPUMESH_REACTORS");
  CHECK_EQ(reactor_count().value(), size_t{1});
  CHECK_EQ(with("3").value(), size_t{3});
  CHECK_TRUE(!with("0").ok());
  CHECK_TRUE(!with("65").ok());
  CHECK_TRUE(!with("2x").ok());
}

void TestUnknownServiceMapsToUnavailable() {
  RuntimeFixture fixture;
  fixture.dmesh->FailNextCreateQp(ENOENT);
  fixture.Connect();
  fixture.RunCallbacks();
  CHECK_TRUE(fixture.connections.empty());
  CHECK_EQ(fixture.connect_errors.size(), size_t{1});
  CHECK_EQ(fixture.connect_errors[0].code(), absl::StatusCode::kUnavailable);
}

// With no accept callback an inbound stream is destroyed unpolled, which
// returns the credit of its first receive.
void TestUnownedConnectionIsDestroyedAndItsReceiveReclaimed() {
  RuntimeFixture fixture;
  fixture.dmesh->InjectConnection("first request");
  CHECK_EVENTUALLY(fixture.dmesh->counts().destroys == 1);
  CHECK_EQ(fixture.dmesh->counts().releases, size_t{1});
  CHECK_EQ(fixture.dmesh->counts().mid_batch_destroys, size_t{0});
  CHECK_EQ(fixture.dmesh->counts().foreign_polls, size_t{0});
}

void TestInboundConnectionIsAcceptedAndBecomesEndpointTransport() {
  RuntimeFixture fixture;
  fixture.Accept();
  dmesh_qp_t* const qp = fixture.dmesh->InjectConnection("client preface");
  fixture.RunCallbacks();
  CHECK_EVENTUALLY(fixture.dmesh->counts().releases == 1);
  auto endpoint = fixture.MakeEndpoint();

  ReadOperation read(endpoint.get());
  if (!read.synchronous) {
    CHECK_EVENTUALLY(read.result.calls() == 1);
    CHECK_TRUE(read.result.status().ok());
  }
  CHECK_EQ(read.bytes(), "client preface");

  WriteOperation write(endpoint.get(), {"server settings"});
  CHECK_TRUE(write.synchronous);
  CHECK_EQ(write.result.calls(), 0);
  CHECK_EQ(fixture.dmesh->Posts(qp),
           (std::vector<std::string>{"server settings"}));

  endpoint.reset();
  CHECK_EVENTUALLY(fixture.dmesh->counts().destroys == 1);
}

// The fake channel, like the native one, refuses to go while a QP is live.
void TestRuntimeDestroysQpsBeforeChannel() {
  RuntimeFixture fixture;
  fixture.Connect();
  fixture.RunCallbacks();
  CHECK_EQ(fixture.connections.size(), size_t{1});
  fixture.runtime.reset();
  CHECK_EQ(fixture.dmesh->counts().destroys, size_t{1});
  CHECK_EQ(fixture.dmesh->counts().channel_destroys, size_t{1});
}

// The connections, on two reactors, end with their runtime and channel.
void CheckOnSeparateReactors(RuntimeFixture* fixture, dmesh_qp_t* first,
                             dmesh_qp_t* second) {
  FakeDmesh& dmesh = *fixture->dmesh;
  CHECK_EVENTUALLY(dmesh.PollThread(first) != std::thread::id());
  CHECK_EVENTUALLY(dmesh.PollThread(second) != std::thread::id());
  CHECK_TRUE(dmesh.PollThread(first) != dmesh.PollThread(second));

  fixture->connections.clear();
  CHECK_EVENTUALLY(dmesh.counts().destroys == 2);
  fixture->runtime.reset();
  CHECK_EQ(dmesh.counts().channel_destroys, size_t{1});
  CHECK_EQ(dmesh.counts().foreign_polls, size_t{0});
}

void TestRuntimeRoundRobinsAcrossReactors() {
  RuntimeFixture fixture(2);
  fixture.Connect();
  fixture.Connect();
  fixture.RunCallbacks(2);
  CHECK_EQ(fixture.connections.size(), size_t{2});
  const auto dials = fixture.dmesh->Dials();
  CHECK_EQ(dials.size(), size_t{2});
  CheckOnSeparateReactors(&fixture, dials[0].qp, dials[1].qp);
}

// The first reactor accepts; the streams it accepts are spread like dials.
void TestRuntimeRoundRobinsInboundAcrossReactors() {
  RuntimeFixture fixture(2);
  fixture.Accept();
  dmesh_qp_t* const first = fixture.dmesh->InjectConnection("one");
  dmesh_qp_t* const second = fixture.dmesh->InjectConnection("two");
  fixture.RunCallbacks(2);
  CHECK_EQ(fixture.connections.size(), size_t{2});
  CheckOnSeparateReactors(&fixture, first, second);
}

void TestConcurrentConnects() {
  constexpr size_t kConnections = 16;
  RuntimeFixture fixture(4);
  std::vector<std::thread> callers;
  for (size_t i = 0; i < kConnections; ++i) {
    callers.emplace_back([&fixture] { fixture.Connect(); });
  }
  for (std::thread& caller : callers) caller.join();

  fixture.RunCallbacks(kConnections);
  CHECK_TRUE(fixture.connect_errors.empty());
  CHECK_EQ(fixture.connections.size(), kConnections);
  CHECK_EQ(fixture.dmesh->Dials().size(), kConnections);

  fixture.connections.clear();
  CHECK_EVENTUALLY(fixture.dmesh->counts().destroys == kConnections);
  fixture.runtime.reset();
  CHECK_EQ(fixture.dmesh->counts().channel_destroys, size_t{1});
  CHECK_EQ(fixture.dmesh->counts().foreign_polls, size_t{0});
}

class CapturingPassiveListener final
    : public ::grpc::experimental::PassiveListener {
 public:
  using Endpoint = grpc_event_engine::experimental::EventEngine::Endpoint;

  absl::Status AcceptConnectedEndpoint(
      std::unique_ptr<Endpoint> accepted) override {
    endpoint = std::move(accepted);
    return absl::OkStatus();
  }
  absl::Status AcceptConnectedFd(int /*fd*/) override {
    return absl::UnimplementedError("fd injection is not used");
  }

  std::unique_ptr<Endpoint> endpoint;
};

void TestGrpcServerBridgeInjectsAcceptedEndpoint() {
  RuntimeFixture fixture;
  CapturingPassiveListener listener;
  std::optional<absl::Status> accept_error;
  auto attachment = AttachDmeshGrpcServer(
      fixture.runtime, &listener, MakeUnlimitedAllocator,
      [&accept_error](const absl::Status& status) { accept_error = status; });
  CHECK_TRUE(attachment.ok());

  fixture.dmesh->InjectConnection("preface");
  fixture.RunCallbacks();
  CHECK_TRUE(!accept_error.has_value());
  CHECK_TRUE(listener.endpoint != nullptr);

  listener.endpoint.reset();
  CHECK_EVENTUALLY(fixture.dmesh->counts().destroys == 1);
  (*attachment)->Detach();
}

// gRPC channels over a runtime with its own callback thread: gRPC may drop an
// endpoint long after the test dropped the channel.
struct GrpcFixture {
  GrpcFixture() {
    auto created = DmeshRuntime::Create(FakeDmesh::Ops(dmesh));
    CHECK_TRUE(created.ok());
    runtime = std::move(*created);
  }

  std::shared_ptr<::grpc::Channel> CreateChannel(
      const ::grpc::ChannelArguments& args = {}) {
    auto channel = CreateDmeshChannel(
        runtime, "greeter", ::grpc::InsecureChannelCredentials(), args);
    CHECK_TRUE(channel.ok());
    CHECK_TRUE(*channel != nullptr);
    return std::move(*channel);
  }

  // Waits for the `count`-th dial and gRPC's preface on it.
  dmesh_qp_t* WaitForDial(size_t count) {
    CHECK_EVENTUALLY(dmesh->Dials().size() == count);
    const FakeDmesh::Dial dial = dmesh->Dials().back();
    CHECK_EQ(dial.target, "greeter");
    CHECK_EVENTUALLY(!dmesh->Posts(dial.qp).empty());
    return dial.qp;
  }

  // `count` client connections ended, each by a prompt reset.
  void CheckAborted(size_t count) {
    CHECK_EVENTUALLY(dmesh->counts().destroys == count);
    CHECK_EQ(dmesh->counts().aborts, count);
    CHECK_EQ(runtime->stats().receive_credit_hold_dropped, uint64_t{0});
    CHECK_EQ(runtime->stats().drain_budget_exhausted, uint64_t{0});
  }

  const std::shared_ptr<FakeDmesh> dmesh = std::make_shared<FakeDmesh>();
  std::shared_ptr<DmeshRuntime> runtime;
};

void TestGrpcClientBridgeBuildsChannelFromNativeConnect() {
  GrpcFixture fixture;
  std::shared_ptr<::grpc::Channel> channel = fixture.CreateChannel();
  CHECK_TRUE(fixture.dmesh->Dials().empty());
  (void)channel->GetState(/*try_to_connect=*/true);
  fixture.WaitForDial(1);

  // The native QP lives until the final public reference is released, then
  // closes independently of gRPC's deferred endpoint cleanup.
  std::shared_ptr<::grpc::Channel> copy = channel;
  channel.reset();
  CHECK_EQ(fixture.dmesh->counts().destroys, size_t{0});
  copy.reset();
  fixture.CheckAborted(1);
}

std::string AuthorityOf(const ::grpc::ChannelArguments& args) {
  const grpc_channel_args c_args = args.c_channel_args();
  for (size_t i = 0; i < c_args.num_args; ++i) {
    const grpc_arg& arg = c_args.args[i];
    if (std::strcmp(arg.key, GRPC_ARG_DEFAULT_AUTHORITY) == 0) {
      CHECK_EQ(arg.type, GRPC_ARG_STRING);
      return arg.value.string;
    }
  }
  return "";
}

void TestGrpcAuthorityIsDefaultedButNeverOverwritten() {
  ::grpc::ChannelArguments defaulted;
  internal::SetDefaultAuthorityIfAbsent("greeter", &defaulted);
  CHECK_EQ(AuthorityOf(defaulted), "greeter");

  ::grpc::ChannelArguments explicit_authority;
  explicit_authority.SetString(GRPC_ARG_DEFAULT_AUTHORITY, "api.example.test");
  internal::SetDefaultAuthorityIfAbsent("greeter", &explicit_authority);
  CHECK_EQ(AuthorityOf(explicit_authority), "api.example.test");
}

void TestGrpcClientReconnectCreatesFreshTargetedQp() {
  GrpcFixture fixture;
  ::grpc::ChannelArguments args;
  args.SetInt(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS, 10);
  args.SetInt(GRPC_ARG_MIN_RECONNECT_BACKOFF_MS, 10);
  args.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, 10);
  std::shared_ptr<::grpc::Channel> channel = fixture.CreateChannel(args);
  (void)channel->GetState(/*try_to_connect=*/true);

  dmesh_qp_t* const first = fixture.WaitForDial(1);
  fixture.dmesh->InjectEvent(first, DMESH_EVENT_RECV_FIN);
  fixture.WaitForDial(2);

  channel.reset();
  fixture.CheckAborted(2);
}

void TestGrpcChannelChurnKeepsOneRuntime() {
  constexpr size_t kCycles = 10;
  GrpcFixture fixture;
  for (size_t cycle = 1; cycle <= kCycles; ++cycle) {
    std::shared_ptr<::grpc::Channel> channel = fixture.CreateChannel();
    (void)channel->GetState(/*try_to_connect=*/true);
    fixture.WaitForDial(cycle);
    channel.reset();
    fixture.CheckAborted(cycle);
  }
  // gRPC drops the channels, and with them the runtime, on its own schedule.
  fixture.runtime.reset();
  CHECK_TRUE(WaitFor(
      [&] { return fixture.dmesh->counts().channel_destroys == 1; }, 45s));
}

void TestConcurrentGrpcChannelsSameServiceCloseIndependently() {
  constexpr size_t kChannels = 4;
  GrpcFixture fixture;
  std::vector<std::shared_ptr<::grpc::Channel>> channels;
  for (size_t i = 1; i <= kChannels; ++i) {
    channels.push_back(fixture.CreateChannel());
    (void)channels.back()->GetState(/*try_to_connect=*/true);
  }
  CHECK_EVENTUALLY(fixture.dmesh->Dials().size() == kChannels);
  for (const FakeDmesh::Dial& dial : fixture.dmesh->Dials()) {
    CHECK_EVENTUALLY(!fixture.dmesh->Posts(dial.qp).empty());
  }

  channels[1].reset();
  fixture.CheckAborted(1);
  channels.clear();
  fixture.CheckAborted(kChannels);
}

}  // namespace
}  // namespace dpumesh::grpc::testing

int main() {
  using namespace dpumesh::grpc::testing;
  grpc_init();
  const int status = RunTests({
      {"TX copies and splits across posts", TestTxCopiesAndSplitsAcrossPosts},
      {"TX EAGAIN retries from event", TestTxEagainRetriesFromEvent},
      {"RX copies before releasing credit", TestRxCopiesBeforeReleasingCredit},
      {"async TX error fails and closes endpoint",
       TestAsyncTxErrorFailsAndClosesEndpoint},
      {"receive above high water holds credit until read",
       TestReceiveAboveHighWaterHoldsCreditUntilRead},
      {"pre-bind data and FIN replay in order",
       TestPrebindDataAndFinAreReplayedInOrder},
      {"pre-bind receive queue is bounded", TestPrebindReceiveQueueIsBounded},
      {"receive retention overflow fails closed",
       TestReceiveRetentionOverflowFailsClosed},
      {"batched RX preserves byte order", TestBatchedRxPreservesByteOrder},
      {"remote FIN fails read and defers close",
       TestRemoteFinFailsPendingReadThenCloseIsDeferred},
      {"post failure closes endpoint", TestPostFailureFailsEndpointAndClosesQp},
      {"close cancels permanently blocked write",
       TestCloseCancelsPermanentlyBlockedWrite},
      {"peer FIN fails a parked write", TestPeerFinFailsParkedWrite},
      {"alloc backpressure after peer FIN fails write",
       TestAllocBackpressureAfterPeerFinFailsWrite},
      {"large write completes across pump passes",
       TestLargeWriteCompletesAcrossPumpPasses},
      {"QP poll failure closes connection",
       TestQpPollFailureFailsAndClosesConnection},
      {"reactor count follows DPUMESH_REACTORS",
       TestReactorCountFollowsEnvironment},
      {"unknown service maps to unavailable",
       TestUnknownServiceMapsToUnavailable},
      {"unowned connection is destroyed, its receive reclaimed",
       TestUnownedConnectionIsDestroyedAndItsReceiveReclaimed},
      {"inbound connection becomes endpoint transport",
       TestInboundConnectionIsAcceptedAndBecomesEndpointTransport},
      {"runtime destroys QPs before channel",
       TestRuntimeDestroysQpsBeforeChannel},
      {"runtime round-robins reactors", TestRuntimeRoundRobinsAcrossReactors},
      {"runtime round-robins inbound streams",
       TestRuntimeRoundRobinsInboundAcrossReactors},
      {"concurrent connects", TestConcurrentConnects},
      {"gRPC server bridge injects accepted endpoint",
       TestGrpcServerBridgeInjectsAcceptedEndpoint},
      {"gRPC client bridge builds channel",
       TestGrpcClientBridgeBuildsChannelFromNativeConnect},
      {"gRPC authority preserves explicit override",
       TestGrpcAuthorityIsDefaultedButNeverOverwritten},
      {"gRPC reconnect creates a fresh targeted QP",
       TestGrpcClientReconnectCreatesFreshTargetedQp},
      {"gRPC channel churn keeps one runtime",
       TestGrpcChannelChurnKeepsOneRuntime},
      {"concurrent same-service gRPC channels close independently",
       TestConcurrentGrpcChannelsSameServiceCloseIndependently},
  });
  grpc_shutdown_blocking();
  return status;
}
