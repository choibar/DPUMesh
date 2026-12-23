// gRPC channels and a server that meet only through pairs of DmeshEndpoints:
// no socket, no listener address, one connected endpoint per channel, as a
// DPUMesh session presents itself to gRPC.
#include <arpa/inet.h>

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <grpc/event_engine/event_engine.h>
#include <grpcpp/create_channel_posix.h>
#include <grpcpp/generic/generic_stub.h>
#include <grpcpp/passive_listener.h>
#include <grpcpp/resource_quota.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/server_builder.h>
#include <grpcpp/support/channel_arguments.h>

#include "absl/status/status.h"
#include "dmesh_endpoint.h"
#include "endpoint_transport.h"
#include "generic_echo.h"
#include "test_support.h"
#include "thread_executor.h"

namespace dpumesh::grpc::testing {
namespace {

using namespace std::chrono_literals;
using EventEngine = grpc_event_engine::experimental::EventEngine;

constexpr char kMethod[] = "/dpumesh.test.Echo/Unary";
constexpr int kClient = 0;
constexpr int kServer = 1;

// Two connected ends. Bytes posted at one reach the other's sink on the
// receiving end's own thread, as from a reactor.
class Link {
 public:
  struct Sent {
    size_t bytes = 0;
    size_t posts = 0;
  };

  void BindSink(int end, std::weak_ptr<ConnectionSink> sink) {
    std::lock_guard<std::mutex> lock(mu_);
    ends_[end].sink = std::move(sink);
  }

  PostResult Post(int end, size_t length, FillBuffer fill) {
    std::lock_guard<std::mutex> lock(mu_);
    std::shared_ptr<ConnectionSink> peer = ends_[1 - end].sink.lock();
    if (ends_[end].closed || ends_[1 - end].closed || peer == nullptr) {
      return PostResult::Failed(absl::UnavailableError("link is closed"));
    }
    std::vector<uint8_t> bytes(length);
    fill(bytes.data());
    ends_[end].sent.bytes += length;
    ++ends_[end].sent.posts;
    ends_[1 - end].receiver.Run(
        [peer = std::move(peer), bytes = std::move(bytes)] {
          (void)peer->OnIncomingData(bytes);
        });
    return PostResult::Accepted();
  }

  // Finishes one end's stream, as a FIN does.
  void Close(int end) {
    std::lock_guard<std::mutex> lock(mu_);
    if (ends_[end].closed) return;
    ends_[end].closed = true;
    if (auto peer = ends_[1 - end].sink.lock()) {
      ends_[1 - end].receiver.Run(
          [peer = std::move(peer)] { peer->OnRemoteEof(); });
    }
  }

  Sent sent(int end) {
    std::lock_guard<std::mutex> lock(mu_);
    return ends_[end].sent;
  }

 private:
  struct End {
    std::weak_ptr<ConnectionSink> sink;
    bool closed = false;
    Sent sent;
    ThreadExecutor receiver;
  };

  std::mutex mu_;
  std::array<End, 2> ends_;
};

class LinkTransport final : public EndpointTransport {
 public:
  LinkTransport(std::shared_ptr<Link> link, int end)
      : link_(std::move(link)), end_(end) {}

  void BindSink(std::weak_ptr<ConnectionSink> sink) override {
    link_->BindSink(end_, std::move(sink));
  }
  // Small and odd, so messages split and straddle posts.
  size_t MaxPostSize() const override { return 137; }
  PostResult Post(size_t length, FillBuffer fill) override {
    return link_->Post(end_, length, fill);
  }
  void ResumeReceive() override {}
  void Close() override { link_->Close(end_); }

 private:
  const std::shared_ptr<Link> link_;
  const int end_;
};

EventEngine::ResolvedAddress Address(int end) {
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_port = htons(static_cast<uint16_t>(50051 + end));
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  return EventEngine::ResolvedAddress(
      reinterpret_cast<const sockaddr*>(&address), sizeof(address));
}

std::unique_ptr<DmeshEndpoint> MakeEndpoint(std::shared_ptr<Link> link,
                                            int end) {
  return std::make_unique<DmeshEndpoint>(
      std::make_unique<LinkTransport>(std::move(link), end),
      std::make_shared<ThreadExecutor>(), MakeUnlimitedAllocator(),
      /*peer_address=*/Address(1 - end), /*local_address=*/Address(end));
}

// Serves the echo to every channel Connect() returned.
class EchoServer {
 public:
  EchoServer() {
    // A quota of its own. Under ASan the process-wide one can come under
    // pressure from the client channels gRPC has yet to reclaim, and reject a
    // valid passive endpoint.
    ::grpc::ResourceQuota quota("dpumesh-channel-test");
    quota.Resize(256 * 1024 * 1024);
    ::grpc::ServerBuilder builder;
    builder.SetResourceQuota(quota);
    builder.RegisterCallbackGenericService(&service_);
    builder.experimental().AddPassiveListener(
        ::grpc::InsecureServerCredentials(), listener_);
    server_ = builder.BuildAndStart();
    CHECK_TRUE(server_ != nullptr);
    CHECK_TRUE(listener_ != nullptr);
  }

  std::shared_ptr<::grpc::Channel> Connect(const std::shared_ptr<Link>& link) {
    // Both ends exist before the server, which writes first, has its own.
    auto client = MakeEndpoint(link, kClient);
    CHECK_TRUE(
        listener_->AcceptConnectedEndpoint(MakeEndpoint(link, kServer)).ok());
    auto channel = ::grpc::experimental::CreateChannelFromEndpoint(
        std::move(client), ::grpc::InsecureChannelCredentials(),
        ::grpc::ChannelArguments());
    CHECK_TRUE(channel != nullptr);
    return channel;
  }

  // Sends GOAWAY and waits for the calls under way.
  void Shutdown() { server_->Shutdown(); }

  // Calls that ended with their response sent.
  int64_t served() const { return service_.served(); }

 private:
  EchoService service_{kMethod};
  std::unique_ptr<::grpc::experimental::PassiveListener> listener_;
  std::unique_ptr<::grpc::Server> server_;
};

::grpc::Status Echo(const std::shared_ptr<::grpc::Channel>& channel,
                    const std::string& payload) {
  ::grpc::GenericStub stub(channel);
  return CallEcho(&stub, kMethod, payload, 10s);
}

void TestUnaryEcho() {
  EchoServer server;
  const auto link = std::make_shared<Link>();
  const auto channel = server.Connect(link);
  const std::string payload(4096, 'd');
  CHECK_TRUE(Echo(channel, payload).ok());
  CHECK_EVENTUALLY(server.served() == 1);
  for (const int end : {kClient, kServer}) {
    CHECK_TRUE(link->sent(end).bytes > payload.size());
    CHECK_TRUE(link->sent(end).posts > 1);
  }
}

// Sessions that open and close repeatedly: no cycle may inherit anything from
// the one before it.
void TestChannelChurn() {
  constexpr int kCycles = 12;
  EchoServer server;
  for (int cycle = 1; cycle <= kCycles; ++cycle) {
    const auto channel = server.Connect(std::make_shared<Link>());
    CHECK_TRUE(Echo(channel, std::string(1024, 'c')).ok());
    CHECK_EVENTUALLY(server.served() == cycle);
  }
}

void TestConcurrentChannels() {
  constexpr size_t kChannels = 4;
  EchoServer server;
  std::vector<std::shared_ptr<::grpc::Channel>> channels;
  for (size_t i = 0; i < kChannels; ++i) {
    channels.push_back(server.Connect(std::make_shared<Link>()));
  }

  std::vector<::grpc::Status> statuses(kChannels);
  std::vector<std::thread> callers;
  for (size_t i = 0; i < kChannels; ++i) {
    callers.emplace_back([&, i] {
      statuses[i] =
          Echo(channels[i], std::string(2048, static_cast<char>('a' + i)));
    });
  }
  for (std::thread& caller : callers) caller.join();
  for (const ::grpc::Status& status : statuses) CHECK_TRUE(status.ok());
  CHECK_EVENTUALLY(server.served() == static_cast<int64_t>(kChannels));
}

// GOAWAY retires the existing channel.
void TestServerGoAway() {
  EchoServer server;
  const auto channel = server.Connect(std::make_shared<Link>());
  CHECK_TRUE(Echo(channel, "before").ok());
  CHECK_EVENTUALLY(server.served() == 1);
  server.Shutdown();
  CHECK_TRUE(!Echo(channel, "after").ok());
}

// A closed end fails the channel's next call rather than hanging it.
void CheckCallFailsAfterClose(int end) {
  EchoServer server;
  const auto link = std::make_shared<Link>();
  const auto channel = server.Connect(link);
  CHECK_TRUE(Echo(channel, "before").ok());
  link->Close(end);
  CHECK_TRUE(!Echo(channel, "after").ok());
}

void TestServerFin() { CheckCallFailsAfterClose(kServer); }
void TestClientFin() { CheckCallFailsAfterClose(kClient); }

}  // namespace
}  // namespace dpumesh::grpc::testing

int main() {
  using namespace dpumesh::grpc::testing;
  return RunTests({
      {"unary echo", TestUnaryEcho},
      {"channel churn", TestChannelChurn},
      {"concurrent channels", TestConcurrentChannels},
      {"server GOAWAY", TestServerGoAway},
      {"server FIN", TestServerFin},
      {"client FIN", TestClientFin},
  });
}
