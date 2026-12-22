// Manual hardware test of the stream C ABI; not registered with CTest.
//   server: echoes every stream the DPU routes to DPUMESH_SERVICE until
//   SIGTERM. client <target> <count> <size>: ping-pongs <count> messages of
//   <size> bytes with the echo at <target>, checks every byte and prints the
//   RTTs.
#include <signal.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "dpumesh_stream.h"
#include "stream_peers.h"

namespace {

using dpumesh::grpc::testing::StreamClient;
using dpumesh::grpc::testing::StreamEcho;
using Clock = std::chrono::steady_clock;

constexpr std::chrono::seconds kTimeout(10);

double MicrosecondsSince(Clock::time_point start) {
  return std::chrono::duration<double, std::micro>(Clock::now() - start)
      .count();
}

dms_runtime* OpenRuntime() {
  char err[256] = {0};
  dms_runtime* const runtime = dms_runtime_open(err, sizeof(err));
  if (runtime == nullptr) std::fprintf(stderr, "dms_runtime_open: %s\n", err);
  return runtime;
}

int Server() {
  // Blocked before the runtime starts threads, for the sigwait below.
  sigset_t stop_signals;
  sigemptyset(&stop_signals);
  sigaddset(&stop_signals, SIGINT);
  sigaddset(&stop_signals, SIGTERM);
  pthread_sigmask(SIG_BLOCK, &stop_signals, nullptr);

  dms_runtime* const runtime = OpenRuntime();
  if (runtime == nullptr) return 1;
  StreamEcho echo;
  if (dms_listen(runtime, StreamEcho::OnAccept, &echo) != 0) return 1;
  std::printf("STREAM_SMOKE_SERVER_READY post_max=%zu\n",
              dms_runtime_post_max(runtime));
  std::fflush(stdout);

  int signal_number = 0;
  sigwait(&stop_signals, &signal_number);
  dms_listen(runtime, nullptr, nullptr);
  dms_runtime_close(runtime);
  std::printf("STREAM_SMOKE_SERVER_DONE live=%d\n", echo.live_streams());
  return 0;
}

// Encodes the byte position across the whole message: a 256-byte repeating
// pattern cannot detect replayed or reordered 8 KiB segments.
void FillMessage(int number, std::string* message) {
  for (size_t i = 0; i < message->size(); ++i) {
    const uint64_t word =
        (static_cast<uint64_t>(i / 8) * 0x9e3779b97f4a7c15ULL) ^
        (static_cast<uint64_t>(number) * 0xd6e8feb86659fd93ULL);
    (*message)[i] = static_cast<char>(word >> ((i % 8) * 8));
  }
}

// Sends `message` and checks its echo, the only bytes `client` holds.
bool PingPong(StreamClient* client, int number, const std::string& message) {
  const auto start = Clock::now();
  if (!dpumesh::grpc::testing::WriteAll(client->stream, message)) {
    std::fprintf(stderr, "message %d: write failed\n", number);
    return false;
  }
  while (client->ReceivedLength() < message.size()) {
    if (client->failed || Clock::now() - start > kTimeout) {
      std::fprintf(stderr, "message %d: no echo\n", number);
      return false;
    }
  }
  return true;
}

bool CheckEcho(StreamClient* client, int number, const std::string& message) {
  std::lock_guard<std::mutex> lock(client->mu);
  const std::string received = std::move(client->received);
  client->received.clear();
  if (received == message) return true;
  const auto [sent, echoed] = std::mismatch(message.begin(), message.end(),
                                            received.begin(), received.end());
  if (sent == message.end()) {
    std::fprintf(stderr, "message %d: %zu bytes echoed\n", number,
                 received.size());
  } else {
    std::fprintf(stderr,
                 "message %d: echo differs at byte %td (expected=%02x "
                 "actual=%02x)\n",
                 number, sent - message.begin(),
                 static_cast<unsigned char>(*sent),
                 static_cast<unsigned char>(*echoed));
  }
  return false;
}

int Client(const char* target, int count, size_t size) {
  dms_runtime* const runtime = OpenRuntime();
  if (runtime == nullptr) return 1;
  StreamClient client;
  const auto connect_start = Clock::now();
  dms_connect(runtime, target, StreamClient::OnConnect, &client);
  while (!client.connected) {
    if (client.failed || Clock::now() - connect_start > kTimeout) return 1;
    std::this_thread::sleep_for(std::chrono::microseconds(100));
  }
  const double connect_us = MicrosecondsSince(connect_start);

  std::string message(size, '\0');
  std::vector<double> rtts_us;
  bool ok = true;
  for (int i = 0; i < count && ok; ++i) {
    FillMessage(i, &message);
    const auto start = Clock::now();
    ok = PingPong(&client, i, message);
    rtts_us.push_back(MicrosecondsSince(start));
    ok = ok && CheckEcho(&client, i, message);
  }
  dms_stream_close(client.stream);
  while (!client.released) std::this_thread::yield();
  dms_runtime_close(runtime);
  if (!ok || rtts_us.empty()) return 1;

  std::sort(rtts_us.begin(), rtts_us.end());
  std::printf(
      "STREAM_SMOKE_CLIENT_DONE count=%d size=%zu connect_us=%.0f "
      "rtt_p50_us=%.1f rtt_p99_us=%.1f rtt_max_us=%.1f\n",
      count, size, connect_us, rtts_us[rtts_us.size() / 2],
      rtts_us[rtts_us.size() * 99 / 100], rtts_us.back());
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  if (argc == 2 && std::strcmp(argv[1], "server") == 0) return Server();
  if (argc == 5 && std::strcmp(argv[1], "client") == 0) {
    return Client(argv[2], std::atoi(argv[3]),
                  static_cast<size_t>(std::atol(argv[4])));
  }
  std::fprintf(stderr, "usage: %s server | client <target> <count> <size>\n",
               argv[0]);
  return 2;
}
