// An echo server and a client in one process over
// libdpumesh_stream_loopback.so, through the public C ABI only. The client
// withholds its receive credit while it sends more than the transport's
// window, so the echo also exercises EAGAIN, TX_READY and resume.
#include <chrono>
#include <string>
#include <thread>

#include "dpumesh_stream.h"
#include "stream_peers.h"
#include "test_support.h"

namespace dpumesh::grpc::testing {
namespace {

using namespace std::chrono_literals;

void TestEchoAcrossHeldCredit() {
  char err[256] = {0};
  dms_runtime* const runtime = dms_runtime_open(err, sizeof(err));
  CHECK_TRUE(runtime != nullptr);
  StreamEcho echo;
  CHECK_EQ(dms_listen(runtime, StreamEcho::OnAccept, &echo), 0);
  StreamClient client;
  client.hold = true;
  dms_connect(runtime, "echo.test:7", StreamClient::OnConnect, &client);
  CHECK_EVENTUALLY(client.connected);

  // 1 MiB exceeds 64 credits x 8064 bytes, so the echo stalls on the held
  // receive credit until the client resumes.
  std::string payload(1 << 20, '\0');
  for (size_t i = 0; i < payload.size(); ++i) {
    payload[i] = static_cast<char>(i * 131 + 7);
  }
  CHECK_TRUE(WriteAll(client.stream, payload));
  std::this_thread::sleep_for(50ms);
  CHECK_TRUE(client.held_receives > 0);
  CHECK_TRUE(echo.blocked_writes() > 0);
  CHECK_TRUE(client.ReceivedLength() < payload.size());

  client.hold = false;
  CHECK_TRUE(WaitFor(
      [&] {
        // Also returns the credit of a receive that answered HOLD late.
        dms_stream_resume(client.stream);
        return client.ReceivedLength() >= payload.size();
      },
      10s));
  {
    std::lock_guard<std::mutex> lock(client.mu);
    CHECK_TRUE(client.received == payload);
  }
  CHECK_TRUE(!client.failed);

  // The client's FIN closes the echo.
  dms_stream_close(client.stream);
  CHECK_EVENTUALLY(echo.live_streams() == 0);
  CHECK_EVENTUALLY(client.released);
  dms_runtime_close(runtime);
}

}  // namespace
}  // namespace dpumesh::grpc::testing

int main() {
  using namespace dpumesh::grpc::testing;
  return RunTests({{"echo across held credit", TestEchoAcrossHeldCredit}});
}
