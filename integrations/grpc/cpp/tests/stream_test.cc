// The stream C ABI over a fake native channel.
#include <errno.h>
#include <stdlib.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "dmesh_stream_internal.h"
#include "dpumesh_stream.h"
#include "fake_dmesh_ops.h"
#include "test_support.h"

namespace dpumesh::grpc::testing {
namespace {

using namespace std::chrono_literals;

// Records one stream's callbacks, as a binding would.
struct Recorder {
  std::mutex mu;
  std::string bytes;
  std::atomic<int> writable{0};
  std::atomic<int> eof{0};
  std::atomic<int> errors{0};
  std::atomic<int> last_error{0};
  std::atomic<int> released{0};
  std::atomic<int> calls_after_release{0};
  std::atomic<bool> hold{false};

  std::string Received() {
    std::lock_guard<std::mutex> lock(mu);
    return bytes;
  }

  // The recorder behind a callback other than Released().
  static Recorder* From(void* ctx) {
    auto* const recorder = static_cast<Recorder*>(ctx);
    if (recorder->released.load() != 0) ++recorder->calls_after_release;
    return recorder;
  }

  static void* RecvAlloc(void* ctx, size_t len) {
    From(ctx);
    return std::malloc(len);
  }
  static int Recv(void* ctx, void* buf, size_t len) {
    Recorder* const recorder = From(ctx);
    {
      std::lock_guard<std::mutex> lock(recorder->mu);
      recorder->bytes.append(static_cast<const char*>(buf), len);
    }
    std::free(buf);
    return recorder->hold.load() ? DMS_RECV_HOLD : DMS_RECV_OK;
  }
  static void Writable(void* ctx) { ++From(ctx)->writable; }
  static void Eof(void* ctx) { ++From(ctx)->eof; }
  static void Error(void* ctx, int err, const char* /*message*/) {
    Recorder* const recorder = From(ctx);
    recorder->last_error = err;
    ++recorder->errors;
  }
  static void Released(void* ctx) { ++static_cast<Recorder*>(ctx)->released; }

  static constexpr dms_stream_callbacks kCallbacks = {
      RecvAlloc, Recv, Writable, Eof, Error, Released};
};

// Receives one connect or accept result.
struct Delivery {
  std::atomic<dms_stream*> stream{nullptr};
  std::atomic<int> err{0};
  std::atomic<int> count{0};

  static void OnConnect(void* ctx, dms_stream* stream, int err,
                        const char* /*message*/) {
    static_cast<Delivery*>(ctx)->err = err;
    OnAccept(ctx, stream);
  }
  static void OnAccept(void* ctx, dms_stream* stream) {
    auto* const delivery = static_cast<Delivery*>(ctx);
    delivery->stream = stream;
    ++delivery->count;
  }
};

struct Fixture {
  explicit Fixture(int post_max = 65536)
      : dmesh(std::make_shared<FakeDmesh>(post_max)),
        runtime(OpenStreamRuntime(FakeDmesh::Ops(dmesh), nullptr, 0)) {
    CHECK_TRUE(runtime != nullptr);
  }

  ~Fixture() {
    if (runtime != nullptr) CloseRuntime();
  }

  void CloseRuntime() {
    dms_runtime_close(runtime);
    runtime = nullptr;
  }

  // Opens a stream the caller still has to bind.
  dms_stream* Connect() {
    Delivery delivery;
    dms_connect(runtime, "svc.test:80", Delivery::OnConnect, &delivery);
    CHECK_EVENTUALLY(delivery.count == 1);
    CHECK_TRUE(delivery.stream != nullptr);
    return delivery.stream;
  }
  dms_stream* Connect(Recorder* recorder) {
    dms_stream* const stream = Connect();
    CHECK_EQ(dms_stream_bind(stream, &Recorder::kCallbacks, recorder), 0);
    qp = dmesh->Dials().back().qp;
    return stream;
  }

  const std::shared_ptr<FakeDmesh> dmesh;
  dms_runtime* runtime;
  dmesh_qp_t* qp = nullptr;  // of the last Connect(recorder)
};

using Strings = std::vector<std::string>;

void TestWriteSplitsAtPostMax() {
  Fixture fixture(4);
  Recorder recorder;
  dms_stream* const stream = fixture.Connect(&recorder);
  CHECK_EQ(dms_runtime_post_max(fixture.runtime), size_t{4});
  CHECK_EQ(dms_stream_write(stream, "0123456789", 10), 10);
  CHECK_EQ(fixture.dmesh->Posts(fixture.qp), (Strings{"0123", "4567", "89"}));
  dms_stream_close(stream);
  CHECK_EVENTUALLY(fixture.dmesh->counts().destroys == 1);
  CHECK_EVENTUALLY(recorder.released == 1);
}

void TestMigrationPreparesFlowAndReusesItOnAnotherReactor() {
  setenv("DPUMESH_REACTORS", "2", 1);
  Fixture fixture;
  unsetenv("DPUMESH_REACTORS");
  Recorder old_recorder, new_recorder;
  dms_stream* const old_stream = fixture.Connect(&old_recorder);
  dmesh_qp_t* const old_qp = fixture.qp;

  // Opening the target flow may wait, but the source reactor must still
  // deliver RPCs.
  fixture.dmesh->BlockCreates(true);
  const std::shared_ptr<void> unblock_on_failure(
      nullptr, [&](void*) { fixture.dmesh->BlockCreates(false); });
  fixture.dmesh->InjectPrepare(old_qp, "10.96.1.2:80");
  CHECK_EVENTUALLY(fixture.dmesh->counts().creates == 2);
  CHECK_EQ(fixture.dmesh->counts().spares_ready, size_t{0});
  fixture.dmesh->InjectReceive(old_qp, "during-prepare");
  CHECK_EVENTUALLY(old_recorder.Received() == "during-prepare");

  fixture.dmesh->BlockCreates(false);
  CHECK_EVENTUALLY(fixture.dmesh->counts().spares_ready == 1);
  CHECK_EQ(fixture.dmesh->Dials().size(), size_t{2});
  const FakeDmesh::Dial spare = fixture.dmesh->Dials().back();
  CHECK_EQ(spare.target, "10.96.1.2:80");
  // The client that takes the spare runs the handshake.
  CHECK_TRUE(fixture.dmesh->Posts(spare.qp).empty());
  CHECK_EQ(fixture.dmesh->counts().destroys, size_t{0});

  // The next dial takes the spare and opens no third flow.
  dms_stream* const new_stream = fixture.Connect(&new_recorder);
  CHECK_EQ(fixture.dmesh->Dials().size(), size_t{2});
  CHECK_EQ(dms_stream_write(new_stream, "new", 3), 3);
  CHECK_EQ(fixture.dmesh->Posts(spare.qp), Strings{"new"});
  fixture.dmesh->InjectReceive(old_qp, "old-complete");
  CHECK_EVENTUALLY(old_recorder.Received() == "during-prepareold-complete");
  CHECK_EQ(old_recorder.errors, 0);
  dms_stream_close(old_stream);
  dms_stream_close(new_stream);
}

void TestMigrationPreparationFailurePreservesSource() {
  Fixture fixture;
  Recorder recorder;
  dms_stream* const stream = fixture.Connect(&recorder);
  fixture.dmesh->FailNextCreateQp(ENOSPC);
  fixture.dmesh->InjectPrepare(fixture.qp, "10.96.1.2:80");
  // Ordered behind PREPARE on the same QP; its delivery proves PREPARE was
  // handled.
  fixture.dmesh->InjectReceive(fixture.qp, "complete");
  CHECK_EVENTUALLY(recorder.Received() == "complete");
  CHECK_EVENTUALLY(fixture.dmesh->counts().creates == 2);
  CHECK_EQ(fixture.dmesh->counts().spares_ready, size_t{0});
  CHECK_EQ(fixture.dmesh->counts().destroys, size_t{0});
  CHECK_EQ(recorder.errors, 0);
  dms_stream_close(stream);
}

void TestRuntimeClosesUnusedPreparedFlow() {
  Fixture fixture;
  Recorder recorder;
  dms_stream* const stream = fixture.Connect(&recorder);
  fixture.dmesh->InjectPrepare(fixture.qp, "10.96.1.2:80");
  CHECK_EVENTUALLY(fixture.dmesh->counts().spares_ready == 1);
  fixture.CloseRuntime();
  CHECK_EQ(fixture.dmesh->counts().destroys, size_t{2});
  CHECK_EQ(fixture.dmesh->counts().channel_destroys, size_t{1});
  dms_stream_close(stream);
}

void FillDigits(void* ctx, void* dst, size_t len) {
  ++*static_cast<int*>(ctx);
  for (size_t i = 0; i < len; ++i) static_cast<char*>(dst)[i] = '0' + i % 10;
}

void TestPostFillsReservation() {
  Fixture fixture(8);
  Recorder recorder;
  dms_stream* const stream = fixture.Connect(&recorder);
  int fills = 0;
  CHECK_EQ(dms_stream_post(stream, 8, FillDigits, &fills), 8);
  CHECK_EQ(dms_stream_post(stream, 9, FillDigits, &fills), -EMSGSIZE);
  fixture.dmesh->SetAllocError(fixture.qp, EAGAIN);
  CHECK_EQ(dms_stream_post(stream, 3, FillDigits, &fills), -EAGAIN);
  CHECK_EQ(fills, 1);
  CHECK_EQ(fixture.dmesh->Posts(fixture.qp), Strings{"01234567"});
  dms_stream_close(stream);
}

void TestReceivesArriveInOrder() {
  Fixture fixture;
  Recorder recorder;
  dms_stream* const stream = fixture.Connect(&recorder);
  fixture.dmesh->InjectReceive(fixture.qp, "hello ");
  fixture.dmesh->InjectReceive(fixture.qp, "stream");
  CHECK_EVENTUALLY(recorder.Received() == "hello stream");
  CHECK_EVENTUALLY(fixture.dmesh->counts().releases == 2);
  dms_stream_close(stream);
}

void TestHoldKeepsCreditUntilResume() {
  Fixture fixture;
  Recorder recorder;
  dms_stream* const stream = fixture.Connect(&recorder);
  recorder.hold = true;
  fixture.dmesh->InjectReceive(fixture.qp, "held");
  CHECK_EVENTUALLY(recorder.Received() == "held");
  std::this_thread::sleep_for(20ms);
  CHECK_EQ(fixture.dmesh->counts().releases, size_t{0});
  recorder.hold = false;
  dms_stream_resume(stream);
  CHECK_EVENTUALLY(fixture.dmesh->counts().releases == 1);
  dms_stream_close(stream);
}

void TestEagainThenWritable() {
  Fixture fixture;
  Recorder recorder;
  dms_stream* const stream = fixture.Connect(&recorder);
  fixture.dmesh->SetAllocError(fixture.qp, EAGAIN);
  CHECK_EQ(dms_stream_write(stream, "x", 1), -EAGAIN);
  fixture.dmesh->SetAllocError(fixture.qp, 0);
  fixture.dmesh->InjectEvent(fixture.qp, DMESH_EVENT_TX_READY);
  CHECK_EVENTUALLY(recorder.writable == 1);
  CHECK_EQ(dms_stream_write(stream, "x", 1), 1);
  dms_stream_close(stream);
}

void TestRefusedWritePostsNothing() {
  Fixture fixture(4);
  Recorder recorder;
  dms_stream* const stream = fixture.Connect(&recorder);
  CHECK_EQ(dms_stream_write(stream, "abcd", 4), 4);
  fixture.dmesh->SetAllocError(fixture.qp, EAGAIN);
  CHECK_EQ(dms_stream_write(stream, "efghij", 6), -EAGAIN);
  CHECK_EQ(fixture.dmesh->Posts(fixture.qp), Strings{"abcd"});
  fixture.dmesh->SetAllocError(fixture.qp, 0);
  CHECK_EQ(dms_stream_write(stream, "efghij", 6), 6);
  CHECK_EQ(fixture.dmesh->Posts(fixture.qp), (Strings{"abcd", "efgh", "ij"}));
  dms_stream_close(stream);
}

void TestFinThenClose() {
  Fixture fixture;
  Recorder recorder;
  dms_stream* const stream = fixture.Connect(&recorder);
  fixture.dmesh->InjectReceive(fixture.qp, "last");
  fixture.dmesh->InjectEvent(fixture.qp, DMESH_EVENT_RECV_FIN);
  CHECK_EVENTUALLY(recorder.eof == 1);
  CHECK_EQ(recorder.Received(), "last");
  CHECK_EQ(dms_stream_write(stream, "late", 4), 4);
  dms_stream_close(stream);
  CHECK_EVENTUALLY(fixture.dmesh->counts().destroys == 1);
  CHECK_EQ(fixture.dmesh->counts().aborts, size_t{0});
  CHECK_EVENTUALLY(recorder.released == 1);
  CHECK_EQ(recorder.errors, 0);
}

void TestAcceptReplaysEarlyBytes() {
  Fixture fixture;
  Delivery delivery;
  CHECK_EQ(dms_listen(fixture.runtime, Delivery::OnAccept, &delivery), 0);
  dmesh_qp_t* const qp = fixture.dmesh->InjectConnection("PRI * HTTP/2.0");
  CHECK_EVENTUALLY(delivery.count == 1);
  // Bytes that land between accept and bind are held for the binding.
  fixture.dmesh->InjectReceive(qp, "\r\n");
  std::this_thread::sleep_for(20ms);
  Recorder recorder;
  dms_stream* const stream = delivery.stream;
  CHECK_EQ(dms_stream_bind(stream, &Recorder::kCallbacks, &recorder), 0);
  CHECK_EVENTUALLY(recorder.Received() == "PRI * HTTP/2.0\r\n");
  CHECK_EQ(dms_stream_write(stream, "ok", 2), 2);
  CHECK_EQ(fixture.dmesh->Posts(qp), Strings{"ok"});
  dms_stream_close(stream);
  CHECK_EVENTUALLY(fixture.dmesh->counts().destroys == 1);
}

void TestListenNullRejects() {
  Fixture fixture;
  Delivery delivery;
  CHECK_EQ(dms_listen(fixture.runtime, Delivery::OnAccept, &delivery), 0);
  CHECK_EQ(dms_listen(fixture.runtime, nullptr, nullptr), 0);
  fixture.dmesh->InjectConnection("");
  CHECK_EVENTUALLY(fixture.dmesh->counts().destroys == 1);
  CHECK_EQ(delivery.count, 0);
}

void TestAbortResets() {
  Fixture fixture;
  Recorder recorder;
  dms_stream_abort(fixture.Connect(&recorder));
  CHECK_EVENTUALLY(fixture.dmesh->counts().aborts == 1);
  CHECK_EVENTUALLY(recorder.released == 1);
  CHECK_EQ(recorder.errors, 0);
}

void TestTransmitErrorFailsStream() {
  Fixture fixture;
  Recorder recorder;
  dms_stream* const stream = fixture.Connect(&recorder);
  fixture.dmesh->InjectEvent(fixture.qp, DMESH_EVENT_TX_ERROR);
  CHECK_EVENTUALLY(recorder.errors == 1);
  CHECK_EQ(recorder.last_error, EPIPE);
  CHECK_EQ(dms_stream_write(stream, "x", 1), -EPIPE);
  dms_stream_close(stream);
  CHECK_EVENTUALLY(recorder.released == 1);
}

void TestNoCallbackAfterClose() {
  Fixture fixture;
  Recorder recorder;
  dms_stream* const stream = fixture.Connect(&recorder);
  dms_stream_close(stream);
  fixture.dmesh->InjectReceive(fixture.qp, "dropped");
  fixture.dmesh->InjectEvent(fixture.qp, DMESH_EVENT_RECV_FIN);
  CHECK_EVENTUALLY(recorder.released == 1);
  std::this_thread::sleep_for(20ms);
  CHECK_EQ(recorder.Received(), "");
  CHECK_EQ(recorder.eof, 0);
  CHECK_EQ(recorder.calls_after_release, 0);
  CHECK_EQ(recorder.released, 1);
}

void TestUnboundCloseDestroysQp() {
  Fixture fixture;
  dms_stream_close(fixture.Connect());
  CHECK_EVENTUALLY(fixture.dmesh->counts().destroys == 1);
}

void TestRuntimeCloseFailsLiveStreams() {
  Fixture fixture;
  Recorder recorder;
  dms_stream* const stream = fixture.Connect(&recorder);
  fixture.CloseRuntime();
  CHECK_EQ(recorder.errors, 1);
  CHECK_EQ(recorder.last_error, ECANCELED);
  CHECK_EQ(fixture.dmesh->counts().channel_destroys, size_t{1});
  CHECK_EQ(dms_stream_write(stream, "x", 1), -EPIPE);
  dms_stream_close(stream);
  CHECK_EQ(recorder.released, 1);
}

void TestConnectFailureReportsErrno() {
  Fixture fixture;
  fixture.dmesh->FailNextCreateQp(ENOENT);
  Delivery delivery;
  dms_connect(fixture.runtime, "missing.test:80", Delivery::OnConnect,
              &delivery);
  CHECK_EVENTUALLY(delivery.count == 1);
  CHECK_TRUE(delivery.stream == nullptr);
  CHECK_EQ(delivery.err, ECONNREFUSED);
}

void TestBindRules() {
  Fixture fixture;
  dms_stream* const stream = fixture.Connect();
  CHECK_EQ(dms_stream_write(stream, "x", 1), -EINVAL);
  dms_stream_callbacks partial = Recorder::kCallbacks;
  partial.recv = nullptr;
  Recorder recorder;
  CHECK_EQ(dms_stream_bind(stream, &partial, &recorder), -EINVAL);
  CHECK_EQ(dms_stream_bind(stream, &Recorder::kCallbacks, &recorder), 0);
  CHECK_EQ(dms_stream_bind(stream, &Recorder::kCallbacks, &recorder),
           -EALREADY);
  dms_stream_close(stream);
  CHECK_EVENTUALLY(recorder.released == 1);
}

void TestAbiVersion() { CHECK_EQ(dms_abi_version(), DMS_ABI_VERSION); }

}  // namespace
}  // namespace dpumesh::grpc::testing

int main() {
  using namespace dpumesh::grpc::testing;
  return RunTests({
      {"ABI version", TestAbiVersion},
      {"migration prepares flow and reconnect reuses it across reactors",
       TestMigrationPreparesFlowAndReusesItOnAnotherReactor},
      {"migration preparation failure preserves source",
       TestMigrationPreparationFailurePreservesSource},
      {"runtime closes unused prepared flow",
       TestRuntimeClosesUnusedPreparedFlow},
      {"write splits at post max", TestWriteSplitsAtPostMax},
      {"post fills the reservation", TestPostFillsReservation},
      {"receives arrive in order", TestReceivesArriveInOrder},
      {"hold keeps credit until resume", TestHoldKeepsCreditUntilResume},
      {"EAGAIN then writable", TestEagainThenWritable},
      {"refused write posts nothing", TestRefusedWritePostsNothing},
      {"FIN then close", TestFinThenClose},
      {"accept replays early bytes", TestAcceptReplaysEarlyBytes},
      {"listen NULL rejects", TestListenNullRejects},
      {"abort resets", TestAbortResets},
      {"transmit error fails stream", TestTransmitErrorFailsStream},
      {"no callback after close", TestNoCallbackAfterClose},
      {"unbound close destroys QP", TestUnboundCloseDestroysQp},
      {"runtime close fails live streams", TestRuntimeCloseFailsLiveStreams},
      {"connect failure reports errno", TestConnectFailureReportsErrno},
      {"bind rules", TestBindRules},
  });
}
