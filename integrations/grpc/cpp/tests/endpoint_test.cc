// DmeshEndpoint over a transport the test controls, on one thread.
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <grpc/event_engine/internal/memory_allocator_impl.h>
#include <grpc/event_engine/memory_allocator.h>
#include <grpc/event_engine/memory_request.h>
#include <grpc/slice.h>

#include "absl/status/status.h"
#include "dmesh_endpoint.h"
#include "endpoint_operations.h"
#include "manual_executor.h"
#include "test_support.h"

namespace dpumesh::grpc::testing {
namespace {

using MemoryRequest = grpc_event_engine::experimental::MemoryRequest;

// Exact-size slices, unless the test asks for a wrong one.
class TestMemoryAllocator final
    : public grpc_event_engine::experimental::internal::MemoryAllocatorImpl {
 public:
  size_t Reserve(MemoryRequest request) override { return request.max(); }
  grpc_slice MakeSlice(MemoryRequest request) override {
    return grpc_slice_malloc(forced_size != 0 ? forced_size : request.max());
  }
  void Release(size_t /*bytes*/) override {}
  void Shutdown() override {}

  size_t forced_size = 0;
};

// What the test and the endpoint's transport share.
struct TransportState {
  std::weak_ptr<ConnectionSink> sink;
  size_t max_post_size = 4096;
  // The results of the next posts; accepted once it is empty.
  std::deque<PostResult> results;
  std::vector<std::string> posts;
  int resumes = 0;
  int closes = 0;
};

class FakeEndpointTransport final : public EndpointTransport {
 public:
  explicit FakeEndpointTransport(std::shared_ptr<TransportState> state)
      : state_(std::move(state)) {}

  void BindSink(std::weak_ptr<ConnectionSink> sink) override {
    state_->sink = std::move(sink);
  }
  size_t MaxPostSize() const override { return state_->max_post_size; }
  PostResult Post(size_t length, FillBuffer fill) override {
    PostResult result = PostResult::Accepted();
    if (!state_->results.empty()) {
      result = std::move(state_->results.front());
      state_->results.pop_front();
    }
    if (result.code == PostCode::kAccepted) {
      std::string bytes(length, '\0');
      fill(reinterpret_cast<uint8_t*>(bytes.data()));
      state_->posts.push_back(std::move(bytes));
    }
    return result;
  }
  void ResumeReceive() override { ++state_->resumes; }
  void Close() override { ++state_->closes; }

 private:
  const std::shared_ptr<TransportState> state_;
};

struct Fixture {
  Fixture()
      : endpoint(std::make_unique<DmeshEndpoint>(
            std::make_unique<FakeEndpointTransport>(transport), callbacks,
            grpc_event_engine::experimental::MemoryAllocator(allocator))),
        sink(transport->sink.lock()) {}

  ReceiveOutcome Receive(const std::string& bytes) {
    return sink->OnIncomingData(absl::MakeConstSpan(
        reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size()));
  }

  const std::shared_ptr<ManualExecutor> callbacks =
      std::make_shared<ManualExecutor>();
  const std::shared_ptr<TestMemoryAllocator> allocator =
      std::make_shared<TestMemoryAllocator>();
  const std::shared_ptr<TransportState> transport =
      std::make_shared<TransportState>();
  std::unique_ptr<DmeshEndpoint> endpoint;
  // As a reactor holds it while it delivers an event.
  const std::shared_ptr<ConnectionSink> sink;
};

// A read and a write that both wait, for the tests of what ends them.
struct PendingOperations {
  explicit PendingOperations(Fixture* fixture)
      : read(fixture->endpoint.get()), write(Block(fixture), {"pending"}) {
    CHECK_TRUE(!read.synchronous);
    CHECK_TRUE(!write.synchronous);
    CHECK_EQ(read.result.calls(), 0);
    CHECK_EQ(write.result.calls(), 0);
  }

  static DmeshEndpoint* Block(Fixture* fixture) {
    fixture->transport->results.push_back(PostResult::WouldBlock());
    return fixture->endpoint.get();
  }

  void CheckFailed(absl::StatusCode code) {
    CHECK_EQ(read.result.calls(), 1);
    CHECK_EQ(read.result.code(), code);
    CHECK_EQ(write.result.calls(), 1);
    CHECK_EQ(write.result.code(), code);
    CHECK_EQ(write.buffer.Length(), size_t{0});
  }

  ReadOperation read;
  WriteOperation write;
};

void TestQueuedReadCompletesSynchronously() {
  Fixture fixture;
  CHECK_TRUE(fixture.Receive("queued bytes").status.ok());
  ReadOperation read(fixture.endpoint.get());
  CHECK_TRUE(read.synchronous);
  CHECK_EQ(read.result.calls(), 0);
  CHECK_EQ(read.bytes(), "queued bytes");
  CHECK_EQ(fixture.callbacks->size(), size_t{0});
}

void TestIncomingBufferIsAdoptedWithoutCopy() {
  Fixture fixture;
  static int released;
  released = 0;
  const std::string payload = "adopted bytes";
  auto* const bytes = static_cast<uint8_t*>(std::malloc(payload.size()));
  std::memcpy(bytes, payload.data(), payload.size());
  const auto release = [](void* arg) {
    std::free(arg);
    ++released;
  };
  CHECK_TRUE(
      fixture.sink->OnIncomingBuffer(bytes, payload.size(), release, bytes)
          .status.ok());
  {
    ReadOperation read(fixture.endpoint.get());
    CHECK_TRUE(read.synchronous);
    CHECK_EQ(read.bytes(), payload);
    CHECK_TRUE(read.buffer[0].data() == bytes);
    CHECK_EQ(released, 0);
  }
  CHECK_EQ(released, 1);
}

void TestPendingReadCompletesOnDelivery() {
  Fixture fixture;
  ReadOperation read(fixture.endpoint.get());
  CHECK_TRUE(!read.synchronous);
  CHECK_TRUE(fixture.Receive("async bytes").status.ok());
  CHECK_EQ(read.result.calls(), 1);
  CHECK_TRUE(read.result.status().ok());
  CHECK_EQ(read.bytes(), "async bytes");
  CHECK_EQ(fixture.callbacks->size(), size_t{0});
}

void TestRemoteEofFailsPendingAndFutureReads() {
  Fixture fixture;
  ReadOperation pending(fixture.endpoint.get());
  CHECK_TRUE(!pending.synchronous);
  fixture.sink->OnRemoteEof();
  CHECK_EQ(pending.result.calls(), 0);
  fixture.callbacks->RunAll();
  CHECK_EQ(pending.result.calls(), 1);
  CHECK_EQ(pending.result.code(), absl::StatusCode::kUnavailable);

  ReadOperation later(fixture.endpoint.get());
  CHECK_TRUE(!later.synchronous);
  CHECK_EQ(later.result.calls(), 0);
  fixture.callbacks->RunAll();
  CHECK_EQ(later.result.code(), absl::StatusCode::kUnavailable);
}

void TestBufferedDataPrecedesRemoteEof() {
  Fixture fixture;
  CHECK_TRUE(fixture.Receive("last bytes").status.ok());
  fixture.sink->OnRemoteEof();

  ReadOperation data(fixture.endpoint.get());
  CHECK_TRUE(data.synchronous);
  CHECK_EQ(data.result.calls(), 0);
  CHECK_EQ(data.bytes(), "last bytes");

  ReadOperation eof(fixture.endpoint.get());
  CHECK_TRUE(!eof.synchronous);
  fixture.callbacks->RunAll();
  CHECK_EQ(eof.result.code(), absl::StatusCode::kUnavailable);
}

void TestWriteSplitsSlicesAcrossPosts() {
  Fixture fixture;
  fixture.transport->max_post_size = 3;
  WriteOperation write(fixture.endpoint.get(), {"abcde", "fg"});
  CHECK_TRUE(write.synchronous);
  CHECK_EQ(write.result.calls(), 0);
  CHECK_EQ(write.buffer.Length(), size_t{0});
  CHECK_EQ(fixture.callbacks->size(), size_t{0});
  CHECK_EQ(fixture.transport->posts,
           (std::vector<std::string>{"abc", "def", "g"}));
}

void TestWriteCoalescesSlicesIntoOnePost() {
  Fixture fixture;
  const std::string first(64, 'a');
  const std::string second(64, 'b');
  WriteOperation write(fixture.endpoint.get(), {first, second});
  CHECK_TRUE(write.synchronous);
  CHECK_EQ(write.result.calls(), 0);
  CHECK_EQ(fixture.transport->posts,
           (std::vector<std::string>{first + second}));
}

void TestReceiveHoldsCreditAboveHighWaterUntilRead() {
  Fixture fixture;
  const std::string chunk(64 * 1024, 'r');
  const size_t receives = kReceiveHighWaterBytes / chunk.size() + 4;
  size_t held = 0;
  for (size_t i = 0; i < receives; ++i) {
    const ReceiveOutcome outcome = fixture.Receive(chunk);
    CHECK_TRUE(outcome.status.ok());
    if (outcome.hold_credit) ++held;
  }
  CHECK_EQ(held, size_t{4});
  CHECK_EQ(fixture.transport->resumes, 0);

  ReadOperation read(fixture.endpoint.get());
  CHECK_TRUE(read.synchronous);
  CHECK_EQ(read.result.calls(), 0);
  CHECK_EQ(read.buffer.Length(), chunk.size() * receives);
  CHECK_EQ(fixture.transport->resumes, 1);

  // A read waiting on the endpoint absorbs the bytes, so nothing queues and no
  // credit is held.
  ReadOperation waiting(fixture.endpoint.get());
  CHECK_TRUE(!waiting.synchronous);
  CHECK_TRUE(!fixture.Receive(chunk).hold_credit);
  CHECK_EQ(fixture.transport->resumes, 1);
}

void TestRemoteEofFailsParkedWrite() {
  Fixture fixture;
  fixture.transport->results.push_back(PostResult::WouldBlock());
  WriteOperation write(fixture.endpoint.get(), {"parked"});
  CHECK_TRUE(!write.synchronous);
  CHECK_EQ(write.result.calls(), 0);

  // The write waits for capacity backed by the departed peer's credits, so EOF
  // completes it with an error.
  fixture.sink->OnRemoteEof();
  fixture.callbacks->RunAll();
  CHECK_EQ(write.result.calls(), 1);
  CHECK_EQ(write.result.code(), absl::StatusCode::kUnavailable);
  CHECK_EQ(write.buffer.Length(), size_t{0});
  CHECK_EQ(fixture.transport->closes, 1);
}

void TestWriteWouldBlockAndResumesExactlyOnce() {
  Fixture fixture;
  fixture.transport->results.push_back(PostResult::WouldBlock());
  WriteOperation write(fixture.endpoint.get(), {"retry"});
  CHECK_TRUE(!write.synchronous);
  CHECK_EQ(fixture.transport->posts.size(), size_t{0});
  CHECK_EQ(fixture.callbacks->size(), size_t{0});

  fixture.sink->OnWritable();
  fixture.sink->OnWritable();
  CHECK_EQ(write.result.calls(), 1);
  CHECK_TRUE(write.result.status().ok());
  CHECK_EQ(fixture.transport->posts, (std::vector<std::string>{"retry"}));
}

void TestTransportErrorFailsReadAndWrite() {
  Fixture fixture;
  PendingOperations pending(&fixture);
  fixture.sink->OnTransportError(absl::InternalError("injected failure"));
  fixture.callbacks->RunAll();
  pending.CheckFailed(absl::StatusCode::kInternal);
  CHECK_EQ(fixture.transport->closes, 1);
}

void TestPostFailureFailsReadAndWrite() {
  Fixture fixture;
  PendingOperations pending(&fixture);
  fixture.transport->results.push_back(
      PostResult::Failed(absl::InternalError("post failed")));
  fixture.sink->OnWritable();
  pending.CheckFailed(absl::StatusCode::kInternal);
  CHECK_EQ(fixture.transport->closes, 1);
}

// The failure completes the write by its callback, inside Write() itself.
void TestFailureInsideWriteCompletesInline() {
  Fixture fixture;
  ReadOperation read(fixture.endpoint.get());
  fixture.transport->results.push_back(
      PostResult::Failed(absl::InternalError("post failed")));
  WriteOperation write(fixture.endpoint.get(), {"pending"});
  CHECK_TRUE(!write.synchronous);
  CHECK_EQ(read.result.code(), absl::StatusCode::kInternal);
  CHECK_EQ(write.result.code(), absl::StatusCode::kInternal);
  CHECK_EQ(write.buffer.Length(), size_t{0});
  CHECK_EQ(fixture.transport->closes, 1);
}

void TestZeroMaxPostSizeFailsEndpoint() {
  Fixture fixture;
  fixture.transport->max_post_size = 0;
  ReadOperation read(fixture.endpoint.get());
  CHECK_TRUE(!read.synchronous);
  WriteOperation write(fixture.endpoint.get(), {"pending"});
  CHECK_TRUE(!write.synchronous);
  CHECK_EQ(read.result.code(), absl::StatusCode::kInternal);
  CHECK_EQ(write.result.code(), absl::StatusCode::kInternal);
  CHECK_EQ(fixture.transport->closes, 1);
}

void TestAllocatorMismatchFailsBothOperations() {
  Fixture fixture;
  PendingOperations pending(&fixture);
  fixture.allocator->forced_size = 1;
  const ReceiveOutcome outcome = fixture.Receive("too large");
  CHECK_EQ(outcome.status.code(), absl::StatusCode::kResourceExhausted);
  pending.CheckFailed(absl::StatusCode::kResourceExhausted);
  CHECK_EQ(fixture.transport->closes, 1);
}

void TestDestructionCancelsPendingOperations() {
  Fixture fixture;
  PendingOperations pending(&fixture);
  fixture.endpoint.reset();
  CHECK_EQ(fixture.transport->closes, 1);
  CHECK_EQ(pending.read.result.calls(), 0);
  CHECK_EQ(pending.write.result.calls(), 0);
  fixture.callbacks->RunAll();
  pending.CheckFailed(absl::StatusCode::kCancelled);
}

void TestEmptyWriteIsSynchronous() {
  Fixture fixture;
  WriteOperation write(fixture.endpoint.get(), {});
  CHECK_TRUE(write.synchronous);
  CHECK_EQ(write.result.calls(), 0);
  CHECK_EQ(fixture.callbacks->size(), size_t{0});
}

}  // namespace
}  // namespace dpumesh::grpc::testing

int main() {
  using namespace dpumesh::grpc::testing;
  return RunTests({
      {"queued read completes synchronously",
       TestQueuedReadCompletesSynchronously},
      {"incoming buffer is adopted without a copy",
       TestIncomingBufferIsAdoptedWithoutCopy},
      {"pending read completes on delivery",
       TestPendingReadCompletesOnDelivery},
      {"remote EOF fails reads", TestRemoteEofFailsPendingAndFutureReads},
      {"buffered data precedes remote EOF", TestBufferedDataPrecedesRemoteEof},
      {"write splits slices across posts", TestWriteSplitsSlicesAcrossPosts},
      {"write coalesces slices into one post",
       TestWriteCoalescesSlicesIntoOnePost},
      {"remote EOF fails a parked write", TestRemoteEofFailsParkedWrite},
      {"receive holds credit above high water",
       TestReceiveHoldsCreditAboveHighWaterUntilRead},
      {"write resumes after backpressure",
       TestWriteWouldBlockAndResumesExactlyOnce},
      {"transport error fails pending operations",
       TestTransportErrorFailsReadAndWrite},
      {"post failure fails pending operations",
       TestPostFailureFailsReadAndWrite},
      {"failure inside a write completes inline",
       TestFailureInsideWriteCompletesInline},
      {"zero max post size fails endpoint", TestZeroMaxPostSizeFailsEndpoint},
      {"allocator mismatch fails pending operations",
       TestAllocatorMismatchFailsBothOperations},
      {"destruction cancels pending operations",
       TestDestructionCancelsPendingOperations},
      {"empty write is synchronous", TestEmptyWriteIsSynchronous},
  });
}
