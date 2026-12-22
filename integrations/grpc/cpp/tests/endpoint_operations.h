#ifndef DPUMESH_GRPC_TESTS_ENDPOINT_OPERATIONS_H
#define DPUMESH_GRPC_TESTS_ENDPOINT_OPERATIONS_H

#include <cstddef>
#include <initializer_list>
#include <memory>
#include <mutex>
#include <string>
#include <utility>

#include <grpc/event_engine/event_engine.h>
#include <grpc/event_engine/slice.h>
#include <grpc/event_engine/slice_buffer.h>

#include "absl/status/status.h"
#include "dmesh_endpoint.h"

namespace dpumesh::grpc::testing {

// Counts an operation's callbacks and keeps the last status.
class CallbackResult {
 public:
  absl::AnyInvocable<void(absl::Status)> Callback() {
    return [state = state_](absl::Status status) {
      std::lock_guard<std::mutex> lock(state->mu);
      ++state->calls;
      state->status = std::move(status);
    };
  }

  int calls() const {
    std::lock_guard<std::mutex> lock(state_->mu);
    return state_->calls;
  }
  absl::Status status() const {
    std::lock_guard<std::mutex> lock(state_->mu);
    return state_->status;
  }
  absl::StatusCode code() const { return status().code(); }

 private:
  struct State {
    std::mutex mu;
    int calls = 0;
    absl::Status status;
  };
  const std::shared_ptr<State> state_ = std::make_shared<State>();
};

// One DmeshEndpoint::Read(), started by the constructor.
struct ReadOperation {
  explicit ReadOperation(DmeshEndpoint* endpoint)
      : synchronous(
            endpoint->Read(result.Callback(), &buffer,
                           DmeshEndpoint::EventEngine::Endpoint::ReadArgs())) {}

  std::string bytes() {
    std::string bytes;
    for (size_t i = 0; i < buffer.Count(); ++i) {
      bytes += buffer[i].as_string_view();
    }
    return bytes;
  }

  DmeshEndpoint::SliceBuffer buffer;
  CallbackResult result;
  const bool synchronous;
};

// One DmeshEndpoint::Write() of `slices`, started by the constructor.
struct WriteOperation {
  WriteOperation(DmeshEndpoint* endpoint,
                 std::initializer_list<std::string> slices)
      : buffer(MakeBuffer(slices)),
        synchronous(endpoint->Write(
            result.Callback(), &buffer,
            DmeshEndpoint::EventEngine::Endpoint::WriteArgs())) {}

  static DmeshEndpoint::SliceBuffer MakeBuffer(
      std::initializer_list<std::string> slices) {
    DmeshEndpoint::SliceBuffer buffer;
    for (const std::string& bytes : slices) {
      buffer.Append(
          grpc_event_engine::experimental::Slice::FromCopiedString(bytes));
    }
    return buffer;
  }

  DmeshEndpoint::SliceBuffer buffer;
  CallbackResult result;
  const bool synchronous;
};

}  // namespace dpumesh::grpc::testing

#endif  // DPUMESH_GRPC_TESTS_ENDPOINT_OPERATIONS_H
