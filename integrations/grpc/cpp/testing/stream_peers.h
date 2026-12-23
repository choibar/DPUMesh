#ifndef DPUMESH_GRPC_TESTING_STREAM_PEERS_H
#define DPUMESH_GRPC_TESTING_STREAM_PEERS_H

// An echo server and a client over the stream C ABI.

#include <errno.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <string>

#include "dpumesh_stream.h"

namespace dpumesh::grpc::testing {

inline void* AllocateReceive(void* /*ctx*/, size_t len) {
  return std::malloc(len);
}

// Returns every byte of the streams it accepts and closes each after its
// peer's FIN. It must outlive the runtime.
class StreamEcho {
 public:
  // The accept callback; `ctx` is the StreamEcho.
  static void OnAccept(void* ctx, dms_stream* stream) {
    auto* const echo = static_cast<StreamEcho*>(ctx);
    ++echo->live_streams_;
    auto* const connection = new Connection;
    connection->echo = echo;
    connection->stream = stream;
    dms_stream_bind(stream, &Connection::kCallbacks, connection);
  }

  int live_streams() const { return live_streams_; }
  // Writes that found no transmit credit.
  int blocked_writes() const { return blocked_writes_; }

 private:
  struct Connection {
    StreamEcho* echo;
    dms_stream* stream;  // nullptr once closed
    std::mutex mu;
    std::string unsent;
    bool ended = false;  // the peer finished, or the stream failed

    // Requires mu.
    void Advance() {
      if (stream == nullptr) return;
      while (!unsent.empty()) {
        const ssize_t written =
            dms_stream_write(stream, unsent.data(), unsent.size());
        if (written == -EAGAIN) {
          ++echo->blocked_writes_;
          return;
        }
        if (written < 0) {
          unsent.clear();
          ended = true;
        } else {
          unsent.erase(0, static_cast<size_t>(written));
        }
      }
      if (ended) {
        dms_stream_close(stream);
        stream = nullptr;
      }
    }

    static int Receive(void* ctx, void* buf, size_t len) {
      auto* const connection = static_cast<Connection*>(ctx);
      std::lock_guard<std::mutex> lock(connection->mu);
      connection->unsent.append(static_cast<char*>(buf), len);
      std::free(buf);
      connection->Advance();
      return DMS_RECV_OK;
    }
    static void Writable(void* ctx) {
      auto* const connection = static_cast<Connection*>(ctx);
      std::lock_guard<std::mutex> lock(connection->mu);
      connection->Advance();
    }
    static void Eof(void* ctx) {
      auto* const connection = static_cast<Connection*>(ctx);
      std::lock_guard<std::mutex> lock(connection->mu);
      connection->ended = true;
      connection->Advance();
    }
    static void Error(void* ctx, int err, const char* message) {
      std::fprintf(stderr, "echo stream error %d: %s\n", err, message);
      auto* const connection = static_cast<Connection*>(ctx);
      std::lock_guard<std::mutex> lock(connection->mu);
      connection->unsent.clear();
      connection->ended = true;
      connection->Advance();
    }
    static void Released(void* ctx) {
      auto* const connection = static_cast<Connection*>(ctx);
      --connection->echo->live_streams_;
      delete connection;
    }
    static constexpr dms_stream_callbacks kCallbacks = {
        AllocateReceive, Receive, Writable, Eof, Error, Released};
  };

  std::atomic<int> live_streams_{0};
  std::atomic<int> blocked_writes_{0};
};

// One dialed stream that keeps what it receives. It must outlive the runtime.
struct StreamClient {
  dms_stream* stream = nullptr;  // set before `connected`
  std::atomic<bool> connected{false};
  std::atomic<bool> failed{false};  // or ended by the peer
  std::atomic<bool> released{false};
  // Withholds the receive credit of what arrives; the caller resumes.
  std::atomic<bool> hold{false};
  std::atomic<int> held_receives{0};
  std::mutex mu;
  std::string received;

  size_t ReceivedLength() {
    std::lock_guard<std::mutex> lock(mu);
    return received.size();
  }

  // The connect callback; `ctx` is the StreamClient.
  static void OnConnect(void* ctx, dms_stream* stream, int err,
                        const char* message) {
    auto* const client = static_cast<StreamClient*>(ctx);
    if (stream == nullptr) {
      Error(ctx, err, message);
      return;
    }
    client->stream = stream;
    dms_stream_bind(stream, &kCallbacks, client);
    client->connected = true;
  }

  static int Receive(void* ctx, void* buf, size_t len) {
    auto* const client = static_cast<StreamClient*>(ctx);
    {
      std::lock_guard<std::mutex> lock(client->mu);
      client->received.append(static_cast<char*>(buf), len);
    }
    std::free(buf);
    if (!client->hold) return DMS_RECV_OK;
    ++client->held_receives;
    return DMS_RECV_HOLD;
  }
  static void Writable(void* /*ctx*/) {}  // WriteAll() polls
  static void Eof(void* ctx) { static_cast<StreamClient*>(ctx)->failed = true; }
  static void Error(void* ctx, int err, const char* message) {
    std::fprintf(stderr, "client stream error %d: %s\n", err, message);
    static_cast<StreamClient*>(ctx)->failed = true;
  }
  static void Released(void* ctx) {
    static_cast<StreamClient*>(ctx)->released = true;
  }
  static constexpr dms_stream_callbacks kCallbacks = {
      AllocateReceive, Receive, Writable, Eof, Error, Released};
};

// Writes all of `bytes`, spinning while there is no transmit credit.
inline bool WriteAll(dms_stream* stream, const std::string& bytes) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(10);
  size_t sent = 0;
  while (sent < bytes.size()) {
    const ssize_t written =
        dms_stream_write(stream, bytes.data() + sent, bytes.size() - sent);
    if (written == -EAGAIN) {
      if (std::chrono::steady_clock::now() > deadline) return false;
    } else if (written < 0) {
      return false;
    } else {
      sent += static_cast<size_t>(written);
    }
  }
  return true;
}

}  // namespace dpumesh::grpc::testing

#endif  // DPUMESH_GRPC_TESTING_STREAM_PEERS_H
