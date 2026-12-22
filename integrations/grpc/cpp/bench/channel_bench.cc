// The C++ peer of integrations/grpc/go/cmd/channel-bench. It speaks the same
// wire (/dmesh.ChannelBench/Echo, a 64-byte raw request echoed unchanged, bytes
// 0-7 the little-endian sequence number and 8-15 the worker ID), takes the same
// flags and prints the same JSON lines, over the DPUMesh C++ adapter or, with
// -tcp host:port, kernel TCP. -start-file is not supported. With -tcp,
// native_dials is empty: gRPC C++ exposes no dial count, so a TCP reconnect is
// not detected.
#include <errno.h>
#include <signal.h>
#include <sys/resource.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <climits>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <grpc/impl/channel_arg_names.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/generic/generic_stub.h>
#include <grpcpp/passive_listener.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>
#include <grpcpp/support/byte_buffer.h>

#include "dmesh_api_ops.h"
#include "dmesh_grpc_runtime.h"
#include "dmesh_runtime.h"
#include "forwarding_dmesh_ops.h"
#include "generic_echo.h"

namespace {

using dpumesh::grpc::DmeshRuntime;
using dpumesh::grpc::testing::CallEcho;
using dpumesh::grpc::testing::EchoService;
using dpumesh::grpc::testing::FromBuffer;
using dpumesh::grpc::testing::ToBuffer;
using std::chrono::duration_cast;
using std::chrono::nanoseconds;
using Clock = std::chrono::steady_clock;
using WallClock = std::chrono::system_clock;

constexpr char kMethod[] = "/dmesh.ChannelBench/Echo";
constexpr size_t kPayloadBytes = 64;

// ---- flags ----------------------------------------------------------------

struct Config {
  std::string mode = "client";
  int connections = 1;
  int concurrency = 64;
  nanoseconds warmup = std::chrono::seconds(3);
  nanoseconds duration = std::chrono::seconds(10);
  nanoseconds rpc_timeout = std::chrono::seconds(5);
  nanoseconds timeout = std::chrono::seconds(90);
  std::string tcp;   // empty: DPUMesh
  int reactors = 0;  // 0: DPUMESH_REACTORS
};

// Go's time.ParseDuration for a decimal number and one unit.
bool ParseDuration(const std::string& text, nanoseconds* duration) {
  static const std::map<std::string, double> kUnitNanoseconds = {
      {"ns", 1},  {"us", 1e3}, {"ms", 1e6},
      {"s", 1e9}, {"m", 60e9}, {"h", 3600e9}};
  char* unit = nullptr;
  const double value = std::strtod(text.c_str(), &unit);
  const auto found = kUnitNanoseconds.find(unit);
  if (unit == text.c_str() || found == kUnitNanoseconds.end()) return false;
  *duration = nanoseconds(static_cast<int64_t>(value * found->second));
  return true;
}

bool ParseInt(const std::string& text, int* number) {
  char* end = nullptr;
  const long value = std::strtol(text.c_str(), &end, 10);
  if (text.empty() || *end != '\0' || value < INT_MIN || value > INT_MAX) {
    return false;
  }
  *number = static_cast<int>(value);
  return true;
}

// Accepts -name value, -name=value and the -- forms, as Go's flag package
// does. Returns an error message, empty on success.
std::string ParseFlags(int argc, char** argv, Config* config) {
  using Setter = std::function<bool(const std::string& value)>;
  const auto text = [](std::string* field) -> Setter {
    return [field](const std::string& value) {
      *field = value;
      return true;
    };
  };
  const auto number = [](int* field) -> Setter {
    return [field](const std::string& value) { return ParseInt(value, field); };
  };
  const auto duration = [](nanoseconds* field) -> Setter {
    return [field](const std::string& value) {
      return ParseDuration(value, field);
    };
  };
  const std::map<std::string, Setter> setters = {
      {"mode", text(&config->mode)},
      {"tcp", text(&config->tcp)},
      {"connections", number(&config->connections)},
      {"concurrency", number(&config->concurrency)},
      {"reactors",
       [config](const std::string& value) {
         return ParseInt(value, &config->reactors) && config->reactors > 0;
       }},
      {"warmup", duration(&config->warmup)},
      {"duration", duration(&config->duration)},
      {"rpc-timeout", duration(&config->rpc_timeout)},
      {"timeout", duration(&config->timeout)},
  };
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    const size_t dashes = arg.rfind("--", 0) == 0 ? 2 : 1;
    if (arg.size() <= dashes || arg[0] != '-') {
      return "unexpected argument " + arg;
    }
    const size_t equals = arg.find('=');
    const std::string name = arg.substr(dashes, equals - dashes);
    if (equals == std::string::npos && i + 1 == argc) {
      return "flag -" + name + " needs a value";
    }
    const std::string value =
        equals == std::string::npos ? argv[++i] : arg.substr(equals + 1);
    const auto setter = setters.find(name);
    if (setter == setters.end()) return "unknown flag -" + name;
    if (!setter->second(value)) {
      return "invalid value for -" + name + ": " + value;
    }
  }
  return "";
}

// ---- output ---------------------------------------------------------------

// RFC 3339 with nanoseconds and trailing zeros trimmed, as Go marshals a
// time.Time.
std::string Rfc3339(WallClock::time_point time) {
  const auto since_epoch = time.time_since_epoch();
  const auto seconds = duration_cast<std::chrono::seconds>(since_epoch);
  const time_t whole = static_cast<time_t>(seconds.count());
  const long fraction =
      duration_cast<nanoseconds>(since_epoch - seconds).count();
  struct tm utc;
  gmtime_r(&whole, &utc);
  char text[64];
  const size_t length =
      std::strftime(text, sizeof(text), "%Y-%m-%dT%H:%M:%S", &utc);
  if (fraction != 0) {
    std::snprintf(text + length, sizeof(text) - length, ".%09ld", fraction);
  }
  std::string trimmed = text;
  if (fraction != 0) trimmed.erase(trimmed.find_last_not_of('0') + 1);
  return trimmed + "Z";
}

// The wall-clock time of a steady-clock instant.
WallClock::time_point ToWall(Clock::time_point time) {
  return WallClock::now() +
         duration_cast<WallClock::duration>(time - Clock::now());
}

std::string JsonString(const std::string& text) {
  std::string json = "\"";
  for (const char c : text) {
    if (c == '"' || c == '\\') {
      json += '\\';
      json += c;
    } else if (static_cast<unsigned char>(c) < 0x20) {
      char escaped[8];
      std::snprintf(escaped, sizeof(escaped), "\\u%04x", c);
      json += escaped;
    } else {
      json += c;
    }
  }
  return json + "\"";
}

template <typename T>
std::string JsonArray(const std::vector<T>& values) {
  std::string json = "[";
  for (size_t i = 0; i < values.size(); ++i) {
    if (i != 0) json += ",";
    json += std::to_string(values[i]);
  }
  return json + "]";
}

void PrintMarker(const char* event, Clock::time_point at) {
  std::printf("{\"event\":\"%s\",\"timestamp\":\"%s\",\"emitted_at\":\"%s\"}\n",
              event, Rfc3339(ToWall(at)).c_str(),
              Rfc3339(WallClock::now()).c_str());
  std::fflush(stdout);
}

// ---- native accounting ----------------------------------------------------

// Counts native dials and closes and records failed teardown, like the Go
// benchmark's dial counter and close tracker.
class NativeCounters {
 public:
  void AddDial() { ++dials_; }
  // `result` is what the native close returned.
  void AddClose(const char* what, int result) {
    ++closes_;
    RecordFailure(what, result);
  }
  void RecordFailure(const char* what, int result) {
    if (result == 0) return;
    const int error = errno;
    std::lock_guard<std::mutex> lock(mu_);
    if (!errors_.empty()) errors_ += "; ";
    errors_ += std::string(what) + ": " + std::strerror(error);
  }

  int64_t dials() const { return dials_; }
  int64_t open() const { return dials_ - closes_; }
  std::string errors() const {
    std::lock_guard<std::mutex> lock(mu_);
    return errors_;
  }

 private:
  std::atomic<int64_t> dials_{0};
  std::atomic<int64_t> closes_{0};
  mutable std::mutex mu_;
  std::string errors_;
};

class CountingOps final : public dpumesh::grpc::testing::ForwardingDmeshApiOps {
 public:
  explicit CountingOps(std::shared_ptr<NativeCounters> counters)
      : ForwardingDmeshApiOps(dpumesh::grpc::MakeNativeDmeshApiOps()),
        counters_(std::move(counters)) {}

  int DestroyChannel(dmesh_channel_t* channel) override {
    const int result = ForwardingDmeshApiOps::DestroyChannel(channel);
    counters_->RecordFailure("destroy channel", result);
    return result;
  }
  dmesh_qp_t* CreateQp(dmesh_channel_t* channel, const char* target) override {
    dmesh_qp_t* const qp = ForwardingDmeshApiOps::CreateQp(channel, target);
    if (qp != nullptr) counters_->AddDial();
    return qp;
  }
  int DestroyQp(dmesh_qp_t* qp) override {
    const int result = ForwardingDmeshApiOps::DestroyQp(qp);
    counters_->AddClose("destroy QP", result);
    return result;
  }
  int AbortQp(dmesh_qp_t* qp) override {
    const int result = ForwardingDmeshApiOps::AbortQp(qp);
    counters_->AddClose("abort QP", result);
    return result;
  }

 private:
  const std::shared_ptr<NativeCounters> counters_;
};

// The runtime of a run over DPUMesh, or nullptr with -tcp.
absl::StatusOr<std::shared_ptr<DmeshRuntime>> CreateRuntime(
    const Config& config, std::shared_ptr<NativeCounters> counters) {
  if (!config.tcp.empty()) return nullptr;
  auto ops = std::make_unique<CountingOps>(std::move(counters));
  if (config.reactors == 0) return DmeshRuntime::Create(std::move(ops));
  DmeshRuntime::Options options;
  options.reactor_count = static_cast<size_t>(config.reactors);
  return DmeshRuntime::Create(std::move(ops), options);
}

// ---- server ---------------------------------------------------------------

int RunServer(const Config& config) {
  // Blocked before gRPC starts threads, for the sigwait below.
  sigset_t stop_signals;
  sigemptyset(&stop_signals);
  sigaddset(&stop_signals, SIGINT);
  sigaddset(&stop_signals, SIGTERM);
  pthread_sigmask(SIG_BLOCK, &stop_signals, nullptr);

  const auto counters = std::make_shared<NativeCounters>();
  auto runtime = CreateRuntime(config, counters);
  if (!runtime.ok()) {
    std::fprintf(stderr, "runtime: %s\n", runtime.status().ToString().c_str());
    return 1;
  }

  EchoService service(kMethod);
  grpc::ServerBuilder builder;
  builder.RegisterCallbackGenericService(&service);
  std::unique_ptr<grpc::experimental::PassiveListener> listener;
  if (*runtime != nullptr) {
    builder.experimental().AddPassiveListener(grpc::InsecureServerCredentials(),
                                              listener);
  } else {
    builder.AddListeningPort(config.tcp, grpc::InsecureServerCredentials());
  }
  std::unique_ptr<grpc::Server> server = builder.BuildAndStart();
  if (server == nullptr) {
    std::fprintf(stderr, "server did not start\n");
    return 1;
  }

  std::unique_ptr<dpumesh::grpc::DmeshGrpcServerAttachment> attachment;
  const char* address = config.tcp.c_str();
  if (*runtime != nullptr) {
    auto attached = dpumesh::grpc::AttachDmeshGrpcServer(
        *runtime, listener.get(), {}, [](const absl::Status& status) {
          std::fprintf(stderr, "accept: %s\n", status.ToString().c_str());
        });
    if (!attached.ok()) {
      std::fprintf(stderr, "attach: %s\n",
                   attached.status().ToString().c_str());
      return 1;
    }
    attachment = *std::move(attached);
    const char* const dmesh_service = std::getenv("DPUMESH_SERVICE");
    address = dmesh_service != nullptr ? dmesh_service : "";
  }
  std::fprintf(stderr, "CHANNEL_BENCH_SERVER_READY service=%s\n", address);

  int signal_number = 0;
  sigwait(&stop_signals, &signal_number);
  attachment.reset();
  server->Shutdown(WallClock::now() + std::chrono::seconds(5));
  server->Wait();
  server.reset();
  runtime->reset();
  const std::string close_errors = counters->errors();
  if (!close_errors.empty()) {
    std::fprintf(stderr, "close: %s\n", close_errors.c_str());
    return 1;
  }
  std::fprintf(stderr, "CHANNEL_BENCH_SERVER_CLOSED\n");
  return 0;
}

// ---- load -----------------------------------------------------------------

double Seconds(nanoseconds duration) {
  return std::chrono::duration<double>(duration).count();
}

// One closed RPC loop. Calls alternate between two slots so the context and
// buffers of the call whose completion is running stay alive while the next
// call starts from inside that completion.
struct Worker {
  struct Slot {
    std::unique_ptr<grpc::ClientContext> context;
    grpc::ByteBuffer request, response;
  };

  Worker(int id, grpc::GenericStub* stub)
      : id(id), stub(stub), payload(kPayloadBytes, static_cast<char>(id + 1)) {
    SetWord(8, static_cast<uint64_t>(id));
    latencies_ns.reserve(16384);
  }

  // Writes `value` into the payload in little-endian order.
  void SetWord(size_t offset, uint64_t value) {
    for (size_t i = 0; i < 8; ++i) {
      payload[offset + i] = static_cast<char>(value >> (8 * i));
    }
  }

  const int id;
  grpc::GenericStub* const stub;
  std::string payload;
  std::string echoed;
  uint64_t sequence = 0;
  Slot slots[2];
  Clock::time_point call_start;
  std::vector<int64_t> latencies_ns;  // completed in the measured window
  uint64_t completed = 0;
  std::string error;  // ends the loop
};

// Runs the workers' loops until `end`. A failed call stops them all.
class Load {
 public:
  // `expected_dials` counts one dial per connection; 0 skips the check.
  Load(std::vector<std::unique_ptr<Worker>>* workers, nanoseconds rpc_timeout,
       const NativeCounters& counters, int64_t expected_dials)
      : workers_(workers),
        rpc_timeout_(duration_cast<WallClock::duration>(rpc_timeout)),
        counters_(counters),
        expected_dials_(expected_dials) {}

  // Records the latency of calls that complete in [start, end).
  void Start(Clock::time_point start, Clock::time_point end) {
    start_ = start;
    end_ = end;
    running_ = workers_->size();
    for (const auto& worker : *workers_) Issue(worker.get());
  }

  // Waits for every worker to stop; false at the deadline.
  bool WaitUntil(Clock::time_point deadline) {
    std::unique_lock<std::mutex> lock(mu_);
    return stopped_.wait_until(lock, deadline,
                               [this] { return running_ == 0; });
  }

  void Cancel() { cancelled_ = true; }

 private:
  void Issue(Worker* worker) {
    if (cancelled_ || Clock::now() >= end_) {
      Finish();
      return;
    }
    Worker::Slot* const slot = &worker->slots[worker->sequence & 1];
    worker->SetWord(0, ++worker->sequence);
    slot->context = std::make_unique<grpc::ClientContext>();
    slot->context->set_deadline(WallClock::now() + rpc_timeout_);
    slot->request = ToBuffer(worker->payload);
    slot->response.Clear();
    worker->call_start = Clock::now();
    worker->stub->UnaryCall(slot->context.get(), kMethod, grpc::StubOptions(),
                            &slot->request, &slot->response,
                            [this, worker, slot](const grpc::Status& status) {
                              Complete(worker, slot->response, status);
                            });
  }

  void Complete(Worker* worker, const grpc::ByteBuffer& response,
                const grpc::Status& status) {
    const Clock::time_point now = Clock::now();
    const std::string error = Verify(worker, response, status);
    if (!error.empty()) {
      worker->error = "worker " + std::to_string(worker->id) + " request " +
                      std::to_string(worker->sequence) + ": " + error;
      Cancel();
      Finish();
      return;
    }
    ++worker->completed;
    if (now >= start_ && now < end_) {
      worker->latencies_ns.push_back(
          duration_cast<nanoseconds>(now - worker->call_start).count());
    }
    Issue(worker);
  }

  std::string Verify(Worker* worker, const grpc::ByteBuffer& response,
                     const grpc::Status& status) const {
    if (!status.ok()) {
      return "rpc error: code = " + std::to_string(status.error_code()) +
             " desc = " + status.error_message();
    }
    if (!FromBuffer(response, &worker->echoed) ||
        worker->echoed != worker->payload) {
      return "payload mismatch: " + std::to_string(kPayloadBytes) +
             " bytes sent, " + std::to_string(worker->echoed.size()) +
             " received";
    }
    if (expected_dials_ > 0 && counters_.dials() != expected_dials_) {
      return "unexpected reconnect: " + std::to_string(counters_.dials()) +
             " native dials for " + std::to_string(expected_dials_) +
             " connections";
    }
    return "";
  }

  void Finish() {
    std::lock_guard<std::mutex> lock(mu_);
    if (--running_ == 0) stopped_.notify_all();
  }

  std::vector<std::unique_ptr<Worker>>* const workers_;
  const WallClock::duration rpc_timeout_;
  const NativeCounters& counters_;
  const int64_t expected_dials_;
  Clock::time_point start_, end_;
  std::atomic<bool> cancelled_{false};
  std::mutex mu_;
  std::condition_variable stopped_;
  size_t running_ = 0;
};

// ---- client ---------------------------------------------------------------

struct Result {
  std::vector<int> concurrency_per_connection;
  Clock::time_point start, end;  // the measured window
  double cpu_percent = 0, cpu_sample_seconds = 0;
  uint64_t completed = 0, total_completed = 0, rpc_errors = 0;
  std::vector<int64_t> dials;  // per connection
  int64_t reconnects = 0;
  double qps = 0, mean_us = 0, p50_us = 0, p99_us = 0;
  std::string error;  // empty: the run counts

  void AddError(const std::string& message) {
    if (message.empty()) return;
    if (!error.empty()) error += "\n";
    error += message;
  }
};

// Prints the result and returns the process's exit status.
int Report(const Config& config, const Result& result) {
  const bool ok = result.error.empty();
  std::printf(
      "{\"event\":\"result\",\"ok\":%s,\"connections\":%d,\"concurrency\":%d,"
      "\"concurrency_per_conn\":%s,\"payload_bytes\":%zu,"
      "\"warmup_seconds\":%g,\"duration_seconds\":%g,\"elapsed_secs\":%g,"
      "\"client_process_cpu_pct\":%.6f,\"client_cpu_sample_seconds\":%.6f,",
      ok ? "true" : "false", config.connections, config.concurrency,
      JsonArray(result.concurrency_per_connection).c_str(), kPayloadBytes,
      Seconds(config.warmup), Seconds(config.duration),
      Seconds(result.end - result.start), result.cpu_percent,
      result.cpu_sample_seconds);
  std::printf(
      "\"measurement_start\":\"%s\",\"measurement_end\":\"%s\","
      "\"completed\":%lu,\"total_completed_including_warmup_and_drain\":%lu,"
      "\"rpc_errors\":%lu,\"native_dials\":%s,\"reconnects\":%ld,"
      "\"qps\":%.1f,\"latency_mean_us\":%.3f,\"latency_p50_us\":%.3f,"
      "\"latency_p99_us\":%.3f",
      Rfc3339(ToWall(result.start)).c_str(),
      Rfc3339(ToWall(result.end)).c_str(), result.completed,
      result.total_completed, result.rpc_errors,
      JsonArray(result.dials).c_str(), result.reconnects, result.qps,
      result.mean_us, result.p50_us, result.p99_us);
  if (!ok) std::printf(",\"error\":%s", JsonString(result.error).c_str());
  std::printf("}\n");
  std::fflush(stdout);
  if (!ok) std::fprintf(stderr, "%s\n", result.error.c_str());
  return ok ? 0 : 1;
}

struct Connection {
  std::shared_ptr<grpc::Channel> channel;
  std::unique_ptr<grpc::GenericStub> stub;
};

absl::StatusOr<std::shared_ptr<grpc::Channel>> CreateChannel(
    const Config& config, const std::shared_ptr<DmeshRuntime>& runtime,
    const std::string& target, int index) {
  grpc::ChannelArguments args;
  // A separate subchannel per channel, so each opens its own connection.
  args.SetInt(GRPC_ARG_USE_LOCAL_SUBCHANNEL_POOL, 1);
  args.SetInt("dmesh.channel_bench.connection", index);
  args.SetInt(GRPC_ARG_ENABLE_RETRIES, 0);
  if (runtime == nullptr) {
    return grpc::CreateCustomChannel(config.tcp,
                                     grpc::InsecureChannelCredentials(), args);
  }
  return dpumesh::grpc::CreateDmeshChannel(
      runtime, target, grpc::InsecureChannelCredentials(), args);
}

// Opens every connection and verifies one call on each; a failure is left in
// `result`.
std::vector<Connection> Preflight(const Config& config,
                                  const std::shared_ptr<DmeshRuntime>& runtime,
                                  const std::string& target,
                                  const NativeCounters& counters,
                                  Result* result) {
  std::vector<Connection> connections;
  for (int i = 0; i < config.connections; ++i) {
    auto channel = CreateChannel(config, runtime, target, i);
    if (!channel.ok()) {
      result->AddError("channel: " + channel.status().ToString());
      break;
    }
    auto stub = std::make_unique<grpc::GenericStub>(*channel);
    const int64_t dials_before = counters.dials();
    const grpc::Status status =
        CallEcho(stub.get(), kMethod,
                 std::string(kPayloadBytes, static_cast<char>(i + 1)),
                 config.rpc_timeout);
    if (runtime != nullptr) {
      result->dials.push_back(counters.dials() - dials_before);
    }
    connections.push_back({*std::move(channel), std::move(stub)});
    if (!status.ok()) {
      ++result->rpc_errors;
      result->AddError("connection " + std::to_string(i + 1) +
                       " preflight: rpc error: " + status.error_message());
      break;
    }
  }
  return connections;
}

std::vector<int> Distribute(int total, int connections) {
  std::vector<int> shares(connections, total / connections);
  for (int i = 0; i < total % connections; ++i) ++shares[i];
  return shares;
}

double ProcessCpuSeconds() {
  struct rusage usage;
  getrusage(RUSAGE_SELF, &usage);
  return static_cast<double>(usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) +
         static_cast<double>(usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) /
             1e6;
}

// Sleeps through the measured window and samples the process's CPU over it.
void MeasureWindow(Result* result) {
  std::this_thread::sleep_until(result->start);
  const double cpu_start = ProcessCpuSeconds();
  const Clock::time_point sample_start = Clock::now();
  PrintMarker("measure_start", result->start);
  std::this_thread::sleep_until(result->end);
  const double cpu_seconds = ProcessCpuSeconds() - cpu_start;
  result->cpu_sample_seconds = Seconds(Clock::now() - sample_start);
  result->cpu_percent = 100 * cpu_seconds / result->cpu_sample_seconds;
  PrintMarker("measure_end", result->end);
}

void Summarize(const std::vector<std::unique_ptr<Worker>>& workers,
               Result* result) {
  std::vector<int64_t> latencies_ns;
  for (const auto& worker : workers) {
    result->total_completed += worker->completed;
    if (!worker->error.empty()) ++result->rpc_errors;
    result->AddError(worker->error);
    latencies_ns.insert(latencies_ns.end(), worker->latencies_ns.begin(),
                        worker->latencies_ns.end());
  }
  if (latencies_ns.empty()) {
    result->AddError("no successful RPC completions in measurement window");
    return;
  }
  std::sort(latencies_ns.begin(), latencies_ns.end());
  const double count = static_cast<double>(latencies_ns.size());
  const auto percentile_us = [&](double p) {
    const size_t rank = static_cast<size_t>(std::ceil(p * count));
    return static_cast<double>(latencies_ns[rank - 1]) / 1e3;
  };
  result->completed = latencies_ns.size();
  result->qps = count / Seconds(result->end - result->start);
  result->mean_us =
      std::accumulate(latencies_ns.begin(), latencies_ns.end(), 0.0) / count /
      1e3;
  result->p50_us = percentile_us(0.5);
  result->p99_us = percentile_us(0.99);
}

// Loads the connections over the warmup and the measured window.
void RunLoad(const Config& config, const std::vector<Connection>& connections,
             const NativeCounters& counters, Clock::time_point deadline,
             Result* result) {
  std::vector<std::unique_ptr<Worker>> workers;
  for (size_t i = 0; i < connections.size(); ++i) {
    for (int j = 0; j < result->concurrency_per_connection[i]; ++j) {
      workers.push_back(std::make_unique<Worker>(
          static_cast<int>(workers.size()), connections[i].stub.get()));
    }
  }
  Load load(&workers, config.rpc_timeout, counters,
            config.tcp.empty() ? config.connections : 0);
  result->start = Clock::now() + duration_cast<Clock::duration>(config.warmup);
  result->end = result->start + duration_cast<Clock::duration>(config.duration);
  load.Start(result->start, result->end);
  MeasureWindow(result);
  if (!load.WaitUntil(deadline)) {
    load.Cancel();
    result->AddError("workers still running at the overall deadline");
    // Calls end within -rpc-timeout once cancelled.
    if (!load.WaitUntil(Clock::now() + config.rpc_timeout +
                        std::chrono::seconds(5))) {
      // Calls still refer to the workers, so nothing here may be destroyed.
      std::_Exit(Report(config, *result));
    }
  }
  Summarize(workers, result);
}

// Closes the native channel, whose connections gRPC is dropping, and checks
// that each connection dialed once and closed cleanly.
void CloseRuntime(const Config& config, std::shared_ptr<DmeshRuntime> runtime,
                  const NativeCounters& counters, Result* result) {
  const Clock::time_point deadline = Clock::now() + std::chrono::seconds(30);
  while (counters.open() > 0 && Clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  if (counters.open() > 0) {
    result->AddError(std::to_string(counters.open()) +
                     " native closes pending");
  }
  runtime.reset();
  result->AddError(counters.errors());
  for (const int64_t dials : result->dials) {
    if (dials != 1) {
      result->AddError("expected one native dial per connection, got " +
                       std::to_string(dials));
    }
  }
  result->reconnects =
      std::max<int64_t>(0, counters.dials() - config.connections);
  if (result->reconnects > 0) {
    result->AddError("unexpected reconnect: " +
                     std::to_string(counters.dials()) + " native dials for " +
                     std::to_string(config.connections) + " connections");
  }
}

int RunClient(const Config& config, const std::string& target) {
  const Clock::time_point deadline =
      Clock::now() + duration_cast<Clock::duration>(config.timeout);
  Result result;
  result.concurrency_per_connection =
      Distribute(config.concurrency, config.connections);
  const auto counters = std::make_shared<NativeCounters>();
  auto runtime = CreateRuntime(config, counters);
  if (!runtime.ok()) {
    result.AddError("runtime: " + runtime.status().ToString());
    return Report(config, result);
  }

  std::vector<Connection> connections =
      Preflight(config, *runtime, target, *counters, &result);
  if (result.error.empty()) {
    std::fprintf(
        stderr, "PREFLIGHT_OK connections=%d concurrency=%s payload=%zuB\n",
        config.connections,
        JsonArray(result.concurrency_per_connection).c_str(), kPayloadBytes);
    RunLoad(config, connections, *counters, deadline, &result);
  }
  connections.clear();
  if (*runtime != nullptr) {
    CloseRuntime(config, *std::move(runtime), *counters, &result);
  }
  return Report(config, result);
}

// The client's target, or empty when DPUMESH_SERVICE_IP and
// DPUMESH_SERVICE_PORT do not name one.
std::string TargetFromEnvironment() {
  const char* const ip = std::getenv("DPUMESH_SERVICE_IP");
  const char* const port = std::getenv("DPUMESH_SERVICE_PORT");
  int port_number = 0;
  if (ip == nullptr || *ip == '\0' || port == nullptr ||
      !ParseInt(port, &port_number) || port_number < 1 || port_number > 65535) {
    return "";
  }
  return std::string(ip) + ":" + port;
}

}  // namespace

int main(int argc, char** argv) {
  Config config;
  const std::string flag_error = ParseFlags(argc, argv, &config);
  if (!flag_error.empty()) {
    std::fprintf(stderr, "%s\n", flag_error.c_str());
    return 2;
  }
  const std::string target = TargetFromEnvironment();
  const bool has_target = !target.empty() || !config.tcp.empty();
  if ((config.mode == "client" && !has_target) || config.connections < 1 ||
      config.connections > 4 || config.concurrency < config.connections ||
      config.warmup.count() < 0 || config.duration.count() <= 0 ||
      config.rpc_timeout.count() <= 0 || config.timeout.count() <= 0) {
    std::fprintf(
        stderr,
        "set DPUMESH_SERVICE_IP/PORT for the client, connections 1..4, "
        "concurrency >= connections, and valid durations\n");
    return 2;
  }
  if (config.mode == "server") return RunServer(config);
  if (config.mode == "client") return RunClient(config, target);
  std::fprintf(stderr, "unknown mode %s\n", config.mode.c_str());
  return 2;
}
