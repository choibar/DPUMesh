# C++ gRPC

The EventEngine adapter carries standard gRPC HTTP/2 bytes over native QPs.
Generated messages, stubs, handlers and RPC deadlines stay unchanged.

```cpp
auto runtime = dpumesh::grpc::DmeshRuntime::Create(
    dpumesh::grpc::MakeNativeDmeshApiOps());
auto channel = dpumesh::grpc::CreateDmeshChannel(
    *runtime, "hello-dpumesh:50051", grpc::InsecureChannelCredentials());
```

Check each returned status before using the value. The complete
[client](../../../examples/grpc/hello_grpc_client.cc) and
[server](../../../examples/grpc/hello_grpc_server.cc) show bootstrap,
error handling and an ordinary generated service. The channel target is a
`<host>:<port>` [service target](../../../design/API.md#naming); the server
serves `DPUMESH_PORT` on the Pod IP (or its `DPUMESH_SERVICE` target) and
attaches its gRPC passive listener to the runtime.

On migration PREPARE, the reactor opens a spare native flow and acknowledges it
only after the DPU's transport READY. The runtime reserves it for the next dial
of the original service, including a dial on another reactor. The client owns
the HTTP/2 handshake; the byte-stream adapter injects no protocol bytes. The old
flow continues serving its RPCs. Failed preparation leaves it untouched, and
unused spares expire after 10 seconds or close with the runtime.

## Layout

| Path | Contents |
|---|---|
| `src/dmesh_api_ops` | the native API as an interface, which the tests replace |
| `src/dmesh_runtime`, `src/dmesh_reactor`, `src/spare_flows` | a process's channel, its reactor threads and the flows opened for a migration |
| `src/dmesh_endpoint`, `src/client_event_engine.h` | the gRPC endpoint over one connection, and the EventEngine whose `Connect()` opens one; grpcio builds both too |
| `src/dmesh_grpc_runtime` | `CreateDmeshChannel()` and `AttachDmeshGrpcServer()` |
| `src/dmesh_stream*`, `include/` | the stream C ABI, and what its C++ bindings share |
| `testing/` | the in-memory native API and the helpers that tests, benchmark and loopback share |
| `tests/`, `bench/` | CTest programs, the device smoke test and the channel benchmark |

## Build

Build the native library, then configure against the exact gRPC source tree:

```sh
make lib
cmake -S integrations/grpc/cpp -B build/grpc \
  -DDPUMESH_GRPC_SOURCE_DIR=/path/to/grpc-v1.80.0 \
  -DBUILD_TESTING=ON
cmake --build build/grpc --parallel 2
ctest --test-dir build/grpc --output-on-failure
```

Run these commands from the repository root. CTest runs over an in-memory
native API and opens no device.

## Channel benchmark

`dpumesh_channel_bench` is the C++ peer of the Go
[channel-bench](../go/cmd/channel-bench/README.md): the same wire, flags and
JSON result, so either one can be the client or the server. It runs over the
adapter with the normal DPUMesh environment, or over kernel TCP with
`-tcp host:port`. `-reactors` sets the runtime's reactor count (default:
`DPUMESH_REACTORS`, else 1);
`-start-file` is not supported. Over TCP `native_dials` stays empty, because
gRPC C++ exposes no dial count.

```sh
build/grpc/dpumesh_channel_bench -mode server
build/grpc/dpumesh_channel_bench -mode client -connections 4 -concurrency 64
```

## Stream C ABI

The runtime and its reactors need no gRPC: each reactor thread waits on the fds
of the QPs it owns, the first one also on the channel's to accept, and reports
each connection's events to a `ConnectionSink`, which is either the gRPC
endpoint or a stream binding. The same build produces `libdpumesh_stream.so`,
the [stream C ABI](include/dpumesh_stream.h) that adapters for other runtimes
use, and `libdpumesh_stream_loopback.so`, the same ABI over an in-process
loopback for their tests. Both export only `dms_*`.

`dpumesh_stream_test` covers the ABI over a scripted native API and
`dpumesh_stream_loopback_test` a 1 MiB echo through the loopback, with the
receive credit held and resumed. `dpumesh_stream_smoke` is the device test, run
by hand: `server` echoes the streams routed to the process's target, and
`client <target> <count> <size>` checks every echoed byte and prints the
round-trip times.
[Configuration](../../../design/HOST.md#configuration) applies to both processes.
See [gRPC ownership](../../../design/GRPC.md).
