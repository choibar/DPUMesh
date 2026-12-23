# gRPC over DPUMesh

Each adapter carries a gRPC library's HTTP/2 bytes over DPUMesh streams at
the library's own transport hook. Generated stubs, handlers, deadlines and
metadata stay unchanged; a service opts in with a few lines and
`DPUMESH_ENABLE=1`, and runs over TCP without it.

| Language | gRPC library | Hook | Directory |
|---|---|---|---|
| Go | grpc-go | `net.Listener` / `grpc.WithContextDialer` | [go](go/README.md) |
| C++ | gRPC C++ 1.80 | EventEngine endpoint, passive listener | [cpp](cpp/README.md) |
| C# | ASP.NET Core Kestrel, Grpc.Net.Client | `IConnectionListenerFactory`, `SocketsHttpHandler.ConnectCallback` | [dotnet](dotnet/README.md) |
| Node.js | @grpc/grpc-js ≥ 1.10 | `Server.createConnectionInjector` | [node](node/README.md) |
| Java | grpc-java with grpc-netty | Netty channel, `ServerProvider` / `ManagedChannelProvider` | [java](java/README.md) |
| Python | grpcio 1.80 (patched build) | C-core EventEngine and passive listener | [python](python/README.md) |

The Go and C++ adapters drive the native API directly. The others share the
**stream C ABI** ([`cpp/include/dpumesh_stream.h`](cpp/include/dpumesh_stream.h)),
`libdpumesh_stream.so`: the C++ adapter's reactor behind a byte-stream
interface — connect, listen, write, and callbacks for data, transmit credit,
end of stream and errors. The reactor keeps the native rules (one poller per
QP, receive leases, TX_READY, serialized QP teardown), so a binding only maps
the callbacks onto its runtime's I/O object. The Node.js, Java and Python
bindings open the library through
[`cpp/include/dpumesh_stream_binding.h`](cpp/include/dpumesh_stream_binding.h).

Each adapter's directory holds its sources, tests and channel benchmark;
`testing/echo.proto` is the service the C# and Node.js tests share.

## Build

The stream library and its in-process loopback build with the C++ adapter.
They link only abseil, which comes from a gRPC 1.80.0 source tree:

```sh
make lib
cmake -S integrations/grpc/cpp -B build/grpc -G Ninja \
  -DDPUMESH_GRPC_SOURCE_DIR=/path/to/grpc-v1.80.0 -DBUILD_TESTING=ON
cmake --build build/grpc --target dpumesh_stream dpumesh_stream_loopback
```

Processes find `libdpumesh_stream.so` and `libdpumesh.so.6` on
`LD_LIBRARY_PATH` (`build/grpc`, `build/lib`). `DPUMESH_STREAM_LIBRARY` names
another build of the ABI. A binding's tests can set it to
`build/grpc/libdpumesh_stream_loopback.so`, which routes a process's streams
to its own listener, so they run real gRPC clients and servers without a
DOCA device.

`DPUMESH_REACTORS` (1–64, default 1) sets how many reactors a runtime
created without explicit options runs, the stream library's included. A
process's connections are spread across them round-robin, and a binding's
callbacks then arrive from that many threads.

A process should close its DPUMesh channel before it exits. A channel that
vanishes mid-stream stalls the DPU proxy for several seconds.

If the DPU proxy restarts, the channel's session is gone for good. The library
then ends the process with exit status 75 as soon as a poll or dial sees it,
in every binding, so a supervisor such as kubelet restarts it onto the new
proxy. `DPUMESH_EXIT_ON_LOSS=0` keeps the process; RPCs and accepts then fail
with the transport error instead.

## Online Boutique

[jukebox03/microservices-demo](https://github.com/jukebox03/microservices-demo),
branch `dpumesh`, runs every Online Boutique service over DPUMesh either
through these adapters or unmodified under the preload shim; results are in
[bench-results](../../legacy/bench-results/2026-09-29_online-boutique-e2e.md).
