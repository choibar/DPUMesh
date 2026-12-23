# DPUMesh

A service mesh data plane whose proxy runs on a BlueField-3 DPU. Applications on the
host talk to it through a library over PCIe DMA instead of TCP.

[design/CODE.md](design/CODE.md) follows a request through the code and says what each
file does; it also holds the code conventions.

| Directory | Runs on | Contents |
|---|---|---|
| `include/`, `src/core/`, `src/facade/` | host | The host library `libdpumesh`: the public API, channels, QPs and flows, and the shim that carries plain sockets. No DOCA here. |
| `integrations/grpc/` | host | gRPC over the host library: C++, Go, Java, .NET, Node, Python. |
| `src/transport/` | host, DPU | The transport between host and DPU, and the only C code that uses DOCA. `common/`: what both sides share. `host/`: the host library's end. `dpu/`: the DPU's end. `device/`: the DPA kernels. `control/`: who a Pod is and what it may reach. `peer/`: flows between nodes. |
| `linkerd2-proxy/` | DPU | The proxy: a fork of linkerd2-proxy (git submodule) whose `linkerd/doca` crate links the archives that `src/transport` builds. |
| `control/` | cluster, host, DPU | The control plane's own programs. `controller/`: signs the topology and the service targets, one per cluster. `host/`: the host's daemon, and `dra/`, the driver that gives each Pod a function of its own. `dpu/`: receives the signed feeds. |
| `deploy/` | cluster, host, DPU | [What the administrator does](deploy/README.md) before Pods can use DPUMesh, and the scripts for it. |
| `examples/` | host | One working example per API. |
| `tests/` | any | [`make test`](tests/README.md); needs no device. |
| `bench/` | host, DPU | Benchmarks, from the DMA path alone to gRPC between nodes: [which one measures what](bench/README.md). |
| `design/` | | [CODE.md](design/CODE.md), [API.md](design/API.md), [HOST.md](design/HOST.md) (host library), [GRPC.md](design/GRPC.md), [DPA_THREADS.md](design/DPA_THREADS.md) (the copies), [LINKERD.md](design/LINKERD.md) (control plane) |
| `measurement/` | | Measurements: data, figures, reports, scripts. |
| `legacy/` | | Old measurements, plans and benches, kept as records. Nothing uses them. |

## Build

```sh
make lib examples                                          # host library
cd src/transport && meson setup build && ninja -C build    # DPU: transport
# DPU: proxy, after the transport
cd linkerd2-proxy && RUSTFLAGS="--cfg tokio_unstable" cargo build --release -p linkerd2-proxy
```

`.env.example` lists the settings.
