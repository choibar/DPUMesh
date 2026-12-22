# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

DPUMesh offloads the host↔service-mesh-proxy hop of a Linkerd data plane onto a
BlueField-3 DPU, replacing the TCP path between the host application and the
`linkerd2-proxy` with a PCIe **DMA** transport built on NVIDIA DOCA. The host
runs the host library (`libdpumesh.so.6`); the DPU runs the proxy plus the DMA
datapath. Both DMA directions are driven by DPU-owned DPA threads: the host
runs no DPA. `#ifdef DOCA_ARCH_DPU` separates the DPU-only transport code.

Trees at the repo root ([design/CODE.md](design/CODE.md) maps every part and holds the code
conventions: read it before writing code here):
- `src/transport/` — the C DOCA transport, the **only tree that includes DOCA headers**:
  `common/` (what host and DPU share: `shared_memory.h`, `session_protocol.h`), `host/` (the host
  library's channel layer), `dpu/` (sessions, dispatcher, workers and their copies behind
  `worker_api.h`), `device/` (the two DPA kernels), `control/` (topology, identity, registration),
  `peer/` (inter-node RDMA).
  Every subdirectory is on the include path, so sources use bare `#include "x.h"`.
- `include/dpumesh/`, `src/core/`, `src/facade/` — the DOCA-free host library (`libdpumesh.so.6`,
  root `Makefile`). `src/core` sees the transport only through `src/transport/host/channel.h`.
- `integrations/grpc/` — gRPC adapters over the host library, one directory per language.
- `control/` — the control plane: `controller/` (one per cluster), `host/` (host daemon and DRA
  driver), `dpu/` (the DPU's feed clients). Run from the repository root: `python3 -m control.host.dpumeshd`.
- `apps/` — programs over `worker_api.h`, each its own meson project: `dma_bench/` (the DMA
  benchmark pair), `dmesh-router-cpp/`.
- `legacy/` — old measurements, plans and benches, kept as records. Nothing builds or uses them.
- `linkerd2-proxy/` — a git submodule (Rust), a fork whose `linkerd/doca` crate plugs the DMA path
  into Linkerd's outbound stack (cargo feature `doca`). The pointer follows the fork's `main`.
  Built and run on the DPU.

## Build & run (DOCA C program)

The DPU side builds with **meson + ninja**; DPA kernels are compiled by a separate `dpacc` pass
(`build_dpacc.sh`, from `device/meson.build`). The host library builds with the root `Makefile`.

```bash
cd src/transport && meson setup build && ninja -C build   # DPU archives, incl. the DPA kernels
make lib examples                                         # host library, from the root
cd apps/dma_bench && meson setup build && ninja -C build  # DPU: dpu/dpumesh_dpu, host: host/dpumesh_host
```

`src/transport` produces only archives (`libdmesh_dpu.a`, `peer/libdmesh_peer.a`,
`device/dpa_kernel.a`); every program that links them is rebuilt after a transport change.

`make test` runs the host-only tests: C unit tests of the host library and of the DPU side
against fakes of the SDK, the DPA kernels under Python, the control plane's tests
([tests/README.md](tests/README.md)). They need the DOCA headers but no BlueField. `make test-rust`
runs those of the proxy's DPUMesh crates. Behaviour of
the hardware (copies, wakes, teardown) is validated by running the benchmarks on the testbed.

## Build & run (Rust proxy) — and how the two builds are coupled

`linkerd/doca/build.rs` links the three archives of `src/transport/build`, whole. Consequences:

- `ninja -C src/transport/build` must have run **after any transport edit** or the proxy links
  stale archives; a missing archive fails the build with a message saying so. `cargo` rebuilds the
  crate when the archives change.
- `linkerd/doca/src/worker.rs` declares `worker_api.h` for Rust: a change to one needs the other.
- Building needs `RUSTFLAGS="--cfg tokio_unstable"`.

```bash
cd linkerd2-proxy
cargo build --release -p linkerd2-proxy    # `doca` is a DEFAULT feature
cargo build --release -p linkerd2-proxy --no-default-features  # stock proxy, no DMA
```

Always benchmark `--release` (see gotchas). The proxy reads its DOCA PCI
addresses from `LINKERD2_PROXY_DOCA_DEV_PCI_ADDR` (`03:00.1`) and
`LINKERD2_PROXY_DOCA_REP_PCI_ADDR` (`94:00.1`) — see `linkerd2-proxy/src/main.rs`.

### DMA benchmark pair — `dpumesh_host` + `dpumesh_dpu`

`apps/dma_bench`: `dpumesh_host` streams fixed-size messages through `libdpumesh` (one QP per
thread; `BENCH_MODE=sink|echo`, `BENCH_THREADS`, `BENCH_SIZE`, `BENCH_DURATION`, `BENCH_WINDOW`);
`dpumesh_dpu` (`DMESH_MODE=sink|echo`, `DMESH_BUSY_POLL`) serves the flows with one worker, counting
every forward copy and, in echo mode, sending the bytes back. Both print a per-second line and a
`*_BENCH_DONE` summary; the DPU's `recv_dma_per_sec` is the ground truth for "DMAs per second" (the
host library joins small posts into 8064-byte copies). Restart the DPU side per run.

### The two routers — no-tower baselines

Two standalone data planes serve DMA connections without any of linkerd's L7
machinery, for measuring what the proxy's stack costs on an identical
transport. Both drive the *same* C datapath (`worker_api.h`) and take the same
`DMESH_ROUTER_*` environment variables, so only the HTTP engine differs. Measured with `h2load -c1 -m100 -n20000`, h2 on
both legs, 1 core: **`dmesh-router-cpp` ~100k req/s (jemalloc + no-copy headers; ~68k before), `dmesh-router` ~31k,
DMA linkerd2-proxy ~16.6k**.

- `apps/dmesh-router-cpp/` — C++ + libnghttp2, standalone meson project that
  links the same transport archives. See `apps/dmesh-router-cpp/README.md`.
  HTTP/2 backend leg only.
- `linkerd2-proxy/dmesh-router/` — Rust + hyper, member of the proxy workspace
  (details below). HTTP/1.1 or HTTP/2 backend leg.

They cannot run at the same time (both want `03:00.1`/`94:00.1`).

### `dmesh-router` — the no-tower baseline

`linkerd2-proxy/dmesh-router/` is a second binary in the same workspace: hyper's
h2 server on the DMA client channel, hyper's client on the DMA backend channel,
routing by flow destination — no tower stack, no discovery/policy/mTLS. Same
`dmesh-doca` driver, same vendored hyper/h2, so it isolates the proxy's L7 cost
on an identical datapath. `cargo build --release -p dmesh-router`; env knobs and
the host-side run recipe are in `dmesh-router/README.md`. Unlike the proxy it has
tests (`cargo test -p dmesh-router`), which run over in-memory pipes and need no
hardware.

### Local proxy harness (`linkerd2-proxy/scripts/`)

Running the proxy outside Kubernetes needs a mock control plane; the scripts
wire it up:

- `dev-proxy-env.sh` — `source` it to export identity trust anchors/token from
  `linkerd/app/integration/src/data`, the mock svc addrs (identity `:8088`,
  destination `:8089`, policy `:8087`), outbound listener `:4140`, and the DOCA
  PCI vars.
- `run-local-mock-services.sh` — starts `mock-identity` / `mock-destination` /
  `mock-policy` (bins in `linkerd-app-integration`).
- `run-local-outbound-h2load.sh` — full end-to-end: expects a backend on
  `127.0.0.1:8086` (nginx), starts the mocks + proxy, then runs `h2load`
  against `:4140`. Override with `H2LOAD_ARGS` / `PROXY_FEATURES`; logs land in
  `target/local-outbound-h2load/`.

Mock knobs (env vars on the mock binaries) used for experiments:
- `MOCK_POLICY_REQUIRE_ID=<identity>` — inbound policy requires that mesh-TLS
  identity (exercises the fused DMA authz gate; deny-path testing).
- `MOCK_OUTBOUND_OPAQUE=1` — outbound policy serves a **bare Opaque** protocol:
  the proxy L4-forwards with **no h2 termination** (the valid way to measure
  h2-bypass; the destination-profile `opaque_protocol` hint does NOT bypass).

### Testbed & canonical run commands

Host = `192.168.100.1` (rapids4, x86); DPU = `192.168.100.2` (BF-3, where
sessions run). DOCA 3.1 both ends. The host keeps its own copy of this repo at
`~/bf-workspace` (same git history — pull + `ninja` there after changing host code).

- DPU: `DMESH_DEV_PCI=03:00.1 DMESH_REP_PCI=94:00.1 apps/dma_bench/build/dpumesh_dpu`
- Host: `DPUMESH_PCI_ADDR=94:00.1 DPUMESH_POD_IP=<ip> ~/bf-workspace/apps/dma_bench/build/dpumesh_host`

DPU DOCA devices are `03:00.0/03:00.1`; the host-side BlueField PF is
`94:00.0/94:00.1` (`94:00.2` is the SoC management interface and returns
"Resource Not Found").

## Architecture

### Threads on the DPU
One **dispatcher** thread owns the Comch endpoints and every host session, places each new flow on
a worker and moves flows between workers. Each **worker** thread is shared-nothing: its connection
slots, progress engine and DPA threads are its own. They talk through mailboxes only.

### Control path
DOCA Comch carries the session messages (`common/session_protocol.h`: HELLO, TAILS, OPEN/READY,
CLOSE/CLOSED, ...; DPU = server, host = client). OPEN carries the flow's identity (4-tuple +
workload, mode) and its memory exports.

### Data path — DMA + DPA
- **Forward (host→proxy):** the host writes bytes into its send memory and a descriptor into the
  flow's forward ring; a DPA thread (`device/forward_kernel.c`) copies them into the flow's forward
  staging, and the copy's message wakes the worker. One DPA thread serves a host session, that is one
  pod's process, with all its flows on every worker, up to 128 sessions (`dpu/forward_pod.c`): EU use
  grows with pods, not flows. The thread polls the session page (one u32 tail per flow) and visits
  only rings whose tail moved. Known limit: a copy from a host process that died blocks its thread
  for good, which stops only that process's flows.
- **Reverse (proxy→host):** one DPA thread per worker (`dpu/reverse.c`, `device/reverse_kernel.c`).
  The worker appends a ≤64 KiB batch to the thread's ring in Arm memory; the DPA copies it into the
  host window, then stores its descriptor and a new value into the flow's sync event word, which
  wakes the host. Several batches of a flow are in flight, bounded by the host's consumption cursor,
  which the DPA reads itself. Each connection slot has its own async ops queue: a copy into a host
  process that died never completes and holds back only its own flow. `DMESH_ECHO_DELAY_US` on
  `dpumesh_dpu` reproduces it (kill a host process while echoes to it are held back).

### Flow modes (`session_protocol.h`)
`DMESH_FLOW_CLIENT` — an intercepted outbound flow the proxy serves.
`DMESH_FLOW_BACKEND` — the host is a backend provider; the proxy *connects
through* this channel instead of dialing TCP. Both take the same forward and
reverse paths. The **fused DPA producer copy** (forward) completes only for
≤128 B or 128 B multiples up to 8064 B, which is why the host library chunks
forward descriptors at 8064 B.

### Standard tools over DMA (host side)
Ordinary socket programs (h2load, nginx, ...) run over the host library under
the preload façade (`LD_PRELOAD=build/lib/libdpumesh_preload.so`): a server
sets `DPUMESH_SERVICE`/`DPUMESH_PORT`, a client `DPUMESH_TARGETS`
(`examples/README.md`).

## Working notes / gotchas

- **The host runs no DPA.** A DPA process per host process would hit the
  chip-wide DPA process limit (about 28, host and DPU together) at a few dozen
  pods, so every DPA thread lives in the DPU proxy's process.
- **A context that may be destroyed has a progress engine of its own.** A completion on a context
  whose engine was armed (`doca_pe_request_notification`) queues an event that refers to the
  context's completion queue, and the event can arrive after the context is gone. An engine that
  lives on then reads freed memory and the process dies inside the SDK. So every MsgQ consumer
  (`dmesh_copy_consumer`) and every host wake word has its own engine, destroyed right after it.
- DPA device code (`device/`) uses the `doca_dpa_dev_*` API and `dpaintrin.h`, a different
  world from host DOCA code; `ninja` reruns dpacc after an edit.
- Build type matters enormously for the Rust proxy: **release vs debug is ~10×**
  on throughput; always benchmark the release proxy.
- The linkerd2-proxy fork gates DMA support behind cargo feature `doca` and
  uses `tikv-jemallocator` on `aarch64` (a local patch — upstream only enables
  jemalloc on x86_64, worth ~16% on the DPU).
