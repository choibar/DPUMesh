# Code guide

How the code is written, and where each part lives.

## Conventions

- **One definition.** A constant, structure or helper is defined once, in the
  lowest layer that needs it, and every other place includes it. A value that
  crosses the host/DPU boundary lives in `src/transport/common/`.
- **Names say what the thing is.** Whole words, no private abbreviations
  (`connection`, not `c`; `received_bytes`, not `rxb`). Short names are for loop
  indexes and for terms this document defines. A unit is part of the name
  (`timeout_ms`, `length_bytes` where it is not obvious). A boolean reads as a
  statement (`is_closed`, `has_credit`). A function name starts with its verb.
- **One word per concept**, everywhere:

  | Word | Meaning |
  |---|---|
  | channel | a process's one session with the DPU |
  | QP (`dmesh_qp_t`) | an application's connection on a channel |
  | flow | the transport side of a QP: one slot of the session (1–32) |
  | forward | host → DPU |
  | reverse | DPU → host |
  | staging | the DPU memory a forward or reverse copy passes through |
  | window | the host memory reverse copies land in |
  | worker | one Arm thread of the DPU proxy, with its own DOCA objects |

- **Functions do one thing** and return early on failure. Cleanup is in one
  place, in reverse order of setup.
- **Comments say why**: a hardware rule, an ordering, an invariant. They
  describe the present code, never how it used to be.
- **No unused code.** No parameter, field, branch or environment variable that
  nothing reads, and no wrapper that only forwards.
- **Files follow responsibilities**, not size. A header sits next to its source;
  a function used in one file is `static`.

Formatting is mechanical: `clang-format` (`.clang-format`; C++ adapters use
`integrations/grpc/.clang-format`), `gofmt`, `rustfmt`, `black -l 100`.

## Where each part lives

A request from one Pod to another on the same node, and the code it passes:

```
application ── integrations/grpc/<language>        gRPC adapter
     │         or src/facade/dmesh_preload.c       plain sockets
     ▼
include/dpumesh/dmesh.h                            the host API
src/core/                                          channels, QPs, send and receive
src/transport/host/                                the session with the DPU (DOCA)
     ┆  host memory laid out by src/transport/common/shared_memory.h
     ▼
src/transport/device/forward_kernel.c              DPA: copies host → DPU
src/transport/dpu/                                 Arm: sessions, workers, copies
src/transport/control/                             Arm: which Pod this is, what it may reach
     ▼  src/transport/dpu/worker_api.h
linkerd2-proxy/linkerd/doca/                       flows as Rust byte streams
linkerd2-proxy/linkerd/app/src/dmesh.rs            serves them; policy; routing
     ▼  and back:
src/transport/device/reverse_kernel.c              DPA: copies DPU → host, wakes the flow
```

### Host API

| File | Does |
|---|---|
| `include/dpumesh/dmesh.h` | the public API (ABI 6); [API.md](API.md) explains it |
| `src/core/dmesh_core.c` | channels, QPs, readiness fds, accept queue |
| `src/core/send_stream.c` | the send memory: each QP's reservations, and what the DPU has copied |
| `src/core/flow.c` | the channel's flows: ids, opening and closing, sends in flight, received batches the application holds |
| `src/core/service_resolve.c` | target name → service address |
| `src/facade/dmesh_preload.c` | the POSIX socket shim (`LD_PRELOAD`) |

### gRPC integrations

One directory per language under `integrations/grpc/`. Go speaks to the host API
itself; Java, .NET, Node and Python go through the C++ stream library
(`cpp/include/dpumesh_stream.h`). [GRPC.md](GRPC.md) explains the design, each
directory's `README.md` how to build and use it.

### Host ↔ DPU

[HOST.md](HOST.md) explains the host's side, [DPA_THREADS.md](DPA_THREADS.md) the threads that copy.

| Where | Does |
|---|---|
| `src/transport/common/shared_memory.h` | the host memory both sides read and write |
| `src/transport/common/session_protocol.h` | the messages of a session |
| `src/transport/host/channel.c` | host end: session, flows, rings, windows, wakes |
| `src/transport/host/comch_client.c`, `registration_client.c` | host end of the message channel; the Pod's sealed identity from the host daemon |
| `src/transport/dpu/worker_api.h` | what the proxy and the DMA benchmark (`bench/dma`) call |
| `src/transport/dpu/session.c` | DPU end of the message channel; one session per host process |
| `src/transport/dpu/dispatcher.c` | the one thread that owns the sessions, places each new flow on a worker and opens and closes it there |
| `src/transport/dpu/placement.c`, `flow_balance.c` | which worker a flow goes to; when it moves |
| `src/transport/dpu/worker.c` | a worker's connection slots, from open to free |
| `src/transport/dpu/forward.c`, `forward_pod.c` | copies host → DPU: a flow's receive state and the copy messages, and the DPA threads, one per Pod |
| `src/transport/dpu/reverse.c` | copies DPU → host, with one DPA thread per worker |
| `src/transport/device/` | the DPA kernels of the two directions; `dpu/dpa_abi.h` is what they share with the Arm |

### Control plane

[LINKERD.md](LINKERD.md) explains how the proxy uses Linkerd's control plane.

| Where | Does |
|---|---|
| `control/controller/dpumesh_controller.py` | cluster: signs the topology (nodes, Pods, services, functions) from the Kubernetes API |
| `control/controller/certificates.py` | cluster: issues the certificates of hosts and DPUs against their Kubernetes tokens |
| `control/certificate_client.py` | host, DPU: gets that certificate from the controller and renews it |
| `control/host/dpumeshd.py` | host daemon: gives Pods their channel, names the Pod behind a session, relays the feeds |
| `control/host/dra/` | Kubernetes DRA driver: one host SF per Pod |
| `control/dpu/feed_fetcher.py`, `control/dpu/feed_receiver.py` | DPU: gets the signed feeds from the controller, or through the host daemon |
| `control/dpu/prepare_keys.py` | DPU: makes the node key once, and the proxy's key for Linkerd at every start |
| `src/transport/control/peer_topology.c`, `peer_identity.c` | DPU: reads the signed topology; checks a sealed identity |
| `src/transport/control/peer_authority.c` | DPU: which Pod a session is, and what it may open |
| `src/transport/control/local_registration_protocol.h` | the records between host daemon, host library and DPU |
| `src/transport/control/local_control_session.c` | DPU: registrations from the host daemon and the DRA driver, over mTLS |
| `linkerd2-proxy/linkerd/app/src/dmesh/` | proxy: Linkerd's inbound authorization for each request of a flow |

`src/transport/peer/` carries flows between nodes over RDMA.
