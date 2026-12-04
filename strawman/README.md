# Strawman configurations

These configurations move a mesh proxy onto the DPU step by step, from Linkerd
as is to DPUMesh, so the cost and gain of each step can be measured separately.
In every configuration the proxy runs on the BlueField-3's Arm cores. The
configurations differ in the proxy itself and in how a host pod's connection
reaches it.

| Configuration | Proxy on the DPU | Host ↔ DPU | Code |
|---|---|---|---|
| Linkerd as is, per-node | Linkerd release v2.366.0 (= edge-26.8.4), one proxy for the node | TCP/IP, one VF per pod | release source + [`tcp-path/`](tcp-path) |
| Linkerd as is, per-pod | the same binary, one proxy per meshed pod, mTLS between proxies | TCP/IP, one VF per pod | release source + [`tcp-path/`](tcp-path) |
| Optimized proxy | DPUMesh's proxy with a TCP entrance | TCP/IP, one VF per pod | [`optimized-proxy/`](optimized-proxy) + [`tcp-path/`](tcp-path) |
| Optimized transport (DPUMesh) | DPUMesh's proxy | DMA | this repository |
| Linkerd as is over DMA, per-node / per-pod | Linkerd release v2.366.0 with DPUMesh's DMA transport | DMA | [`linkerd-dma/`](linkerd-dma) |

- `optimized-proxy/`: two patches for `linkerd2-proxy` at this branch's
  submodule commit (6f808e2b), adding the TCP entrance.
- `linkerd-dma/`: one patch for Linkerd release v2.366.0 after DPUMesh's
  `linkerd/doca` and `linkerd/dmesh-routing` crates are copied in. It adds the
  DMA acceptor and connector.
- `tcp-path/`: shell scripts (run as root) that set up the host ↔ DPU TCP path
  on the host and on the DPU.

## Optimized proxy: the TCP entrance

DPUMesh's proxy accepts host connections on a TCP listener instead of as DMA
flows, and serves them the same way it serves DMA connections:

- The host routes a pod's connections to the DPU, and the DPU redirects them to
  the listener (`tcp-path/`). Each connection keeps its original destination
  (`SO_ORIGINAL_DST`), just as a connection intercepted by a sidecar does.
- The acceptor places each connection on a worker using the DMA dispatcher's
  rule (`src/transport/dpu/dispatcher.c`, `placement.c`):
  1. A (source workload, destination) pair never doubles up on one worker while
     another worker holds fewer of that pair's connections.
  2. Among the workers left, the connection goes to the one whose connections
     retire the fewest instructions per second.
  3. Ties go to the worker with the fewest connections.
- The worker serves the connection through the same path as a DMA connection:
  fused inbound authorization plus the outbound stack
  (`linkerd/app/src/dmesh.rs`, `linkerd/app/src/dmesh_tcp.rs`). Backends are
  dialed over TCP.
- When the entrance is set, the proxy opens no DOCA device.

| Variable | Meaning |
|---|---|
| `DMESH_TCP_LISTEN=<ip>:<port>` | The entrance's address (`tcp-path/net.sh` redirects to `:4140`). Unset: DMA only. |
| `DMESH_TCP_WORKLOAD` | The source identity every TCP connection presents to authorization, i.e. the value a DMA flow carries as its pod's workload. Unset: unauthenticated. |
| `DMESH_NUM_WORKERS` | Number of workers. Each worker is a pinned thread `dmesh-shard-<i>` with its own current-thread runtime. |
| `DMESH_TCP_STEAL=1` | Runs one work-stealing runtime of `DMESH_NUM_WORKERS` threads instead of pinned workers. |

Build on the DPU, from the repository root:

```bash
git -C linkerd2-proxy am "$PWD"/strawman/optimized-proxy/*.patch
ninja -C src/transport/build
cd linkerd2-proxy
RUSTFLAGS="--cfg tokio_unstable -C target-cpu=native" \
  cargo rustc --release -p linkerd2-proxy --bin linkerd2-proxy -- -C lto=thin -C codegen-units=16
```

## Linkerd as is over DMA

This is Linkerd release v2.366.0 with its stacks unchanged. Only the transport
between the host and the proxy is DMA.

- `linkerd/app/src/dmesh.rs` consumes each DMA worker's driver events:
  - A CLIENT flow (a connection the pod's application opened) becomes a target
    that carries the flow's original destination and a `DmeshIo`. The
    unchanged outbound stack serves it: protocol detection, discovery, routing,
    load balancing and mTLS.
  - A BACKEND flow (a host server's end of a connection) is published for the
    connector.
  - Unlike DPUMesh's proxy, it does no authorization at the acceptor, keeps no
    per-flow statistics and does no connection migration.
- `linkerd/app/core/src/dmesh_connect.rs` (`DmeshOrTcp`) wraps the proxy's TCP
  connector. `DMESH_DMA_CONNECT` selects which side uses DMA:
  - `outbound` (per-node): outbound connections to DPUMesh servers use DMA;
    connections to every other address use TCP.
  - `inbound` (per-pod): the inbound side reaches its pod's application over
    DMA only, and a target that is not a DMA server is refused. The outbound
    side keeps TCP, so a call goes from the client pod's proxy over a TCP hop
    inside the DPU (mTLS) to the server pod's proxy.
  - Unset or `none`: no DMA connections.
- `linkerd2-proxy/src/main.rs` opens the DOCA device and starts
  `DMESH_NUM_WORKERS` DMA workers behind one dispatcher. Their drivers run as
  tasks of Linkerd's runtime (`LINKERD2_PROXY_CORES` threads).
  - `DMESH_NETNS=/run/netns/<name>` moves the proxy into that network namespace
    once DOCA is open (`dmesh_doca::enter_netns`). The device has to be opened
    in the namespace that holds the eswitch; the listeners and connections then
    live in the namespace used by the TCP configurations.

| Variable | Meaning |
|---|---|
| `LINKERD2_PROXY_DOCA_DEV_PCI_ADDR`, `LINKERD2_PROXY_DOCA_REP_PCI_ADDR` | The DOCA device and the host PF's representor. |
| `DMESH_NUM_WORKERS` | Number of DMA workers: 1 per proxy for per-pod. |
| `LINKERD2_PROXY_DOCA_SERVER_NAME` | The Comch server name when there is one worker (default `DPUMesh0`). With more workers the names are `DPUMesh0`..`n-1`. For per-pod, each proxy has its own name, which the pod's host library names in `DPUMESH_SERVER`. |
| `DMESH_DMA_CONNECT` | `outbound` (per-node), `inbound` (per-pod), or `none`. |
| `DMESH_NETNS` | The network namespace to enter after DOCA initialization. |
| `DMESH_DPA_MUX`, `DMESH_BUSY_POLL` | Same as DPUMesh's proxy. `DMESH_BUSY_POLL=0` selects the event-driven driver loop. |

Build on the DPU, from the repository root. The Linkerd tree must sit at the
repository root, because `linkerd/doca/build.rs` links
`../../../src/transport/build`.

```bash
git -C linkerd2-proxy fetch https://github.com/linkerd/linkerd2-proxy tag release/v2.366.0   # if the tag is missing
git -C linkerd2-proxy worktree add ../linkerd2-proxy-asis release/v2.366.0
cp -r linkerd2-proxy/linkerd/doca linkerd2-proxy/linkerd/dmesh-routing linkerd2-proxy-asis/linkerd/
git -C linkerd2-proxy-asis apply "$PWD"/strawman/linkerd-dma/*.patch
ninja -C src/transport/build
cd linkerd2-proxy-asis
RUSTFLAGS="-A deprecated --cfg tokio_unstable" cargo build --release -p linkerd2-proxy --features doca
```

The build uses v2.366.0's release profile (fat LTO), as Linkerd builds its
releases. cargo adds the two crates to `Cargo.lock` and fetches any crate the
lock file does not hold yet.

## Linkerd as is

Build the same tree without `--features doca`:

```bash
RUSTFLAGS="-A deprecated --cfg tokio_unstable" cargo build --release -p linkerd2-proxy
```

This is Linkerd v2.366.0 as released, with no DMA code.

- **Per-node:** one proxy, with its outbound listener on the port that
  `tcp-path/net.sh` redirects to (`:4140`).
- **Per-pod:** one proxy per meshed pod with `LINKERD2_PROXY_CORES=1`. The
  DPU's iptables do what proxy-init does in a pod:
  - A client pod's connections, matched by source IP, go to that pod's proxy's
    outbound port.
  - A connection a proxy opens to a meshed pod's IP goes to that pod's proxy's
    inbound port.

The scripts that start the per-pod proxies and issue their identities belong
to the measurement harness, not to this directory.

## TCP path (`tcp-path/`)

Each meshed pod gets its own SR-IOV VF of the host's BlueField PF1, in the
pod's network namespace. The NIC's switch connects the VF to an SF of the DPU
that sits in its own network namespace (`strawman`), where the proxy runs.

```
host                       NIC switch                              DPU, netns "strawman"
client pod --own VF------> VF vport -> SF -----------------------> SF -- REDIRECT :4140 --> proxy
server pod <-own VF------- SF -> VF (dst MAC = the VF's MAC) <---- SF <------------------------ proxy
```

The switch rules are `tc flower skip_sw` rules on the representors, so they run
in hardware only. The representors' software path is not used, because it
carries nothing while the physical port has no link. On the host, only the
pod's own TCP/IP stack and the VF driver are involved; the host kernel does no
forwarding.

| Script | Where | What it does |
|---|---|---|
| `net.sh` | DPU | `up`: moves the SF into the namespace (`10.201.0.2/24`), adds routes to pods and Services through the host, redirects connections to the backend ClusterIPs (`SVC_NET`) to `:4140`, and adds the PF1 ↔ SF rules. `vf add <pod ip> <vf mac> <vfnum>`: adds a pod's VF ↔ SF rules plus its /32 route and static neighbour. Also `irq pin`, `rfs on/off`, `status`, `down`. |
| `host-vf.sh` | host | `create <n>` VFs. `attach <ns> <pod> <vf> <services file>`: moves the VF into the pod, puts the pod IP on it, adds the DPU address on-link with a static neighbour (`SF_MAC`) and /32 routes to the backend ClusterIPs through the DPU. `ready`: marks the VF so the pod's app may start. Also `counters`, `list`, `remove`. |
| `host-net.sh` | host | The path through the host kernel over PF1 (cni0 → policy route → PF1), with kube-proxy skipped for the backend ClusterIPs so the proxy sees the ClusterIP as the original destination. When VFs are used it stays up as a check: a connection that misses its VF shows up in its counters (`status`). |

The services file has one line per backend Service: `<ClusterIP> <workload>`.
Each Service has one replica, so skipping kube-proxy does not change the
endpoint.

Interface names and addresses are environment variables whose defaults are
the testbed's values (see each script's header).

Order of setup:

1. DPU: `net.sh up`.
2. Host: `host-net.sh up <services>`, then `host-vf.sh create <n>`.
3. For each pod:
   1. Host: `host-vf.sh attach <ns> <pod> <vf> <services>`.
   2. DPU: `net.sh vf add <pod ip> <vf mac> <vfnum>`.
   3. Host: `host-vf.sh ready <ns> <pod> <vf>`.

   The pod's application must not open a connection before `ready`. Give the
   pod an init container that waits for the VF's alias `dmesh-ready`.
4. DPU: start the proxy with `ip netns exec strawman <proxy>`.

Teardown: `net.sh down` on the DPU; `host-vf.sh remove` and `host-net.sh down`
on the host.
