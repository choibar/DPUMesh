# Native Host–Host RDMA fixture

This fixture keeps DPUMesh's native Comch session/flow dispatcher and Linkerd
`DMESH_SHARDED=1` execution path. It adds the jukebox peer transport beneath
Linkerd's connector. Each worker keeps its own current-thread Tokio runtime. With `DMESH_SHARDED=1`,
tracing subscribers and datapath metrics default to private scope; the fixture
explicitly selects shared scope. See the proxy README for scope configuration.

The path is:

```
Host gRPC -> native DMA -> source Linkerd L7 -> peer RDMA
          -> destination Linkerd L7 -> native DMA -> Host gRPC server
```

The private peer DPA ABI is separate from the native Host DMA ABI. The native
and peer threads share the node DPA runtime; SDK object creation/destruction
uses its SDK mutex, while each worker owns its progress engines and QPs.

The current Pod-pair data codec is `dmesh4/1`: a four-byte type/namespace/slot/
length header with no stream generation. Control protocol v3 and the matched
ARM/DPA ABI are required on both peers; legacy formats are rejected. A handle
is reused only after reader/custody/NIC fences and bilateral READY/RELEASE/ACK.
See [the pair wire/lifecycle contract](../../design/DMESH4.md). The optional
node-H2 mode is described below.

## Stage B node-H2 fixture

Build ARM and DPA together. Configure the controller with `--node-pools-file`
and explicit rows such as `jet2,jet1,1,1` (source, destination, workers, pool
revision). Every configured unordered node pair must occur exactly once,
including peers without Pods. These records are included in the signed topology.
Direction/worker changes require a newer pool revision. Worker counts must
match on both nodes; there is no minimum/remap of workers.

Run both DPUs with `DPUMESH_PEER_POOL=node-h2`, `DMESH_NUM_WORKERS=1`, and
`DPUMESH_NODE_POOL_FIXTURE=1`. The latter enables **development fixture policy**
and a probe listener on DPU loopback port 17270. The Stage C source Host/VIP
and per-request Linkerd policy path below runs with this flag disabled. With no receiving
adapter, incoming streams are refused.

Before starting application Pods, verify `/ready` is 503 with a required peer
absent, then 200 on both nodes after `PINNED_CONTROL_READY`, bilateral IPsec,
`RDMA_BOOTSTRAP_READY` and H2 SETTINGS/ACK. Only one live control TCP connection
and one QP/H2 lane per peer are required. Pod creation must not recreate them.

Start the native Host `channel-bench` server with `DPUMESH_NODE_POOL_FIXTURE=1`
to record `NODE_POOL_HOST_ACCEPT`, `NODE_POOL_HOST_READ`, and
`NODE_POOL_HOST_RPC_READ`. On the source DPU, run:

```sh
python3 bench/peer-e2e/node_pool_probe.py --peer jet1 \
  --source-uid SOURCE_POD_UID --destination-uid SERVER_POD_UID --port 50051
```

The probe verifies a 64B gRPC echo and its success trailers. Its loopback command
does not carry D2D data: H2 bytes use inline-IPsec WRITE_WITH_IMM+DPA, and the
destination dynamically creates its worker-local native Host DMA backend.
The probe injects the source RPC on the DPU; it does not validate the source
Host DMA/Linkerd policy path. Stop both runtimes and experiment helpers after
testing. Hardware evidence is kept separately from memory-carrier unit tests.

## Stage C Host/VIP and request policy

Use node-H2 mode with `DPUMESH_NODE_POOL_FIXTURE=0`. The normal DMA acceptor
installs the receiving request adapter on its worker. Source requests carry
their verified registration and original destination through outbound policy,
discovery and replica selection. The connector validates that selection against
the signed Service UID, endpoint Pod UID and port before opening a stream on
the already prewarmed H2. A missing lane or managed topology mismatch fails;
there is no managed TCP fallback or request-triggered D2D handshake.

The controller emits signed Pod names and Service UIDs. Its node-pool mode
advertises endpoints only for one IPv4/TCP port with equal Service/endpoint
port, matching EndpointSlice Service owner UID, namespace, Pod UID/IP/node.
Unsupported Service VIPs remain managed but have no admissible endpoint.

Each receiving RPC reconstructs source IP/ServiceAccount identity and uses
the signed destination Pod name/namespace to discover its actual Linkerd
inbound HTTP policy. Policy stores start denied; method/path/header checks,
filters and local rate limits run before Host backend creation. A controller
stream ending or policy update retires affected RPCs. Cached Host H2 backends
retain only the destination registration, and apply no first-caller identity.

For a development VIP test, `DMESH_ROUTES` may point to the existing validated
routing manifest consumed by mock policy/destination services; `run-dpu.sh`
then unsets the incompatible direct-endpoint `MOCK_POLICY_ECHO_TARGET` setting.
Manifest selections are still checked against signed Kubernetes authority.
Use the native Host `channel-bench` client with `DPUMESH_SERVICE_IP` set to the
Service VIP and `DPUMESH_SERVICE_PORT` to its port. This exercises source Host
DMA and real Linkerd policy code with fixture control-plane responses.
Initial coverage is one worker and HTTP/2; no large-layout performance claim
follows from this test. Stop all experiment helpers and restore controller
selection after testing.

## Stage D worker and peer expansion

Node-H2 accepts 1..16 workers. For 16, use `DMESH_NUM_WORKERS=16`, 16 distinct
CPUs in `PROXY_CPUS`, `DPUMESH_PEER_POOL=node-h2`, and
`DPUMESH_NODE_POOL_FIXTURE=0`. Each `(Wi, peer node)` has exactly one QP/H2;
all lanes share one pinned control session and one bilateral IPsec association
per node pair. Readiness requires every required peer's every worker lane.

Use controller `--node-pools-file` rows such as `jet2,jet1,16,1` and
`--call-graph-file` rows such as
`dpumesh-native-peer/native-peer-client,dpumesh-native-peer/native-peer-server`.
The graph is an operator-declared complete graph of Service selector groups.
All placed matching Pods, including unready and rolling replicas, participate
in the node-direction check. Unsupported selectorless groups, mixed worker
counts, and opposite-direction candidates reject publication of the whole
new generation. No Services/Pods yet means empty placement sets and still
allows request-independent prewarm. A Service DAG does not by itself ensure
valid node-pair directions. Multi-worker node mode requires the graph input.

Admission is bounded at 128 live RPCs per worker, 64 per peer, and 16 per
source/destination Pod. Permits survive body/IO retirement. The 32-backend
worker cache and 2MiB body limit remain in force. These quotas isolate
admission; they do not claim measured bandwidth fairness.

`make test` runs 3-node signed-authority/pinned-TLS fixtures at W=1/4/16,
including delayed peer bootstrap, worker mismatch, affinity and Pod-independent
QP resource counts. Their NIC and crypto completions are fake; distinguish
them from hardware evidence. On hardware, count one `PINNED_CONTROL_READY`
per peer and one `RDMA_BOOTSTRAP_READY`/`native node-H2 READY` per worker/peer,
then verify those counts remain unchanged across Pod-pair growth.

The 2026-11-20 hardware run used two DPUs, W=16 and two caller x two destination
Pods. Four native Host/VIP probes completed
35,753 RPCs without errors or reconnects. Every Pod exercised all 16 workers;
each destination Host recorded 16 Accepts/first Reads, while each DPU retained
16 QPs/H2 connections and one control session. See the local artifact
[`report.txt`](../../bench-results/native-node-pool-d-20261120/report.txt).
The cross-pair client processes started together, but connection setup skew
made their one-second measurement windows disjoint. These receipts establish
shared worker/H2 reuse, not simultaneous in-flight multiplexing of distinct
Pod RPCs. That requires a synchronized test with stream lifetime evidence.

A separate W=1 hardware probe on 2026-11-20 supplies that evidence. Both DPUs
used `DMESH_NUM_WORKERS=1` and `PROXY_CPUS=4`, with two caller Pods and two
destination Pods. A destination Host held RPC A after receiving its request;
RPC B completed before A was released. Reversing the waiting/responding roles
also passed. The same worker 0 / lane slot 0 / instance 2 recorded
`open 1, open 3, response 3, response 1`, then
`open 5, open 7, response 7, response 5`. All four unique 64-byte echoes and
destination response identities matched, with zero errors/reconnects.
QP/H2/control counts remained one per DPU; each destination recorded one
Host Accept/first Read and two RPC reads. See the
[probe instructions](../../integrations/grpc/go/cmd/channel-bench/README.md#deterministic-mux-overlap-probe)
and local [MUX report](../../bench-results/native-node-pool-mux-20261120/report.txt).
This proves concurrent in-flight RPC multiplexing and response demultiplexing;
it does not measure bulk DATA interleaving, bandwidth fairness or sustained load.
After starting the DPUs, wait for both Hosts' device-plugin channel health to
recover before creating application Pods: feed retry backoff can outlast DPU
prewarm, otherwise kubelet may reject admission with `no healthy devices`.

Host observation requires the current `channel-bench` binary and Host-only
`DPUMESH_NODE_POOL_FIXTURE=1`; keep the DPU fixture disabled. Multi-peer physical
RSS/fairness and sustained fault/rekey measurements remain separate work.

## Build and run

Build on a DOCA 3.5 ARM DPU with `bash bench/peer-e2e/build-dpu.sh`. The script
builds the native transport, DPA app, Linkerd executable and development L7
control-plane services. Use an isolated checkout; it does not deploy anything.

`run-dpu.sh` runs the DPU side in the foreground. Required inputs include:

| Setting | Meaning |
| --- | --- |
| `DPUMESH_NODE_NAME` | Paired Host's Kubernetes node name |
| `DPUMESH_PEER_RDMA_DEVICE`, `DPUMESH_PEER_GID_INDEX` | Fabric verbs device/GID |
| `DMESH_NUM_WORKERS`, `PROXY_CPUS` | Worker count and distinct allowed ARM CPUs |
| `DPUMESH_TOPOLOGY_FILE`, `DPUMESH_CONTROLLER_KEY_DIR` | Signed Kubernetes topology and verification keys |
| `DPUMESH_NODE_KEY` | Node's private authentication key |
| `DPUMESH_PEER_CRYPTO` | Existing inline-IPsec owner socket (`unix:...`) |
| `DPUMESH_LOCAL_*` | Paired-Host mutual TLS control address and certificates |

The peer data path is always WRITE_WITH_IMM+DPA. Setting
`DPUMESH_PEER_RDMA_DEVICE` enables it; without a fabric device setting, the
runtime remains local-only. The former transport, offload and Sync-wait
selectors have been removed. SEND, WRITE+Sync and ARM-only IMM sources and
their tests are archived in `src/transport/peer/legacy`, outside the build.
Native Host DMA remains independent and follows the upstream ABI 6 / session
protocol 10, including the DPU-owned reverse DPA thread and sync-event wake.
The optional registration extension uses message IDs 24/25, preserving upstream
SHUTDOWN=22 and TAILS=23. Rebuild the Host library and applications as well as
ARM, DPA and the proxy together
when updating the private peer ABI. Bootstrap still uses one protected 64-byte
SEND per lane; steady-state DATA and credits use WRITE_WITH_IMM.

The D2D resource budget is defined in
`src/transport/peer/peer_config.h`: `PEER_RDMA_CLUSTER_NODES=4`
(including this node), `PEER_RDMA_MAX_WORKERS=16`, and
`PEER_RDMA_QPS_PER_PEER=1`. ARM and DPA lane tables, pending-work lane lists,
QPN hashes and CQ requests derive from these values. Change the shared header
and rebuild both ARM and DPA, then relink the proxy; these are compile-time
budgets, not environment variables. H2D DMA capacity is independent.

For 16 workers, run with `DMESH_NUM_WORKERS=16` and 16
distinct CPUs in `PROXY_CPUS`. Each worker creates one RDMA processing DPA
thread, with a separate SDK yield helper on the same EU. The default
`DMESH_PEER_FIRST_EU=32` maps processing workers 0..15 to EUs 32..47. Each
worker reserves three QP slots, for at most 48 local QPs across three peers;
QPs are created on demand. The requested per-worker DPA CQ size is 2,048 for WRITE_WITH_IMM.
The SDK may round allocations further.

**This is a resource/admission limit on the current Pod-pair transport.**
It allows only one Pod-pair lane per peer node per worker, counting inbound,
outbound, retiring and quarantined slots. A second Pod pair to the same peer
is rejected until the old slot is fully retired; it is not multiplexed onto
the existing QP. Multiple streams of an admitted Pod pair still reuse that
pair's channel. The opt-in node-H2 mode above shares node lanes across Pod
pairs and uses node-scoped IPsec. See the [peer transport guide](../../src/transport/peer/README.md)
for the Host/VIP request path and worker mapping.

The script enables `DMESH_PEER_REGISTRATION=1`, `DMESH_SHARDED=1`, and
`DMESH_FUNCTIONS=host-sf` by default. Host-SF Pods need DRA ResourceClaims,
the node DRA driver, and `--functions` on the controller; see
[`bench/sf-identity`](../sf-identity/README.md) for provisioning. An explicit
`DMESH_FUNCTIONS=''` disables the SF endpoints for the legacy host-agent
fixture (`pods.py` below). A comma-separated vhca list selects specific SFs.
The script keeps
worker-private tracing by default and uses `warn,linkerd=info,hickory=error` unless explicitly
overridden. Host partial-tail batching is the native 500us default.
Do not start a second crypto owner on a NIC already owned by one.

The fixture uses the target repository's **development** policy, identity and
destination services. These are not a production Linkerd control plane.
Kubernetes identity verification, topology signatures and peer IPsec remain
real. Production routing supplies resolved remote Pod endpoints through the
normal Linkerd discovery path. The fixture dials the server Pod IP directly;
it does not treat a ClusterIP as a remote Pod or replace Service discovery.

## Dynamic Kubernetes registration

Run the migrated `node.dpumeshd` with `--native-channels`. Its device plugin
exposes `dpumesh.io/channel`, mounts a per-allocation registration socket and
sets `DPUMESH_REGISTRATION_SOCKET` in the application container. A Pod must
request and limit exactly one channel, disable its ServiceAccount token mount,
and belong to its declared `DPUMESH_SERVICE_NAME` Service.

The native Host library asks the agent to seal the DPU's fresh challenge. The
agent checks kernel PID/cgroup evidence, the Kubernetes Pod/container/Service
view and kubelet allocation before sealing it over the paired-Host TLS session.
The agent briefly waits for kubelet to publish a new container ID; the DPU
keeps a valid assertion pending until the signed Pod update arrives, within
the original 15-second HELLO deadline. Neither wait grants access early.
Payload continues over native DMA, not through this socket. The library holds
the socket for the session lifetime.

HTTP/2 transport pools retain the verified source registration even if the
endpoint stack is built before its signed topology arrives. A later RDMA
reconnect therefore uses the same source Pod identity. Pool keys include the
worker, endpoint and registration generation; two Pods cannot reuse each
other's authenticated connection. Known or withdrawn remote endpoints never
fall back to TCP. Unclassified endpoints retain the ordinary connector's TCP
behavior until topology identifies them; external TCP routing is preserved.

Pod deletion, a changed UID/container, loss of authoritative Kubernetes watch,
or control-session loss revokes registration. DPU dispatch and peer connections
reject further work. A slot is reusable only after native flows and peer
QP/DMA references have retired; an elapsed timeout does not grant reuse.

`pods.py` prints a client/server Pod and Service fixture. It requires the native
Host library, `channel-bench` and agent staged on both Hosts. It uses privileged
Pods to expose the DOCA device in this development testbed.

## Measurements

`measure.py` measures an already-deployed fixture. It requires successful gRPC
preflight, pins Host work to `HOST_CPUS`, and defaults total concurrency to
`256 * workers`. Set `--concurrency-per-worker 512` for `512 * workers`
concurrent closed-loop RPCs, distributed evenly over `workers` connections.
For a 30-second run, worker CPU and Linkerd HTTP response
throughput use the same central 5–25-second interval. Client P50/P99 cover the
full 30 seconds and are reported separately. The script rejects changed worker
counts, restarts, missing L7 counters and client errors.

### WRITE batch fence occupancy

Rebuild ARM and DPA together, then set `DPUMESH_DPA_FENCE_STATS_MS=1000` in
both DPU runtime environments. The default is `0` (disabled). This applies to the WRITE_WITH_IMM+DPA path.
The ARM worker requests a serialized, immutable DPA snapshot once per interval
per active lane and prints `WRITE_IMM_FENCE_STATS`; REMOVE prints the last
partial interval. Snapshot/reset completes before its control acknowledgement.
This opt-in measurement adds control traffic and ARM log output; use a separate
run with diagnostics disabled for uninstrumented throughput numbers.

`avg` is the number of unretired batch fences immediately after each batch
commit, averaged over batch submissions. It includes the newly committed
batch and is **not a time-weighted mean**. A value near 1 means almost no older
batch is waiting at submission. `max` is the interval high-water mark;
`current` is the depth at snapshot time. `full_stalls` counts admission visits
blocked by all 32 fences being occupied, not requests dropped or milliseconds
stalled. The histogram covers depths 1, 2–4, 5–8, 9–16 and 17–32. Sampling is
independent of the number of DATA requests merged into one physical WRITE.

Run the existing fixture with one connection and concurrency 512:

```sh
python3 bench/peer-e2e/measure.py \
  --source-dpu SOURCE_POD --destination-dpu DESTINATION_POD \
  --workers 1 --concurrency-per-worker 512 --out RUN_DIR
kubectl logs -n dpumesh-system SOURCE_POD -c runtime > RUN_DIR/source-runtime.log
kubectl logs -n dpumesh-system DESTINATION_POD -c runtime > RUN_DIR/destination-runtime.log
python3 bench/peer-e2e/fence_stats.py RUN_DIR/source-runtime.log RUN_DIR/destination-runtime.log
```

The summary weights interval means by their sample counts and reports
P50/P95/P99 **bucket ranges**, rather than inventing exact percentiles. Optional
`--start-unix-ns` / `--end-unix-ns` filters keep only complete snapshot intervals
inside the measurement window. The DPA statistics are stored in each `wim_lane`, including its 256B fence
ring. The live lane layout excludes Sync Event fields. A frozen shared
snapshot adds 64B per transport context, and ARM keeps a report timestamp per QP.

The local test coverage is described in `Makefile`, `tests/peer_authority_test.c`
and `tests/peer_connection_test.c`. Hardware results must come from the native
fixture; prior jukebox benchmark numbers are not native migration results.

In the default Pod-pair mode, native peer TX writes H2 bytes directly into a worker-owned arena and lends
each sealed chunk to the existing borrowed-payload carrier. There is no separate
2 MiB TX staging allocation per peer connection or staging-to-carrier DATA copy.
The arena is allocated lazily (1024 x 64 KiB per worker); chunks reserve 64 bytes
of headroom and expose 65,472 body bytes. The peer driver prefetches at most eight
writable chunks per connection. Writable reservations and unacknowledged bytes share
the 2 MiB connection admission budget, and NIC holds retain chunks independently of
ACKs and connection teardown. The arena outlives the transport's MR registrations.
RX still uses its copied adapter; QP TX rings remain for control/copied frames.
The historical hardware measurements below predate this TX change.

Hardware migration validation and the first 1/2/4/8-worker sweep are recorded
in `bench-results/native-rdma-migration-20261030/report.txt` (local artifacts).
The native release build retains `target-cpu=native`; absolute RPS and atomic
helper sample shares are not directly interchangeable with prior jukebox runs.

With `DMESH_SHARDED=1`, `DPUMESH_L7_TRACE_SCOPE=private` (the default) creates a
fresh tracing registry, EnvFilter and reload layer per worker. Use
`DPUMESH_L7_TRACE_SCOPE=shared` to select the original global subscriber for a
same-binary A/B. Restart both DPU runtimes when changing scope. Non-sharded
mode defaults to `shared`; explicitly selecting `private` requires sharded mode.
The former `worker` setting is rejected.
The outer dmesh span is constructed under its worker's dispatcher before the
thread starts, and the thread keeps that dispatcher through runtime teardown.

The single admin log-level endpoint updates each independent worker filter;
its handle list is used only during startup/admin changes, not span callbacks.
The global subscriber remains the fallback for main/admin/control threads.
Tokio-console diagnostics use shared scope. Optional admin log streaming across
private worker subscribers is not covered by this benchmark; use shared scope
when relying on the global log stream.

Native tracing ownership A/B artifacts are in
`bench-results/native-rdma-tracing-ab-20261105/`.
The same-binary closed-loop rerun with concurrency 512 per worker is in
`bench-results/native-rdma-tracing-ab-c512-20261105/`, including the c256
comparison and the crypto owner's SA-ID exhaustion/recovery record.
