# gRPC between two nodes over RDMA

A client Pod on one host calls a server Pod on another. Both DPUs terminate HTTP/2 and apply policy:

```
client Pod ── DMA ── proxy on DPU 1 ── RDMA ── proxy on DPU 2 ── DMA ── server Pod
```

Pod identities, the signed topology and the IPsec between the DPUs are real. The Linkerd control plane
is the mock one of the proxy repository. How the inter-node path works is in
[`src/transport/peer/README.md`](../../src/transport/peer/README.md).

| File | Runs on | Does |
|---|---|---|
| `../build-dpu.sh` | both DPUs | builds transport, proxy and mocks (DOCA 3.5) |
| `run-dpu.sh` | both DPUs | the mocks, then `deploy/scripts/run-proxy.sh`, in the foreground |
| `pods.py` | cluster admin | prints the client and server Pods and their Services |
| `measure.py` | cluster admin | one measurement of the deployed fixture |
| `fence_stats.py` | anywhere | summarizes the proxy's optional RDMA batch statistics |

## Before the DPUs start

- **Topology.** `control/controller/dpumesh_controller.py` signs the nodes, Pods and Services, and each DPU has
  its feeds. For node-H2 it also needs `--node-pools-file`, one row per pair of nodes:
  `source,destination,workers,revision[,bidirectional]`, for example `jet2,jet1,16,1`. A change of
  direction or worker count needs a higher revision. With more than one worker, a
  one-way pair also needs `--call-graph-file`, with a
  `<namespace>/<client Service>,<namespace>/<server Service>` row per call.
- **Pod registration.** Either host SFs ([`bench/sf-identity`](../sf-identity/README.md), the default)
  or, with `DMESH_FUNCTIONS=''` on the DPU, the PF with `python3 -m control.host.dpumeshd` on each host. `pods.py`
  makes Pods for the second one.
- **IPsec.** One `dpumesh_crypto_owner` per NIC ([`deploy/scripts/`](../../deploy/scripts/README.md#more-than-one-node)).
  Never start a second one on the same NIC.

## `run-dpu.sh`

| Setting | Default | Meaning |
|---|---|---|
| `DPUMESH_NODE_NAME` | required | Kubernetes node name of this DPU's host |
| `DPUMESH_PEER_RDMA_DEVICE`, `DPUMESH_PEER_GID_INDEX` | required | verbs device and its RoCE v2 GID |
| `DPUMESH_PEER_POOL` | one connection per Pod pair | `node-h2`: the Pods of two nodes share a connection per worker |
| `DMESH_NUM_WORKERS`, `PROXY_CPUS` | 1, 4 | workers, the same number on both DPUs, and a CPU for each |
| `DPUMESH_TOPOLOGY_FILE`, `DPUMESH_CONTROLLER_KEY_DIR` | `/etc/dpumesh/...` | the signed topology and the keys that verify it |
| `DPUMESH_NODE_KEY` | `/etc/dpumesh/node-static.key` | this node's private key |
| `DPUMESH_PEER_CRYPTO` | `unix:/run/dpumesh-runtime/crypto.sock` | the crypto owner's socket |
| `DPUMESH_LOCAL_*` | `192.168.100.2:4791`, `/etc/dpumesh/local-tls/` | address and certificates of the control connection from this DPU's host |
| `DMESH_ROUTES` | unset | a routing file for the mock control plane, to call a Service address instead of a Pod |
| `DPU_PCI`, `REP_PCI` | `03:00.0`, `0b:00.0` | the DPU's function and the host's |

Without node-H2, a worker connects one Pod pair at a time to each peer node, and the next pair waits until
that one closes. Use node-H2 when several Pods call another node.

With node-H2, `/ready` on port 17191 answers 503 until every connection to every peer is up. Start the
Pods after both DPUs answer 200. The proxy log then has one `PINNED_CONTROL_READY` per peer and one
`RDMA_BOOTSTRAP_READY` per peer and worker, and creating more Pods adds none.

## Measuring

```sh
python3 bench/peer-e2e/pods.py --client-node jet2 --server-node jet1 \
    --image <image> --host-pci 0b:00.0 | kubectl apply -f -
python3 bench/peer-e2e/measure.py --source-dpu <Pod> --destination-dpu <Pod> \
    --workers 1 --concurrency-per-worker 512 --out <new directory>
```

`measure.py` checks the connections first, then runs `channel-bench` with a connection per worker for 30 s.
CPU and HTTP responses of both DPUs cover seconds 5–25 of it, P50 and P99 all 30 s. It fails on a client
error, a restarted proxy or worker, another worker count, or a proxy that counted no HTTP response.

To see that one shared connection carries calls of different Pods at the same time, use the
[overlap probe](../../integrations/grpc/go/cmd/channel-bench/README.md#deterministic-mux-overlap-probe).

### RDMA batch statistics

`DPUMESH_DPA_FENCE_STATS_MS=1000` on both DPUs makes the DPA report, per connection and second, how many
of its RDMA batches are not finished yet: a `WRITE_IMM_FENCE_STATS` line in the proxy log. It adds work,
so measure throughput without it.

```sh
python3 bench/peer-e2e/fence_stats.py <proxy log of DPU 1> <proxy log of DPU 2>
```

`avg` is that number right after each batch is posted, averaged over batches, not over time; near 1 means
that hardly any batch waits for an older one. `full_stalls` counts the times all 32 places were taken.
The percentiles are ranges of the histogram.

The runs of November 2026 are in
[`legacy/bench-results`](../../legacy/bench-results/2026-11-20_native-rdma-e2e.md).
