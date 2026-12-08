# Pod identity by dedicated host SF

Each Pod that uses DPUMesh gets one host SF of the DPU's PF through a
Kubernetes DRA ResourceClaim. The DPU serves every host SF on its own Comch
control endpoint (`DMESH_FUNCTIONS`) and names the Pod of a session by the SF
the session arrives on: the cluster controller turns the scheduler's
allocation into a signed `function=<node>,<vhca>,<pod-uid>,<pod-name>,<service>`
record, and nothing the Pod sends names it. No host-side daemon vouches for a
Pod.

HTTP requests use the original Service destination for outbound policy and
routing/load balancing. Inbound authorization, request filters and local rate
limits then use the **selected Pod's namespace/name and endpoint port**, before
the Host backend receives the request. A Service-wide lookup of an arbitrary
replica does not authorize other replicas. Each request and retry carries its
own source identity/policy context; shared endpoint/H2 transports do not retain
the first caller's authorization. Unknown destinations are refused, while
destinations outside the mesh have no inbound role. For peer flows, the
destination DPU enforces the selected Pod's inbound role. Non-HTTP connections
keep the existing connection authorization gate.
`DMESH_INBOUND_WORKLOADS` overrides are keyed by the selected endpoint IP for
HTTP requests, rather than by the original Service VIP.

On the per-node branch, managed local and remote requests retain the verified
Service VIP/UID binding and enforce inbound policy at the destination adapter,
after outbound policy and replica selection. That adapter queries the actual
Pod workload and endpoint port; shared node H2 transports never authorize a
second RPC with the first caller's policy. The per-node transport remains
experimental.

| Component | Where | Role |
|---|---|---|
| `controller/dpumesh_controller.py --functions` | cluster | `function=` records from ResourceClaims of `function.dpumesh.io`, signed with the topology |
| `dpu/feed_fetcher.py` | DPU | fetches the signed feeds from the controller over node mTLS |
| proxy, `DMESH_FUNCTIONS=host-sf` | DPU | one control endpoint per host SF; registers its sessions from the binding |
| `node/dra` (`dpumesh-dra`) | node | publishes the SFs (`sf-<vhca>`); prepare waits for the DPU (`FUNCTION_READY`); unprepare releases (`FUNCTION_RELEASE`) and offers the SF again only after the DPU confirms; CDI gives the container the SF's uverbs node, `DPUMESH_DEV` and read-only runtime mounts |
| `scripts/create_sf.sh -R` | DPU | the SF pool, without RoCE |

An SF the DPU releases is never bound to its previous Pod again, so a reused SF
never carries that Pod's identity, however late the topology that rebinds it
arrives.

## Run (jet2 + its DPU)

1. DPU: `sudo scripts/create_sf.sh -p 1 -s <n> -o 100 -R` (host PF1 needs
   `PF_TOTAL_SF`/`PF_SF_BAR_SIZE` in firmware). The pool is fixed before the
   proxy and the driver start: both read it once.
   Node: for non-root Pods (`pods.py --restricted`) the container runtime
   grants an unlimited memlock, e.g.
   `/etc/systemd/system/containerd.service.d/50-dpumesh-memlock.conf` with
   `[Service] LimitMEMLOCK=infinity`, then restart containerd; otherwise the
   Pods keep `CAP_IPC_LOCK` and run as root inside the container.
2. Host: `make lib examples`, build `channel-bench`
   (`integrations/grpc/go`, output `build/bin/channel-bench`) and the driver
   (`cd node/dra && go build -o ~/sf-identity-kit/dpumesh-dra .`),
   `bench/sf-identity/setup-pki.sh`, `bench/sf-identity/build-image.sh`,
   `kubectl apply -f bench/sf-identity/cluster.yaml`, then
   `bench/sf-identity/run-host.sh` (controller + driver).
3. Copy `~/sf-identity-kit` (without `controller-keys`, `feed-keys`, `pki/ca.key`,
   `pki/controller.key`) to the DPU; build the transport, proxy and mocks; then
   `sudo KIT=... bench/sf-identity/run-dpu.sh`.
4. `pods.py server | kubectl apply -f -`, then
   `pods.py client <server-ip>:50051 | kubectl apply -f -`.

## Results, 2026-12-02 (jet2, DOCA 3.5, k8s 1.34.11)

| Check | Result |
|---|---|
| Comch + DMA echo over a host SF (dma_bench, 8 KiB, 5 s) | 27,743 msg/s, 1.82 Gbps, 0 failed (PF: 27,564) |
| Same over an SF with RoCE off | 27,778 msg/s, 0 failed |
| Server and client Pods, no privilege, no host path, `CAP_IPC_LOCK` only | each got one SF (305, 306) by DRA; the DPU registered each session as its Pod (namespace, Pod, ServiceAccount, Pod IP, Service from the binding) |
| gRPC (channel-bench, 8 concurrent, 5 s) | 16,575 RPCs, 0 errors (functional run; the proxy logged at debug) |
| Pod deleted | the driver released the SF; it returned to the ResourceSlice only after the DPU confirmed; the next Pods got the SFs again |
| Client container opens the server's SF | refused: only its own uverbs node exists (`DOCA_ERROR_NOT_FOUND`) |
| Pod serves at another Pod's address | refused by the DPU (`permission denied`) |
| Pod claims another Pod's IP (`DPUMESH_POD_IP`) | the DPU stamped its registered IP (10.244.0.24); the proxy saw that address |
| Container as non-root (uid 1002) with `IPC_LOCK` added, containerd memlock 8 MiB | fails: the process has no effective capability (CapEff 0) and the Comch client does not start (`DOCA_ERROR_INITIALIZATION`) |
| `--restricted` Pods (namespace enforces Pod Security restricted: uid 1002, no capability, RuntimeDefault seccomp), containerd `LimitMEMLOCK=infinity` | both registered by their SF; gRPC 17,233 RPCs in 5 s, 0 errors |
| Host-agent path, `--channel --restricted` Pods (`dpumesh.io/channel` from `dpumeshd --native-channels --pci-addr 0b:00.1 --library-mount ...`, `MODE=agent` on the DPU) | the device plugin alone gave the PF's uverbs node, `DPUMESH_PCI_ADDR`, the registration socket and read-only runtime mounts (no volume in the Pod spec); dpumeshd sealed both Pods; gRPC 16,112 RPCs in 5 s, 0 errors |

Online Boutique (2026-12-02, `mesh-bench/overhead/run_dpucp.py D2-l7` with
`OB_SF=1`, results `mesh-bench/results/sf-identity-ob-20261202`): 26 pods,
the 25 DPUMesh pods each got one of 32 host SFs by DRA and the DPU registered
all 25 sessions by their SF; real Linkerd control plane (certificate, outbound
routes and per-request inbound authorization in use); proxy W=15 with
`DMESH_DPA_MUX=64`; node knobs left as they were (functional run).

| Load | Achieved | p50 / p99 | Failed |
|---|---|---|---|
| one request at a time | 55 req/s | 20.6 / 35.4 ms | 0 |
| 250 req/s | 248 req/s | 16.2 / 25.9 ms | 0 |
| 500 req/s | 500 req/s | 14.6 / 24.0 ms | 0 |

The proxy log shows 8 `DPA mux ... forward ring stopped, error 1` lines at the
end of the 500 req/s point; no request failed.

The native `hello_dpumesh` example (L4, no HTTP) was refused by the proxy
(`dmesh DMA backend gone`): no backend flow to the server was open when it
connected. The gRPC client (channel-bench) works.
