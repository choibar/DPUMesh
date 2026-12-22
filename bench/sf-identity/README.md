# Pod identity by dedicated host SF

Each Pod that uses DPUMesh gets a host SF of its own through a Kubernetes DRA ResourceClaim. The DPU
serves every host SF on its own control endpoint and names the Pod of a session by the SF the session
arrives on. The cluster controller signs which Pod has which SF, from the scheduler's allocation
(`function=<node>,<vhca>,<pod-uid>,<pod-name>,<service>`). Nothing the Pod sends names it, and no
daemon on the host vouches for it.

| Component | Where | Role |
|---|---|---|
| `control/controller/dpumesh_controller.py --functions` | cluster | signs the `function=` records from the ResourceClaims of `function.dpumesh.io`, with the topology |
| `control/dpu/feed_fetcher.py` | DPU | fetches the signed feeds from the controller over mTLS |
| the proxy with `DMESH_FUNCTIONS=host-sf` | DPU | one control endpoint per host SF |
| `control/host/dra` (`dpumesh-dra`) | host | offers the SFs, waits for the DPU before a Pod starts, and gives the container its SF's uverbs node, `DPUMESH_DEV` and read-only mounts of the runtime |
| `scripts/create_sf.sh -R` | DPU | creates the SFs, without RoCE |

When a Pod ends, the driver offers its SF again only after the DPU has confirmed the release, and the
DPU never binds a released SF to the same Pod again. A reused SF therefore never carries the identity
of its previous Pod.

How a request is authorized is in [`design/LINKERD.md`](../../design/LINKERD.md). The checks of
2026-12-02 are in
[`legacy/bench-results`](../../legacy/bench-results/2026-12-02_sf-identity.md).

| File | Runs on | Does |
|---|---|---|
| `setup-pki.sh`, `build-image.sh` | host | keys and certificates (`~/sf-identity-kit`), the Pods' base image |
| `cluster.yaml` | cluster | namespaces, ServiceAccounts, roles and device classes |
| `run-host.sh` | host | the controller and the DRA driver |
| `run-dpu.sh` | DPU | the feed fetcher, the mock control plane and the proxy |
| `pods.py` | host | prints the server and client Pods |

## Run

The defaults are those of jet2 and its DPU.

1. DPU: `sudo scripts/create_sf.sh -p 1 -s <n> -o 100 -R`. The host PF needs `PF_TOTAL_SF` and
   `PF_SF_BAR_SIZE` in firmware. Create the SFs first: proxy and driver read the pool once.
2. Host:

   ```sh
   make lib examples
   (cd integrations/grpc/go && go build -o ../../../build/bin/channel-bench ./cmd/channel-bench)
   (cd control/host/dra && go build -o ~/sf-identity-kit/dpumesh-dra .)
   bench/sf-identity/setup-pki.sh
   bench/sf-identity/build-image.sh
   kubectl apply -f bench/sf-identity/cluster.yaml
   bench/sf-identity/run-host.sh
   ```

3. DPU: build with `bench/build-dpu.sh`. Copy `~/sf-identity-kit` there without `controller-keys`,
   `feed-keys`, `pki/ca.key` and `pki/controller.key`, then
   `sudo KIT=<kit> bench/sf-identity/run-dpu.sh`.
4. Host: `pods.py server | kubectl apply -f -`, then
   `pods.py client <server ip>:50051 | kubectl apply -f -`. Use gRPC: the proxy refuses the
   `hello_dpumesh` client while no backend flow to its server is open.

Pods run with `CAP_IPC_LOCK` as their only capability. `pods.py --restricted` drops that one too and
runs as a normal user; the node's containerd must then grant unlimited locked memory
(`LimitMEMLOCK=infinity` in a systemd drop-in).

`pods.py --channel` with `MODE=agent` on the DPU takes the other way to an identity: the Pod uses the
PF, and the host agent (`control/host/dpumeshd.py`) vouches for it.
