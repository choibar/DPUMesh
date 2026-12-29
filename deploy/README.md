# Deploying DPUMesh

## The administrator of the cluster

You need Kubernetes 1.34 or later with Linkerd, and hosts with a BlueField-3. On one of the hosts:

```sh
cp deploy/cluster.conf.example deploy/cluster.conf     # fill in the hosts and their DPUs
deploy/install.sh
```

The script prints a checklist first. If anything is missing, it stops there and has changed nothing. Then it
builds and installs everything, which takes about half an hour the first time. If it fails on the way, run it
again.

| | |
|---|---|
| `deploy/install.sh --check` | the checklist only |
| `deploy/install.sh` | also after a change of `cluster.conf` or an update of this repository |
| `deploy/install.sh --remove` | takes it away again, and the DPUs out of the cluster. Container images stay, and on a DPU the network rules of Kubernetes until it restarts |

- **Updates.** A new proxy does not start by itself, because the applications connected to it restart with
  it. The script prints the command for each DPU; run them one after another.
- **Adding a host** is one more line in `cluster.conf`. Deleting a line takes nothing away: only `--remove`
  does, for all hosts in the file.
- **After a DPU restarts,** delete the Pod `dpumesh-driver` of its host.
- **Keys** are in the Secret `dpumesh-keys` in the namespace `dpumesh`. Who can read it can pretend to be any
  Pod.

### The checklist

What to do about a line without `[ok]`. The fields are those of the host's line in `cluster.conf`.

| Line | If it is missing |
|---|---|
| **This machine** | |
| docker, helm, kubectl, make, gcc, git | Install them. Your account must be allowed to use docker: try `docker info`. |
| DOCA | Install NVIDIA's DOCA-Host. `pkg-config --exists doca-comch` must succeed. |
| kubeadm | Install the version of the cluster. |
| **Cluster** | |
| made with kubeadm | Nothing helps: the DPUs join with `kubeadm join`. |
| you administer it | Set `KUBECONFIG` to an administrator's. |
| Kubernetes 1.34 or later | Upgrade the cluster. Dynamic resource allocation is on by default since 1.34. |
| Linkerd in the namespace … | Install Linkerd, or correct `LINKERD_NAMESPACE`. |
| no other DPUMesh | Remove the other one. If it is yours, set `NAMESPACE` to where it is. |
| **cluster.conf** | |
| 1 to 4 hosts | Only hosts whose Pods use DPUMesh need a line. For more than 4, change `PEER_RDMA_CLUSTER_NODES` in `src/transport/peer/peer_config.h` and this check. |
| SFS is 1 to 64 | As many Pods of a host can use DPUMesh at a time. |
| WORKERS is 1 to 16 | The threads of a proxy, each on an Arm core. |
| **Each host** | |
| is a node of the cluster | Write the first field as `kubectl get nodes` does. |
| ssh with a key, and sudo | `ssh-copy-id <address>`. The account must be allowed to use sudo. The same for a DPU. |
| x86-64, with containerd | Nothing helps: other hosts are not supported. |
| DOCA of the same version as here | Install one DOCA release on all hosts and DPUs. A DPU gets it with its BFB image. |
| has the PF … | Write the third field as `lspci -D` does, with `0000:` in front. |
| no SFs of others on that PF | Take the BlueField's other PF. Or, if nobody uses those SFs, delete them on the DPU with `mlxdevm port del`. |
| reaches its DPU at 192.168.100.2 | Start `rshim` on the host and give its `tmfifo_net0` the address 192.168.100.1/30. |
| PF_TOTAL_SF, PF_SF_BAR_SIZE | `sudo mlxconfig -d <PF> set PF_TOTAL_SF=64 PF_SF_BAR_SIZE=10` on the host, then power-cycle it. [More from NVIDIA](https://docs.nvidia.com/doca/sdk/BlueField+Scalable+Function+User+Guide). |
| **Each DPU** | |
| is the DPU of … | The fourth field is the DPU of another host. |
| has the address … | Give the fifth field to an SF of the DPU, such as `enp3s0f0s0`, in `/etc/netplan`. |
| reaches the DPUs at … | With several hosts: put the DPUs' addresses into one network, or route between them. |
| containerd, and kubelet … | Start containerd. Without internet, install the cluster's version of kubelet and kubeadm. |
| is in no other cluster, and reaches … | `sudo kubeadm reset` on the DPU takes it out of the other cluster. The DPU must resolve the API server's name and reach its port. |
| **Where the proxy is built**, the first DPU | |
| cargo, meson, ninja | [rustup](https://rustup.rs) for the account of the fourth field, and `sudo apt install meson ninja-build`. |

## The developer of an application

**Program.** A gRPC program uses the adapter of [its language](../integrations/grpc/README.md); others can
run [unchanged](../examples/README.md#posix-preload), if they speak HTTP/2.

**Image.** Nothing of DPUMesh goes into it. It needs glibc 2.38 or later, as in `ubuntu:24.04`.

**Pod.** Besides what it has anyway:

```yaml
metadata:
  labels: {linkerd.io/control-plane-ns: linkerd}
  annotations: {config.linkerd.io/skip-inbound-ports: "<port>"}    # of a server
spec:
  resourceClaims: [{name: sf, resourceClaimTemplateName: sf}]
  containers:
  - name: app
    resources: {claims: [{name: sf}]}
    securityContext: {capabilities: {add: [IPC_LOCK]}}    # it locks the memory the DPU reads and writes
    env:
    - {name: DPUMESH_ENABLE, value: "1"}
    - {name: DPUMESH_PORT, value: "<port>"}               # of a server
    - {name: LD_LIBRARY_PATH, value: "/opt/dpumesh/lib:/opt/mellanox/doca/lib/x86_64-linux-gnu"}
```

and once in each namespace:

```yaml
apiVersion: resource.k8s.io/v1
kind: ResourceClaimTemplate
metadata: {name: sf}
spec: {spec: {devices: {requests: [{name: sf, exactly: {deviceClassName: sf.dpumesh.io}}]}}}
```

The Pod gets a device of its own, an SF, and with it the libraries. When the DPU's proxy stops, the programs
connected to it exit, so leave `restartPolicy` at `Always`.
