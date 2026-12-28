# Deploying DPUMesh

What the administrator of a cluster sets up before Pods can use DPUMesh. Every step is done by hand:
there is no image, chart or service unit yet. The programs run in the foreground, so after a reboot
start them again.

| Runs on | Program | Started by |
|---|---|---|
| one machine of the cluster | the controller: signs which Pod is where and has which host SF | `run-controller.sh` |
| every host | the DRA driver: gives each Pod a host SF | `run-dra-driver.sh` |
| every DPU | the feed client and the proxy | `run-proxy.sh` |
| every DPU, with more than one node | the crypto owner: installs the IPsec keys in the NIC | [below](#more-than-one-node) |

Scripts are named after what they do: `build-*` compiles, `create-*` makes something once, `run-*` starts a
program that keeps running.

An SF is a light PCI function of the BlueField. Each Pod gets one, and the DPU knows a Pod by it.

## Steps

**1. Firmware, once per host.** The host's PF must be allowed SFs: `PF_TOTAL_SF`, at least as many as
Pods, and `PF_SF_BAR_SIZE` (`mlxconfig`; NVIDIA's
[SF guide](https://docs.nvidia.com/doca/sdk/bluefield-scalable-function-user-guide/index.html) has the
values). Reboot the host afterwards.

**2. SFs, after every start of the DPU.** On the DPU, 32 SFs on PF 1:

```sh
sudo deploy/create-sfs.sh -p 1 -s 32 -o 100 -R
```

Proxy and driver read the SFs once, when they start. Create them first.

**3. Build.** On the DPU: `deploy/build-proxy.sh`. It needs the Rust version of
`linkerd2-proxy/rust-toolchain.toml` and, for the crates, the internet. It links with fat LTO and one codegen unit, the fastest proxy, which took
25 minutes with `BUILD_JOBS=16` (2 unless set). On the host:

```sh
make lib examples
(cd control/host/dra && go build -o ../../../build/bin/dpumesh-dra .)
deploy/build-pod-image.sh      # a base image for Pods, with the host's RDMA libraries
```

**4. Keys, on the host.**

```sh
NODE=<node> deploy/create-keys.sh      # writes ~/dpumesh-kit
```

It serves one node, with a CA that lasts 30 days. Copy the directory to the DPU without
`controller-keys`, `feed-keys`, `pki/ca.key` and `pki/controller.key`.

**5. Cluster objects.** Accounts, roles and the DeviceClass `sf.dpumesh.io`. The names are fixed: a
cluster holds one DPUMesh, and a host one driver, since its kubelet keeps one driver per name.

```sh
kubectl apply -f deploy/cluster.yaml
```

**6. Controller and driver.** Both make themselves a token that lasts 24 hours.

```sh
deploy/run-controller.sh
NODE=<node> PARENT=<PF, 0000:0b:00.1> deploy/run-dra-driver.sh
```

`LISTEN` is the controller's address (192.168.100.1, the host as its own DPU sees it), `DPU` the DPU's
(192.168.100.2:4791).

**7. Proxy, on the DPU.** `run-proxy.sh`, as root, with its settings in the environment:

| Setting | Meaning |
|---|---|
| `DPUMESH_NODE_NAME` | the Kubernetes name of this DPU's host |
| `LINKERD2_PROXY_DOCA_DEV_PCI_ADDR`, `LINKERD2_PROXY_DOCA_REP_PCI_ADDR` | the PF as the DPU sees it (`03:00.1`) and as the host does (`0b:00.1`) |
| `CONTROLLER` | `https://<LISTEN>:18443` |
| `KIT` | the copied keys; installed in `ETC` (`/etc/dpumesh`). Needed the first time only |
| `DMESH_NUM_WORKERS`, `PROXY_CPUS` | the proxy's workers (1) and the CPUs it may use (all) |
| `LINKERD2_PROXY_*` | the connection to Linkerd, below |

The proxy is one more client of the cluster's Linkerd control plane, with a ServiceAccount of its own.
What a sidecar gets from the injector is set by hand:

| `LINKERD2_PROXY_` | Value |
|---|---|
| `IDENTITY_LOCAL_NAME` | `<account>.<namespace>.serviceaccount.identity.linkerd.cluster.local` |
| `IDENTITY_DIR` | a directory with a private key (`key.p8`) and a request for that name (`csr.der`), below |
| `IDENTITY_TOKEN_FILE` | a token of the account: `kubectl create token --audience identity.l5d.io` |
| `IDENTITY_TRUST_ANCHORS` | the text of `ca-bundle.crt` in the ConfigMap `linkerd-identity-trust-roots` |
| `IDENTITY_SVC_ADDR`, `IDENTITY_SVC_NAME` | the Service `linkerd-identity`, port 8080; `linkerd-identity.linkerd.serviceaccount.identity.linkerd.cluster.local` |
| `DESTINATION_SVC_ADDR`, `DESTINATION_SVC_NAME` | the Service `linkerd-dst`, port 8086; `linkerd-destination.linkerd.serviceaccount.identity.linkerd.cluster.local` |
| `POLICY_SVC_ADDR`, `POLICY_SVC_NAME` | the Pod behind `linkerd-policy` (the Service has no address of its own), port 8090; the name of `linkerd-destination` again |
| `POLICY_WORKLOAD`, `DESTINATION_CONTEXT` | `{"ns":"<namespace>","pod":"<pod>"}`: the Pod in whose place it asks. Until that Pod exists, the proxy serves the Pods but its own port 4191 (`/ready`, `/metrics`) refuses |
| `POLICY_CLUSTER_NETWORKS`, `DESTINATION_PROFILE_NETWORKS` | the cluster's networks |
| `INBOUND_DEFAULT_POLICY` | what holds while Linkerd gives no answer: `deny` unless set |

```sh
openssl ecparam -name prime256v1 -genkey -noout -out key.pem
openssl pkcs8 -topk8 -nocrypt -in key.pem -outform DER -out key.p8
openssl req -new -key key.pem -subj / -addext "subjectAltName=DNS:<IDENTITY_LOCAL_NAME>" \
    -outform DER -out csr.der
```

The DPU must reach those three services; it is not a node of the cluster, so their addresses need a
route or a forwarding, such as NodePorts of the host. [`design/LINKERD.md`](../design/LINKERD.md) says
what the proxy asks them.

**8. Pods.** From here on nothing is done by hand. A Pod asks for an SF with a ResourceClaimTemplate of
the class `sf.dpumesh.io`; the driver adds the SF and the libraries. It needs the capability
`IPC_LOCK`, or a containerd that grants unlimited locked memory (`LimitMEMLOCK=infinity`).
`bench/sf-identity/pods.py server` prints an example;
[`design/LINKERD.md`](../design/LINKERD.md#what-pods-and-services-need) lists the labels Linkerd needs.

A Pod made while its DPU does not serve waits, and the kubelet tries again after a minute or so. When the
proxy stops, the processes that were connected exit, and the kubelet restarts them: leave the Pods'
`restartPolicy` at `Always`.

## More than one node

- **Keys.** The DPUs authenticate each other and agree on their IPsec keys by themselves, and renew
  them. What they need is a key each: `node-static.key` in `ETC`, a 32-byte Ed25519 private key with mode
  0400, whose public half in hex is `node-static.pub`. `create-keys.sh` does not make this pair yet. Every
  node also needs certificates of the same CA, and a line in the controller's file `nodes`.
- **Crypto owner**, one per NIC, as root, before the proxy. It puts the agreed keys into the NIC:

  ```sh
  src/transport/build/peer/dpumesh_crypto_owner --socket /run/dpumesh-runtime/crypto.sock \
      --pci 0000:03:00.0 --sf-iface <the SF interface the DPUs reach each other by>
  ```

- **Controller.** `LISTEN` must be an address every DPU reaches. Pairs of nodes are given as
  `run-controller.sh --node-pools-file <file> --call-graph-file <file>`.
- **Proxy.** `DPUMESH_PEER_RDMA_DEVICE`, `DPUMESH_PEER_GID_INDEX`, `DPUMESH_PEER_POOL=node-h2`. Without
  the last one, a worker connects only one Pod pair at a time to each other node.

[`bench/peer-e2e`](../bench/peer-e2e/README.md) has the format of both files and all settings.

## Without SFs

Pods can share the PF instead. Then a daemon on the host, `python3 -m control.host.dpumeshd`, names the
Pod behind each session and gives Pods their channel as the resource `dpumesh.io/channel`; it takes the
place of the DRA driver. Start the DPU with `DMESH_FUNCTIONS=` (empty) and `FEEDS=host`.
