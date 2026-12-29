# What `install.sh` runs, and starting DPUMesh by hand

To install DPUMesh, [`../install.sh`](../README.md) is all there is to run. This directory holds its parts,
and what the benchmarks use to start the programs one by one, in the foreground, with a DPU that is not a
node of the cluster. A cluster cannot have both at once: `cluster.yaml` and the chart hold the same
DeviceClass.

**1. SFs, after every start of the DPU.** On the DPU, 32 SFs on PF 1:

```sh
sudo deploy/scripts/create-sfs.sh -p 1 -s 32 -o 100 -R
```

Proxy and driver read the SFs once, when they start. Create them first.

**2. Build.** On the DPU: `deploy/scripts/build-proxy.sh`. It needs the Rust version of
`linkerd2-proxy/rust-toolchain.toml` and, for the crates, the internet. It links with fat LTO and one
codegen unit, the fastest proxy, which took 25 minutes with `BUILD_JOBS=16` (2 unless set). On the host:

```sh
make lib examples
(cd control/host/dra && go build -o ../../../build/bin/dpumesh-dra .)
```

**3. Keys, on the host.**

```sh
NODE=<node> deploy/scripts/create-keys.sh      # writes ~/dpumesh-kit
```

It serves one node, with a CA that lasts 30 days. Copy the directory to the DPU without
`controller-keys`, `feed-keys`, `pki/ca.key` and `pki/controller.key`.

**4. Cluster objects.** Accounts, roles and the DeviceClass `sf.dpumesh.io`. The names are fixed: a
cluster holds one DPUMesh, and a host one driver, since its kubelet keeps one driver per name.

```sh
kubectl apply -f deploy/scripts/cluster.yaml
```

**5. Controller and driver.** Both make themselves a token that lasts 24 hours.

```sh
deploy/scripts/run-controller.sh
NODE=<node> PARENT=<PF, 0000:0b:00.1> deploy/scripts/run-dra-driver.sh
```

`LISTEN` is the controller's address (192.168.100.1, the host as its own DPU sees it), `DPU` the DPU's
(192.168.100.2:4791).

**6. Proxy, on the DPU.** `run-proxy.sh`, as root, with its settings in the environment:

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
route or a forwarding, such as NodePorts of the host. [`design/LINKERD.md`](../../design/LINKERD.md) says
what the proxy asks them.

## More than one node

- **Keys.** The DPUs authenticate each other and agree on their IPsec keys by themselves, and renew
  them. What they need is a key each: `node-static.key` in `ETC`, a 32-byte Ed25519 private key with mode
  0400, whose public half in hex is `node-static.pub`. `create-keys.sh` does not make this pair;
  `control/dpu/prepare_keys.py` does. Every node also needs certificates of the same CA, and a line in the controller's file `nodes`.
- **Crypto owner**, one per NIC, as root, before the proxy. It puts the agreed keys into the NIC:

  ```sh
  src/transport/build/peer/dpumesh_crypto_owner --socket /run/dpumesh-runtime/crypto.sock \
      --pci 0000:03:00.0 --sf-iface <the SF interface the DPUs reach each other by>
  ```

- **Controller.** `LISTEN` must be an address every DPU reaches. Pairs of nodes are given as
  `run-controller.sh --node-pools-file <file>`, and one-way pairs with more than one worker need
  `--call-graph-file <file>` too.
- **Proxy.** `DPUMESH_PEER_RDMA_DEVICE`, `DPUMESH_PEER_GID_INDEX`, `DPUMESH_PEER_POOL=node-h2`. Without
  the last one, a worker connects only one Pod pair at a time to each other node.

[`bench/peer-e2e`](../../bench/peer-e2e/README.md) has the format of both files and all settings.

## Without SFs

Pods can share the PF instead. Then a daemon on the host, `python3 -m control.host.dpumeshd`, names the
Pod behind each session and gives Pods their channel as the resource `dpumesh.io/channel`; it takes the
place of the DRA driver. Start the DPU with `DMESH_FUNCTIONS=` (empty) and `FEEDS=host`.
