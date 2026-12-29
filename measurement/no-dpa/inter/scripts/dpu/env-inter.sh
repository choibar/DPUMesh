# env-inter.sh (nodpainter-20261208, both DPUs, ~/nodpainter): the DPU proxy's environment. Intra's env.sh with CP=l5d (the
# cluster's Linkerd control plane: identity from linkerd-identity with a ServiceAccount token, discovery and policy from
# linkerd-destination, reached by ClusterIP from the namespace DPU_NETNS) plus the peer runtime of main (node-H2 over RDMA
# on the PF0 SF mlx5_2 with inline IPsec, pod registration by the host's dpumeshd, the signed topology of this set's
# controller). NODE=jet1|jet2; CP_ID_ADDR, CP_DST_ADDR, CP_POL_ADDR, CP_POLICY_WORKLOAD, CP_DESTINATION_CONTEXT from the runner.
B=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
: "${NODE:?jet1|jet2}"
# the DPU proxy: fat LTO over one codegen unit (user 2026-12-08: the settings for full performance); DPU_PROXY_BIN to override
BIN=$B/${DPU_PROXY_BIN:-linkerd2-proxy.nodpainter-fat}
export LINKERD2_PROXY_LOG=${LINKERD2_PROXY_LOG:-warn}
ID=$B/identity
L5D=linkerd.serviceaccount.identity.linkerd.cluster.local
NETS=10.0.0.0/8,100.64.0.0/10,172.16.0.0/12,192.168.0.0/16,fd00::/8
export LINKERD2_PROXY_IDENTITY_DIR=$ID LINKERD2_PROXY_IDENTITY_TOKEN_FILE=$ID/token
export LINKERD2_PROXY_IDENTITY_TRUST_ANCHORS="$(cat "$ID/ca.crt")"
export LINKERD2_PROXY_IDENTITY_LOCAL_NAME="$(cat "$ID/name")"
export LINKERD2_PROXY_IDENTITY_SVC_ADDR=${CP_ID_ADDR:?} LINKERD2_PROXY_IDENTITY_SVC_NAME=linkerd-identity.$L5D
export LINKERD2_PROXY_DESTINATION_SVC_ADDR=${CP_DST_ADDR:?} LINKERD2_PROXY_DESTINATION_SVC_NAME=linkerd-destination.$L5D
export LINKERD2_PROXY_POLICY_SVC_ADDR=${CP_POL_ADDR:?} LINKERD2_PROXY_POLICY_SVC_NAME=linkerd-destination.$L5D
export LINKERD2_PROXY_POLICY_WORKLOAD=${CP_POLICY_WORKLOAD:?} LINKERD2_PROXY_DESTINATION_CONTEXT=${CP_DESTINATION_CONTEXT:?}
# CP_MODE=mock (user 2026-12-08: as youngmin's repro-23k): this DPU's mocks (start-inter.sh mocks up, CP_*_ADDR on loopback):
# identity from the integration fixtures, discovery and policy from the mocks (MOCK_POLICY_ECHO_TARGET=1), no service names
if [ "${CP_MODE:-l5d}" = mock ]; then
    MD=$B/proxy-root/linkerd/app/integration/src/data
    export LINKERD2_PROXY_IDENTITY_LOCAL_NAME=default.default.serviceaccount.identity.linkerd.cluster.local
    export LINKERD2_PROXY_IDENTITY_TRUST_ANCHORS="$(cat "$MD/ca1.pem")"
    export LINKERD2_PROXY_IDENTITY_DIR=$MD/default-default LINKERD2_PROXY_IDENTITY_TOKEN_FILE=$MD/default-default/token.txt
    unset LINKERD2_PROXY_IDENTITY_SVC_NAME LINKERD2_PROXY_DESTINATION_SVC_NAME LINKERD2_PROXY_POLICY_SVC_NAME
fi
export DMESH_INBOUND_WORKLOADS=$B/run/inbound-workloads.txt
# as an injected sidecar (linkerd inject, edge-26.8.4), as intra
export LINKERD2_PROXY_POLICY_CLUSTER_NETWORKS=$NETS LINKERD2_PROXY_DESTINATION_PROFILE_SUFFIXES=svc.cluster.local.
export LINKERD2_PROXY_CONTROL_STREAM_INITIAL_TIMEOUT=3s LINKERD2_PROXY_CONTROL_STREAM_IDLE_TIMEOUT=5m
export LINKERD2_PROXY_CONTROL_STREAM_LIFETIME=1h LINKERD2_PROXY_OUTBOUND_CONNECT_TIMEOUT=1000ms
export LINKERD2_PROXY_OUTBOUND_DISCOVERY_IDLE_TIMEOUT=5s LINKERD2_PROXY_INBOUND_DISCOVERY_IDLE_TIMEOUT=90s
export LINKERD2_PROXY_OUTBOUND_METRICS_HOSTNAME_LABELS=false
export LINKERD2_PROXY_OUTBOUND_SERVER_HTTP2_KEEP_ALIVE_INTERVAL=10s LINKERD2_PROXY_OUTBOUND_SERVER_HTTP2_KEEP_ALIVE_TIMEOUT=3s
export LINKERD2_PROXY_OUTBOUND_LISTEN_ADDR=127.0.0.1:27140 LINKERD2_PROXY_INBOUND_LISTEN_ADDR=127.0.0.1:27143
export LINKERD2_PROXY_ADMIN_LISTEN_ADDR=127.0.0.1:27191 LINKERD2_PROXY_CONTROL_LISTEN_ADDR=127.0.0.1:27190
export LINKERD2_PROXY_INBOUND_DEFAULT_POLICY=all-unauthenticated
export LINKERD2_PROXY_DOCA_DEV_PCI_ADDR=03:00.1 LINKERD2_PROXY_DOCA_REP_PCI_ADDR=0b:00.1 LINKERD2_PROXY_DOCA_SERVER_NAME=DPUMesh0
export DMESH_NUM_WORKERS=${W:-1} DMESH_SHARDED=1 LINKERD2_PROXY_CORES=1 DMESH_BUSY_POLL=${DMESH_BUSY_POLL:-0}
export DPUMESH_DPA_EU_BASE=${DPUMESH_DPA_EU_BASE:-0} DPUMESH_DPA_EU_END=${DPUMESH_DPA_EU_END:-190}
export DPUMESH_DPA_EU_STRIDE=${DPUMESH_DPA_EU_STRIDE:-$(( (DPUMESH_DPA_EU_END - DPUMESH_DPA_EU_BASE) / DMESH_NUM_WORKERS ))}
export LINKERD2_PROXY_DESTINATION_PROFILE_NETWORKS=$NETS
# the peer runtime (main's node-H2): registration on, no dedicated host SFs (the host agent seals PF1 sessions)
export DMESH_PEER_REGISTRATION=1; unset DMESH_FUNCTIONS
export DPUMESH_PEER_POOL=node-h2 DMESH_CONTROL_CPU=0
export DPUMESH_PEER_RDMA_DEVICE=mlx5_2 DPUMESH_NODE_NAME=$NODE DPUMESH_CLUSTER_ID=nodpainter
# secrets as root-owned 0400 copies (the loaders refuse a key file not owned by the process user): start-inter.sh installs them
K=/run/nodpainter/keys
export DPUMESH_TOPOLOGY_FILE=$B/feeds/topology.v1 DPUMESH_CONTROLLER_KEY_DIR=$K/controller-pub DPUMESH_NODE_KEY=$K/node-static.key
export DPUMESH_PEER_CRYPTO=unix:/run/nodpainter/crypto.sock
export DPUMESH_LOCAL_ADDRESS=192.168.100.2 DPUMESH_LOCAL_PORT=4796
export DPUMESH_LOCAL_CA=$B/kit/ca.crt DPUMESH_LOCAL_CERT=$B/kit/dpu-server.crt DPUMESH_LOCAL_KEY=$K/dpu-server.key
export DPUMESH_LOCAL_HOST_URI=spiffe://dpumesh.io/node/$NODE
export LD_LIBRARY_PATH=/opt/mellanox/doca/lib/aarch64-linux-gnu:/opt/mellanox/flexio/lib:${LD_LIBRARY_PATH:-}
unset DMESH_NO_TEARDOWN
R=$B/run
mkdir -p "$R"
