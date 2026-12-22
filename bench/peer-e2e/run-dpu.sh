#!/bin/bash
# The DPU side of the two-node fixture, in the foreground: the mock Linkerd
# control plane and the proxy, which reaches the other node over RDMA. Pods and
# nodes are verified against the real cluster. README.md lists the settings.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
: "${DPUMESH_NODE_NAME:?the Kubernetes node name of the host of this DPU}"
: "${DPUMESH_PEER_RDMA_DEVICE:?verbs device}"
: "${DPUMESH_PEER_GID_INDEX:?RoCE GID index}"

source "$root/bench/proxy-env.sh"
proxy_env 17000 native-peer-bench
[ -z "${DMESH_ROUTES:-}" ] || unset MOCK_POLICY_ECHO_TARGET # the mocks route by this file
export LINKERD2_PROXY_ADMIN_LISTEN_ADDR=0.0.0.0:17191
export LINKERD2_PROXY_DOCA_DEV_PCI_ADDR=${DPU_PCI:-03:00.0}
export LINKERD2_PROXY_DOCA_REP_PCI_ADDR=${REP_PCI:-0b:00.0}
export LINKERD2_PROXY_DOCA_SERVER_NAME=DPUMesh0
export LD_LIBRARY_PATH="$root/lib:/usr/local/lib/dpumesh:${LD_LIBRARY_PATH:-}"

export DMESH_BUSY_POLL=${DMESH_BUSY_POLL:-0}
export DMESH_FLOW_PLACEMENT=${DMESH_FLOW_PLACEMENT:-least-instr}
export DMESH_FLOW_STATS=${DMESH_FLOW_STATS:-1} # which least-instr needs
export DMESH_FLOWSTAT_LOG=${DMESH_FLOWSTAT_LOG:-0}

# Pods register, over a host SF each. Set but empty: over the PF.
export DMESH_PEER_REGISTRATION=1
export DMESH_FUNCTIONS=${DMESH_FUNCTIONS-host-sf}
export DPUMESH_CLUSTER_ID=${DPUMESH_CLUSTER_ID:-dpumesh-test}
export DPUMESH_TOPOLOGY_FILE=${DPUMESH_TOPOLOGY_FILE:-/etc/dpumesh/feeds/topology.v1}
export DPUMESH_CONTROLLER_KEY_DIR=${DPUMESH_CONTROLLER_KEY_DIR:-/etc/dpumesh/controller.pub.keys}
export DPUMESH_NODE_KEY=${DPUMESH_NODE_KEY:-/etc/dpumesh/node-static.key}
export DPUMESH_PEER_CRYPTO=${DPUMESH_PEER_CRYPTO:-unix:/run/dpumesh-runtime/crypto.sock}
export DPUMESH_LOCAL_ADDRESS=${DPUMESH_LOCAL_ADDRESS:-192.168.100.2}
export DPUMESH_LOCAL_PORT=${DPUMESH_LOCAL_PORT:-4791}
export DPUMESH_LOCAL_CA=${DPUMESH_LOCAL_CA:-/etc/dpumesh/local-tls/ca.crt}
export DPUMESH_LOCAL_CERT=${DPUMESH_LOCAL_CERT:-/etc/dpumesh/local-tls/dpu-server.crt}
export DPUMESH_LOCAL_KEY=${DPUMESH_LOCAL_KEY:-/etc/dpumesh/local-tls/dpu-server.key}
export DPUMESH_LOCAL_HOST_URI="spiffe://dpumesh.io/node/$DPUMESH_NODE_NAME"

run=${PEER_BENCH_RUN_DIR:-/run/dpumesh-runtime/native}
mkdir -p "$run"
start_mocks "$run"
ulimit -l unlimited
exec taskset -c "${PROXY_CPUS:-4}" "$LINKERD2_PROXY_ROOT/target/release/linkerd2-proxy"
