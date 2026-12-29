#!/bin/bash
# A DPU of this benchmark, in the foreground: deploy/scripts/run-proxy.sh with the mock Linkerd
# control plane and the settings the benchmark is measured with. Pods and nodes are
# verified against the real cluster. README.md lists the settings.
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
export LD_LIBRARY_PATH="$root/lib:/usr/local/lib/dpumesh:${LD_LIBRARY_PATH:-}"

export DMESH_BUSY_POLL=${DMESH_BUSY_POLL:-0}
export DMESH_FLOW_PLACEMENT=${DMESH_FLOW_PLACEMENT:-least-instr}
export DMESH_FLOW_STATS=${DMESH_FLOW_STATS:-1} # which least-instr needs
export DMESH_FLOWSTAT_LOG=${DMESH_FLOWSTAT_LOG:-0}
export DPUMESH_CLUSTER_ID=${DPUMESH_CLUSTER_ID:-dpumesh-test}

export FEEDS=none PROXY_CPUS=${PROXY_CPUS:-4} # the topology is already in place
run=${PEER_BENCH_RUN_DIR:-/run/dpumesh-runtime/native}
mkdir -p "$run"
start_mocks "$run"
exec "$root/deploy/scripts/run-proxy.sh"
