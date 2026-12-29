#!/bin/bash
# The DPU of this test, as root, in the foreground: deploy/scripts/run-proxy.sh with the values
# of jet2 and the mock Linkerd control plane. A session's Pod is the one the signed
# topology binds to its SF; nothing on the host vouches for it.
#
# MODE=agent instead serves Pods over the PF: the host daemon (dpumeshd) relays the
# feeds and seals each session's Pod.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
source "$root/bench/proxy-env.sh"
proxy_env 27000 sf-identity
export LINKERD2_PROXY_DOCA_DEV_PCI_ADDR=${DPU_PCI:-03:00.1}
export LINKERD2_PROXY_DOCA_REP_PCI_ADDR=${REP_PCI:-0b:00.1}

export KIT=${KIT:-$HOME/sf-identity-kit} ETC=${ETC:-/etc/dpumesh-sf} RUN=${RUN:-/run/dpumesh-sf}
export CONTROLLER=${CONTROLLER:-https://192.168.100.1:18443}
export DPUMESH_NODE_NAME=${NODE:-jet2} DPUMESH_CLUSTER_ID=${DPUMESH_CLUSTER_ID:-dpumesh-test}
export DPUMESH_LOCAL_PORT=${DPUMESH_LOCAL_PORT:-4795} PROXY_CPUS=${PROXY_CPUS:-4}
unset DPUMESH_PEER_RDMA_DEVICE # one node
[ "${MODE:-sf}" != agent ] || export FEEDS=host DMESH_FUNCTIONS=

mkdir -p "$RUN"
start_mocks "$RUN"
exec "$root/deploy/scripts/run-proxy.sh"
