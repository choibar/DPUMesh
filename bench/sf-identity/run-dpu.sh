#!/bin/bash
# The DPU side of the SF identity fixture, as root, in the foreground: installs
# the kit, then runs the feed fetcher, the mock Linkerd control plane and the
# proxy, which serves one control endpoint per host SF. A session's Pod is the
# one the signed topology binds to its SF; nothing on the host vouches for it.
#
# MODE=agent instead serves Pods over the PF: the host agent (dpumeshd) relays
# the feeds and seals each session's Pod.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
MODE=${MODE:-sf}
KIT=${KIT:-$HOME/sf-identity-kit} # copied from the host (setup-pki.sh)
ETC=${ETC:-/etc/dpumesh-sf}
RUN=${RUN:-/run/dpumesh-sf}
NODE=${NODE:-jet2}
CONTROLLER=${CONTROLLER:-https://192.168.100.1:18443}
LOCAL_ADDRESS=${LOCAL_ADDRESS:-192.168.100.2}
LOCAL_PORT=${LOCAL_PORT:-4795}

install -d -m 700 "$ETC" "$ETC/controller-pub"
install -d -m 755 "$ETC/feeds" "$RUN"
install -m 644 "$KIT/pki/ca.crt" "$KIT/pki/dpu-server.crt" "$KIT/pki/node.crt" "$ETC/"
install -m 600 "$KIT/pki/dpu-server.key" "$KIT/pki/node.key" "$ETC/"
install -m 600 "$KIT"/controller-pub/*.key "$ETC/controller-pub/"
install -m 644 "$KIT/node-static.pub" "$ETC/"

if [ "$MODE" = agent ]; then
    python3 "$root/control/dpu/feed_receiver.py" --bind "$LOCAL_ADDRESS" --port 4788 --root "$ETC/feeds" \
        --node-public-key "$ETC/node-static.pub" >"$RUN/receiver.log" 2>&1 &
else
    python3 "$root/control/dpu/feed_fetcher.py" --controller "$CONTROLLER" --ca "$ETC/ca.crt" \
        --cert "$ETC/node.crt" --key "$ETC/node.key" --node-name "$NODE" \
        --node-rdma 192.168.100.2:4790 --node-public-key "$ETC/node-static.pub" \
        --root "$ETC/feeds" --interval 1 >"$RUN/fetcher.log" 2>&1 &
fi
for _ in $(seq 1 60); do
    [ -s "$ETC/feeds/topology.v1" ] && break
    sleep 1
done
[ -s "$ETC/feeds/topology.v1" ] || { echo "no topology from $CONTROLLER" >&2; exit 1; }

source "$root/bench/proxy-env.sh"
proxy_env 27000 sf-identity
export LINKERD2_PROXY_DOCA_DEV_PCI_ADDR=${DPU_PCI:-03:00.1}
export LINKERD2_PROXY_DOCA_REP_PCI_ADDR=${REP_PCI:-0b:00.1}
export LINKERD2_PROXY_DOCA_SERVER_NAME=DPUMesh0

export DMESH_PEER_REGISTRATION=1
if [ "$MODE" = agent ]; then
    unset DMESH_FUNCTIONS
else
    export DMESH_FUNCTIONS=${DMESH_FUNCTIONS:-host-sf}
fi
export DPUMESH_CLUSTER_ID=${DPUMESH_CLUSTER_ID:-dpumesh-test} DPUMESH_NODE_NAME=$NODE
export DPUMESH_TOPOLOGY_FILE=$ETC/feeds/topology.v1
export DPUMESH_CONTROLLER_KEY_DIR=$ETC/controller-pub
export DPUMESH_LOCAL_ADDRESS=$LOCAL_ADDRESS DPUMESH_LOCAL_PORT=$LOCAL_PORT
export DPUMESH_LOCAL_CA=$ETC/ca.crt
export DPUMESH_LOCAL_CERT=$ETC/dpu-server.crt DPUMESH_LOCAL_KEY=$ETC/dpu-server.key
export DPUMESH_LOCAL_HOST_URI="spiffe://dpumesh.io/node/$NODE"
unset DPUMESH_PEER_RDMA_DEVICE # one node

start_mocks "$RUN"
ulimit -l unlimited
exec taskset -c "${PROXY_CPUS:-4}" "$LINKERD2_PROXY_ROOT/target/release/linkerd2-proxy"
