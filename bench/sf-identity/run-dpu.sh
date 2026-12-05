#!/bin/bash
# DPU side of the SF identity fixture, as root, from the repo root on the DPU:
# installs the kit, then runs the feed fetcher, the mock Linkerd control plane
# and the proxy serving one control endpoint per host SF (DMESH_FUNCTIONS).
# Nothing host-side vouches for a Pod: a session's Pod is the topology's
# function= binding of the SF it arrives on.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
KIT=${KIT:-$HOME/sf-identity-kit}            # copied from the host (setup-pki.sh)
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

# MODE=agent: the host agent (dpumeshd --native-channels) relays the feeds
# to the receiver and seals each PF session's Pod; no SF endpoints.
if [ "${MODE:-sf}" = agent ]; then
    python3 "$root/dpu/feed_receiver.py" --bind "$LOCAL_ADDRESS" --port 4788 --root "$ETC/feeds" \
        --node-public-key "$ETC/node-static.pub" >"$RUN/receiver.log" 2>&1 &
else
    python3 "$root/dpu/feed_fetcher.py" --controller "$CONTROLLER" --ca "$ETC/ca.crt" \
        --cert "$ETC/node.crt" --key "$ETC/node.key" --node-name "$NODE" \
        --node-rdma 192.168.100.2:4790 --node-public-key "$ETC/node-static.pub" \
        --root "$ETC/feeds" --interval 1 >"$RUN/fetcher.log" 2>&1 &
fi
for _ in $(seq 1 60); do [ -s "$ETC/feeds/topology.v1" ] && break; sleep 1; done
[ -s "$ETC/feeds/topology.v1" ] || { echo "no topology from $CONTROLLER" >&2; exit 1; }

export LINKERD2_PROXY_ROOT="$root/linkerd2-proxy"
source "$LINKERD2_PROXY_ROOT/scripts/dev-proxy-env.sh" >/dev/null
export MOCK_IDENTITY_ADDR=127.0.0.1:27088 MOCK_POLICY_ADDR=127.0.0.1:27087 MOCK_DESTINATION_ADDR=127.0.0.1:27089
export MOCK_IDENTITY_DATA_DIR="$LINKERD2_PROXY_ROOT/linkerd/app/integration/src/data"
export MOCK_POLICY_ECHO_TARGET=1
export LINKERD2_PROXY_IDENTITY_SVC_ADDR=$MOCK_IDENTITY_ADDR
export LINKERD2_PROXY_POLICY_SVC_ADDR=$MOCK_POLICY_ADDR
export LINKERD2_PROXY_DESTINATION_SVC_ADDR=$MOCK_DESTINATION_ADDR
export LINKERD2_PROXY_POLICY_WORKLOAD=sf-identity
export LINKERD2_PROXY_OUTBOUND_LISTEN_ADDR=127.0.0.1:27140 LINKERD2_PROXY_INBOUND_LISTEN_ADDR=127.0.0.1:27143
export LINKERD2_PROXY_ADMIN_LISTEN_ADDR=127.0.0.1:27191 LINKERD2_PROXY_CONTROL_LISTEN_ADDR=127.0.0.1:27190
export LINKERD2_PROXY_INBOUND_DEFAULT_POLICY=all-unauthenticated
export LINKERD2_PROXY_LOG=${LINKERD2_PROXY_LOG:-warn,linkerd=info,hickory=error}
export LINKERD2_PROXY_DOCA_DEV_PCI_ADDR=${DPU_PCI:-03:00.1} LINKERD2_PROXY_DOCA_REP_PCI_ADDR=${REP_PCI:-0b:00.1}
export LINKERD2_PROXY_DOCA_SERVER_NAME=DPUMesh0 LINKERD2_PROXY_CORES=1
export DMESH_SHARDED=1 DMESH_NUM_WORKERS=${DMESH_NUM_WORKERS:-1}
# Pod identity: registration on, one control endpoint per host SF.
export DMESH_PEER_REGISTRATION=1
if [ "${MODE:-sf}" = agent ]; then unset DMESH_FUNCTIONS; else export DMESH_FUNCTIONS=${DMESH_FUNCTIONS:-host-sf}; fi
export DPUMESH_CLUSTER_ID=${DPUMESH_CLUSTER_ID:-dpumesh-test} DPUMESH_NODE_NAME=$NODE
export DPUMESH_TOPOLOGY_FILE=$ETC/feeds/topology.v1 DPUMESH_CONTROLLER_KEY_DIR=$ETC/controller-pub
export DPUMESH_LOCAL_ADDRESS=$LOCAL_ADDRESS DPUMESH_LOCAL_PORT=$LOCAL_PORT
export DPUMESH_LOCAL_CA=$ETC/ca.crt DPUMESH_LOCAL_CERT=$ETC/dpu-server.crt DPUMESH_LOCAL_KEY=$ETC/dpu-server.key
export DPUMESH_LOCAL_HOST_URI="spiffe://dpumesh.io/node/$NODE"
unset DPUMESH_PEER_RDMA_DEVICE
for m in mock-identity mock-policy mock-destination; do
    taskset -c "${MOCK_CPUS:-0-1}" "$LINKERD2_PROXY_ROOT/target/release/$m" >"$RUN/$m.log" 2>&1 &
done
ulimit -l unlimited
exec taskset -c "${PROXY_CPUS:-4}" "$LINKERD2_PROXY_ROOT/target/release/linkerd2-proxy"
