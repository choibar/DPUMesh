#!/bin/bash
# The DPU, as root, in the foreground: the client that brings the signed feeds, and
# the proxy. Every setting comes from the environment; README.md lists them.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
for name in DPUMESH_NODE_NAME LINKERD2_PROXY_DOCA_{DEV,REP}_PCI_ADDR \
    LINKERD2_PROXY_IDENTITY_{LOCAL_NAME,TRUST_ANCHORS,DIR,TOKEN_FILE} \
    LINKERD2_PROXY_{IDENTITY,DESTINATION,POLICY}_SVC_ADDR LINKERD2_PROXY_POLICY_WORKLOAD; do
    [ -n "${!name:-}" ] || { echo "$name is not set (deploy/scripts/README.md)" >&2; exit 2; }
done
ETC=${ETC:-/etc/dpumesh}
RUN=${RUN:-/run/dpumesh-runtime}
mkdir -p "$RUN"

if [ -n "${KIT:-}" ]; then # the keys of create-keys.sh, copied from the host
    install -d -m 700 "$ETC/controller.pub.keys" "$ETC/local-tls"
    install -m 600 "$KIT"/controller-pub/*.key "$ETC/controller.pub.keys/"
    install -m 644 "$KIT"/pki/{ca,dpu-server,node}.crt "$ETC/local-tls/"
    install -m 600 "$KIT"/pki/{dpu-server,node}.key "$ETC/local-tls/"
    install -m 644 "$KIT/node-static.pub" "$ETC/"
fi

# The control connection from the host of this DPU.
export DPUMESH_LOCAL_ADDRESS=${DPUMESH_LOCAL_ADDRESS:-192.168.100.2}
export DPUMESH_LOCAL_PORT=${DPUMESH_LOCAL_PORT:-4791}
export DPUMESH_LOCAL_CA=${DPUMESH_LOCAL_CA:-$ETC/local-tls/ca.crt}
export DPUMESH_LOCAL_CERT=${DPUMESH_LOCAL_CERT:-$ETC/local-tls/dpu-server.crt}
export DPUMESH_LOCAL_KEY=${DPUMESH_LOCAL_KEY:-$ETC/local-tls/dpu-server.key}
export DPUMESH_LOCAL_HOST_URI="spiffe://dpumesh.io/node/$DPUMESH_NODE_NAME"

# Who a Pod is: the signed topology, and a host SF per Pod. DMESH_FUNCTIONS set but
# empty: the Pods share the PF and the host's daemon names them.
export DMESH_PEER_REGISTRATION=1
export DMESH_FUNCTIONS=${DMESH_FUNCTIONS-host-sf}
export DPUMESH_CLUSTER_ID=${DPUMESH_CLUSTER_ID:-dpumesh}
export DPUMESH_TOPOLOGY_FILE=${DPUMESH_TOPOLOGY_FILE:-$ETC/feeds/topology.v1}
export DPUMESH_CONTROLLER_KEY_DIR=${DPUMESH_CONTROLLER_KEY_DIR:-$ETC/controller.pub.keys}

# Between nodes, once DPUMESH_PEER_RDMA_DEVICE is set.
export DPUMESH_NODE_KEY=${DPUMESH_NODE_KEY:-$ETC/node-static.key}
export DPUMESH_PEER_CRYPTO=${DPUMESH_PEER_CRYPTO:-unix:/run/dpumesh-runtime/crypto.sock}

# Each DMA worker runs a proxy runtime of its own.
export DMESH_SHARDED=1 DMESH_NUM_WORKERS=${DMESH_NUM_WORKERS:-1} LINKERD2_PROXY_CORES=1
export LINKERD2_PROXY_DOCA_SERVER_NAME=${LINKERD2_PROXY_DOCA_SERVER_NAME:-DPUMesh0}

# Until Linkerd has answered for a Pod, nobody may call it.
export LINKERD2_PROXY_INBOUND_DEFAULT_POLICY=${LINKERD2_PROXY_INBOUND_DEFAULT_POLICY:-deny}

# Who brings the feeds: this DPU asks the controller (`controller`), the host's daemon
# delivers them (`host`), or something else keeps the topology file (`none`).
# The program ends when the proxy does.
case ${FEEDS:-controller} in
    controller)
        setpriv --pdeathsig TERM python3 "$root/control/dpu/feed_fetcher.py" --controller "${CONTROLLER:?https://<address>:18443}" \
            --ca "$ETC/local-tls/ca.crt" --cert "$ETC/local-tls/node.crt" --key "$ETC/local-tls/node.key" \
            --node-name "$DPUMESH_NODE_NAME" --node-rdma "${NODE_RDMA:-192.168.100.2:4790}" \
            --node-public-key "$ETC/node-static.pub" --root "$ETC/feeds" --interval 1 >"$RUN/feeds.log" 2>&1 & ;;
    host)
        setpriv --pdeathsig TERM python3 "$root/control/dpu/feed_receiver.py" --bind "$DPUMESH_LOCAL_ADDRESS" --port 4788 \
            --root "$ETC/feeds" --node-public-key "$ETC/node-static.pub" >"$RUN/feeds.log" 2>&1 & ;;
    none) ;;
    *) echo "FEEDS is controller, host or none" >&2; exit 2 ;;
esac
for _ in $(seq 1 60); do
    [ -s "$DPUMESH_TOPOLOGY_FILE" ] && break
    sleep 1
done
[ -s "$DPUMESH_TOPOLOGY_FILE" ] || { echo "no topology in 60 s: $RUN/feeds.log" >&2; exit 1; }

ulimit -l unlimited
exec ${PROXY_CPUS:+taskset -c "$PROXY_CPUS"} "$root/linkerd2-proxy/target/release/linkerd2-proxy"
