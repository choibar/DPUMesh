#!/bin/bash
# One program of the DPU's Pod (chart/templates/dpu.yaml), as its container starts it:
#
#   dpu.sh prepare   the files the others need. The node key is made here once and stays here
#   dpu.sh feeds     brings the signed feeds from the controller, and reports the node key
#   dpu.sh ipsec     installs the IPsec keys in the NIC; with more than one node
#   dpu.sh proxy
#   dpu.sh has-feeds whether the controller's topology is here and knows this DPU's key
set -euo pipefail
root=/opt/dpumesh
source "/config/$NODE_NAME.env" # HOST, HOST_PF, DPU_ADDRESS
export ETC=/etc/dpumesh RUN=/run/dpumesh
crypto_socket=$RUN/crypto.sock

# Only for the programs built on the DPU: Python has an OpenSSL of its own.
use_dpu_libraries() {
    export LD_LIBRARY_PATH=/usr/local/lib/dpu:/opt/mellanox/doca/lib/aarch64-linux-gnu:/opt/mellanox/flexio/lib:/opt/mellanox/dpdk/lib/aarch64-linux-gnu
}

# The SF that carries DPU_ADDRESS, by which the DPUs reach each other.
peer_sf() {
    python3 - "$DPU_ADDRESS" <<'PY'
import array, fcntl, ipaddress, os, socket, struct, sys
SIOCGIFADDR = 0x8915
probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
for _, name in socket.if_nameindex():
    try:
        answer = fcntl.ioctl(probe, SIOCGIFADDR, struct.pack("256s", name.encode()))
    except OSError:
        continue
    if socket.inet_ntoa(answer[20:24]) == sys.argv[1]:
        sys.exit(print(name))
sys.exit(f"no interface has the address {sys.argv[1]}")
PY
}

case $1 in
prepare)
    mkdir -p "$ETC/feeds"
    install -d -m 700 "$ETC/controller.pub.keys"
    install -m 600 /controller-keys/*.key "$ETC/controller.pub.keys/"
    exec python3 "$root/control/dpu/prepare_keys.py" --node-key "$ETC/node-static.key" \
        --linkerd-name "$LINKERD2_PROXY_IDENTITY_LOCAL_NAME" --linkerd-dir "$LINKERD2_PROXY_IDENTITY_DIR" ;;
feeds)
    exec python3 "$root/control/dpu/feed_fetcher.py" --controller "$CONTROLLER" --ca /ca/ca.crt \
        --cert /certificate/dpu.pem --key /certificate/dpu.pem --node-name "$HOST" \
        --node-rdma "$DPU_ADDRESS:$PEER_PORT" --node-public-key "$ETC/node-static.pub" --root "$ETC/feeds" ;;
has-feeds)
    grep -q "^node=$HOST,[^,]*,$(cat "$ETC/node-static.pub")$" "$ETC/feeds/topology.v1" ;;
ipsec)
    sf=/sys/class/net/$(peer_sf)
    pf=$(basename "$(dirname "$(readlink -f "$sf/device")")") # 0000:03:00.0
    port="pf${pf##*.}sf$(cat "$sf/device/sfnum")"
    # grep fails even when it finds the port, since not every interface has a name to read.
    representor=$({ grep -lx "$port" /sys/class/net/*/phys_port_name 2>/dev/null || true; } | cut -d/ -f5)
    [ -n "$representor" ] || { echo "no representor of $port" >&2; exit 1; }
    rm -f "$crypto_socket"
    use_dpu_libraries
    exec "$root/bin/dpumesh_crypto_owner" --socket "$crypto_socket" --pci "$pf" --sf-iface "$representor" ;;
proxy)
    export DPUMESH_NODE_NAME=$HOST
    export LINKERD2_PROXY_DOCA_REP_PCI_ADDR=${HOST_PF#0000:} LINKERD2_PROXY_DOCA_DEV_PCI_ADDR=03:00.${HOST_PF##*.}
    export DPUMESH_LOCAL_CA=/ca/ca.crt DPUMESH_LOCAL_CERT=/certificate/dpu.pem DPUMESH_LOCAL_KEY=/certificate/dpu.pem
    if [ "$HAS_PEERS" = true ]; then
        sf=/sys/class/net/$(peer_sf)
        port=$sf/device/infiniband/$(ls "$sf/device/infiniband")/ports/1
        # The index of the address as RoCE v2 names it.
        gid=$(printf '0000:0000:0000:0000:0000:ffff:%02x%02x:%02x%02x' ${DPU_ADDRESS//./ })
        for index in $(grep -lx "$gid" "$port"/gids/* | xargs -n1 basename); do
            grep -qx "RoCE v2" "$port/gid_attrs/types/$index" 2>/dev/null || continue
            export DPUMESH_PEER_GID_INDEX=$index
        done
        : "${DPUMESH_PEER_GID_INDEX:?$DPU_ADDRESS has no RoCE v2 address}"
        DPUMESH_PEER_RDMA_DEVICE=$(ls "$sf/device/infiniband")
        export DPUMESH_PEER_RDMA_DEVICE DPUMESH_PEER_POOL=node-h2 DPUMESH_PEER_CRYPTO=unix:$crypto_socket
    fi
    use_dpu_libraries
    FEEDS=none exec "$root/deploy/scripts/run-proxy.sh" ;;
esac
