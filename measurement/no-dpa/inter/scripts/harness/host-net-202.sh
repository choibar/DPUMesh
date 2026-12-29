#!/bin/bash
# host-net-202.sh up | down | status   (jet1, as root; nodpainter-20261208): jet1's side of this set's control plane path for
# its DPU (net-sf1.sh): 10.202.0.1/24 as a second address on the BlueField PF1 netdev, a static neighbour for the DPU SF
# (ARP broadcasts from PF1 do not reach it), masquerade of the DPU namespace's own connections leaving through jet1's other
# interfaces, forwarding to and from it. Chains of our own (NODPI-*); another user's address and rules on PF1 stay as they are.
set -eu
PF=ens4f1np1 CIDR=10.202.0.1/24 NET=10.202.0.0/24 DPU_IP=10.202.0.2 DPU_MAC=02:d0:01:00:01:4e
chain() { iptables -t "$1" -N "$2" 2>/dev/null || iptables -t "$1" -F "$2"; iptables -t "$1" -C "$3" -j "$2" 2>/dev/null || iptables -t "$1" -I "$3" 1 -j "$2"; }
unchain() { while iptables -t "$1" -D "$3" -j "$2" 2>/dev/null; do :; done; iptables -t "$1" -F "$2" 2>/dev/null || true; iptables -t "$1" -X "$2" 2>/dev/null || true; }
case "${1:-}" in
up)
    ip addr replace $CIDR dev $PF
    ip neigh replace $DPU_IP lladdr $DPU_MAC dev $PF nud permanent
    chain nat NODPI-POST POSTROUTING
    iptables -t nat -A NODPI-POST -s $NET ! -o $PF -j MASQUERADE
    chain filter NODPI-FWD FORWARD
    iptables -A NODPI-FWD -i $PF -s $NET -j ACCEPT
    iptables -A NODPI-FWD -o $PF -d $NET -j ACCEPT
    echo "jet1: $CIDR on $PF, neighbour $DPU_IP $DPU_MAC, masquerade and forwarding for $NET" ;;
down)
    unchain nat NODPI-POST POSTROUTING; unchain filter NODPI-FWD FORWARD
    ip neigh del $DPU_IP dev $PF 2>/dev/null || true
    ip addr del $CIDR dev $PF 2>/dev/null || true
    echo "jet1: our PF1 address, neighbour and rules removed" ;;
status) ip -br addr show $PF; ip neigh show $DPU_IP dev $PF; iptables -t nat -L NODPI-POST -v -n 2>/dev/null | tail -n +3; iptables -L NODPI-FWD -v -n 2>/dev/null | tail -n +3 ;;
*) echo "usage: $0 up | down | status" >&2; exit 2 ;;
esac
