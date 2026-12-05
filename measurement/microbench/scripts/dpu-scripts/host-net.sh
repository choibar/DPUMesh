#!/bin/bash
# host-net.sh up <services file> | down | status   (on jet2, as root): the host side of the strawman's host-DPU
# network. The services file is mk_dpucp.py's `workloads` output ("<ClusterIP> <workload>" per line): the boutique
# backend Services, one ClusterIP per replica, the connections the DPU proxy serves.
#   up    jet2's BlueField PF1 netdev $PF at $HOST_CIDR, out of NetworkManager's hands while up (its DHCP profile
#         "Wired connection 2" fails on PF1 and flushes the address; runtime only, down hands it back), and
#         1. nat PREROUTING, before kube-proxy: a pod's connection (from cni0) to one of those ClusterIPs is not
#            translated, so the DPU proxy gets the ClusterIP as the original destination, as a sidecar does
#            (each Service has one replica, so the pod it reaches is the same)
#         2. policy routing: pod traffic (from cni0) to $SVC_NET (one or more networks, space-separated;
#            default 10.99.0.0/16) goes to the DPU ($DPU_IP) through $PF
#         3. nat POSTROUTING: pod traffic leaves $PF unmasqueraded, so the proxy sees the client pod's address
#         plus forwarding to and from $PF, and masquerade of the DPU's own connections (the control plane) leaving
#         through jet2's other interfaces
#   down  all of it removed, $PF without the address
#   status the rules with their counters
# Nothing else on jet2 changes: the rules match cni0's pods, the listed ClusterIPs, $PF or the DPU's subnet only.
set -eu
PF=${PF:-ens4f1np1} HOST_CIDR=${HOST_CIDR:-10.201.0.1/24} DPU_IP=${DPU_IP:-10.201.0.2} DPU_NET=${DPU_NET:-10.201.0.0/24}
SVC_NET=${SVC_NET:-10.99.0.0/16} POD_NET=${POD_NET:-10.244.0.0/16} TABLE=${TABLE:-201}
chain() {   # chain <table> <name> <parent> : an empty chain of ours, jumped to first from <parent>
    iptables -t "$1" -N "$2" 2>/dev/null || iptables -t "$1" -F "$2"
    iptables -t "$1" -C "$3" -j "$2" 2>/dev/null || iptables -t "$1" -I "$3" 1 -j "$2"
}
unchain() {
    while iptables -t "$1" -D "$3" -j "$2" 2>/dev/null; do :; done
    iptables -t "$1" -F "$2" 2>/dev/null || true
    iptables -t "$1" -X "$2" 2>/dev/null || true
}
case "${1:-}" in
up)
    svcs=${2:?services file (mk_dpucp.py workloads)}
    nmcli device set "$PF" managed no 2>/dev/null || true
    ip addr replace "$HOST_CIDR" dev "$PF"
    ip link set "$PF" up
    # 1. no kube-proxy translation for the backend ClusterIPs (ACCEPT ends the nat table's PREROUTING)
    chain nat STRAWMAN-PRE PREROUTING
    n=0
    while read -r ip _; do
        [ -n "$ip" ] || continue
        iptables -t nat -A STRAWMAN-PRE -i cni0 -d "$ip" -p tcp -j ACCEPT
        n=$((n + 1))
    done < "$svcs"
    # 2. those connections to the DPU
    while ip rule del lookup "$TABLE" 2>/dev/null; do :; done
    for net in $SVC_NET; do     # one or more networks (OB: 10.99.0.0/16; DSB: each backend ClusterIP)
        ip route replace "$net" via "$DPU_IP" dev "$PF" table "$TABLE"
        ip rule add iif cni0 to "$net" lookup "$TABLE" pref "$TABLE"
    done
    # 3. pod sources unmasqueraded on PF; the DPU's own connections masqueraded elsewhere
    chain nat STRAWMAN-POST POSTROUTING
    iptables -t nat -A STRAWMAN-POST -s "$POD_NET" -o "$PF" -j ACCEPT
    iptables -t nat -A STRAWMAN-POST -s "$DPU_NET" ! -o "$PF" -j MASQUERADE
    chain filter STRAWMAN-FWD FORWARD
    iptables -A STRAWMAN-FWD -i "$PF" -j ACCEPT
    iptables -A STRAWMAN-FWD -o "$PF" -j ACCEPT
    echo "$n backend ClusterIPs to the DPU at $DPU_IP through $PF"
    bash "$0" status ;;
down)
    unchain nat STRAWMAN-PRE PREROUTING
    unchain nat STRAWMAN-POST POSTROUTING
    unchain filter STRAWMAN-FWD FORWARD
    while ip rule del lookup "$TABLE" 2>/dev/null; do :; done
    ip route flush table "$TABLE" 2>/dev/null || true
    ip addr del "$HOST_CIDR" dev "$PF" 2>/dev/null || true
    nmcli device set "$PF" managed yes 2>/dev/null || true
    echo "strawman host network removed" ;;
status)
    ip -br addr show "$PF"
    echo "NetworkManager: $(nmcli -t -f DEVICE,STATE device 2>/dev/null | grep "^$PF:" | cut -d: -f2)"
    ip rule show | grep "lookup $TABLE" || echo "no rule for table $TABLE"
    ip route show table "$TABLE"
    for c in "nat STRAWMAN-PRE" "nat STRAWMAN-POST" "filter STRAWMAN-FWD"; do
        set -- $c
        echo "== $1 $2"
        iptables -t "$1" -L "$2" -v -n -x 2>/dev/null | sed -n '3,$p' || echo "missing"
    done ;;
*) echo "usage: $0 up <services file> | down | status" >&2; exit 2 ;;
esac
