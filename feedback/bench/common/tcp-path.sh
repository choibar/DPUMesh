#!/bin/bash
# The TCP path of the strawmen: a Pod's connection leaves the host through an SF of its own
# and the kernel on the Arm cores redirects it to the proxy's port 4140. On the host.
#
#   tcp-path.sh up [pairs]   up to 16 pairs of network namespaces, bench-s<i> for servers and
#                            bench-c<i> for clients, each with one SF of PF1; with more pairs
#                            of Pods than that, Pods share them
#   tcp-path.sh pods <namespace> <label selector> <Service address...>
#                            the same for Pods of the cluster on this node: each gets an SF, and its
#                            connections to those addresses take it. PROXIES=<n>: they are given in turn
#                            to n proxies, on ports 4140, 4141, ...
#   tcp-path.sh down
#
# Server n is 10.99.1.<n>, client n 10.99.2.<n>. It needs the SFs of deploy/scripts/create-sfs.sh
# (-p 1 -s 32 -o 100 -R), idle. NIC rules join them to the DPU's own SF, in the DPU's
# namespace "strawman"; neither the host's nor the DPU's bridges take part.
set -euo pipefail
source "$(dirname "$0")/rig.sh"
SF_NAME=${SF_NAME:-enpbs0f1s} SF_FIRST=${SF_FIRST:-100}     # the SFs' netdevs on the host
REP_NAME=${REP_NAME:-en3f1c1pf1sf}                          # their representors on the DPU
DPU_SF=${DPU_SF:-enp3s0f1s0} DPU_SF_REP=${DPU_SF_REP:-en3f1pf1sf0} # the DPU's end
DPU_IP=10.201.0.2

trap 'rm -f "/tmp/tcp-path.$$"' EXIT # the Pods, their SFs and MAC addresses, for the DPU
root() { { cat "$RIG_PW"; cat; } | sudo -k -S -p '' "$@"; }
root_on_dpu() { { cat "$RIG_PW"; cat; } | ssh -o BatchMode=yes "$DPU" "sudo -S -p '' $*"; }

down() {
    root bash -s "$SF_NAME" <<'HOST'
for ns in $(ip netns list | awk '/^bench-[sc][0-9]/ { print $1 }'); do
    for dev in $(ip netns exec "$ns" ls /sys/class/net | grep -v '^lo$'); do ip netns exec "$ns" ip link set "$dev" netns 1; done
    ip netns del "$ns"
done
for ns in $(ls /run/netns | grep '^cni-'); do
    for dev in $(ip netns exec "$ns" ip -br link show | awk -v name="^$1" '$1 ~ name { print $1 }'); do
        ip netns exec "$ns" ip link set "$dev" alias ""
        ip netns exec "$ns" ip link set "$dev" netns 1
    done
done
HOST
    root_on_dpu bash -s "$DPU_SF" "$DPU_SF_REP" "$REP_NAME" <<'ARM'
for rep in "$2" $(ls /sys/class/net | grep "^$3"); do tc qdisc del dev "$rep" ingress 2>/dev/null; done
if ip netns list | grep -qw strawman; then
    ip netns exec strawman ip addr flush dev "$1"
    ip netns exec strawman ip link set "$1" netns 1
    ip netns del strawman
fi
ip link set "$1" up
ARM
}

up() {
    local pairs=$1 mac
    down
    mac=$(ssh "$DPU" cat "/sys/class/net/$DPU_SF/address")
    # One line per SF: its representor, its MAC, the addresses behind it.
    root bash -s "$pairs" "$SF_NAME" "$SF_FIRST" "$DPU_IP" "$mac" "$REP_NAME" <<'HOST' >"/tmp/tcp-path.$$"
set -eu
pairs=$1 name=$2 first=$3 dpu_ip=$4 dpu_mac=$5 rep=$6
spaces=$((pairs < 16 ? pairs : 16)) sf=$first
for kind in s1 c2; do
    for i in $(seq 0 $((spaces - 1))); do
        ns=bench-${kind%?}$i dev=$name$sf addresses=
        ip netns add "$ns"
        ip link set "$dev" netns "$ns"
        in_ns() { ip netns exec "$ns" "$@"; }
        in_ns ip link set lo up
        in_ns ip link set "$dev" up
        for n in $(seq $((i + 1)) "$spaces" "$pairs"); do
            in_ns ip addr add "10.99.${kind#?}.$n/32" dev "$dev"
            addresses="$addresses 10.99.${kind#?}.$n"
        done
        in_ns ip route add "$dpu_ip/32" dev "$dev"
        in_ns ip neigh replace "$dpu_ip" lladdr "$dpu_mac" dev "$dev" nud permanent
        in_ns ip route add default via "$dpu_ip" dev "$dev" src "10.99.${kind#?}.$((i + 1))"
        echo "$rep$sf $(in_ns cat "/sys/class/net/$dev/address")$addresses"
        sf=$((sf + 1))
    done
done
HOST
    join_on_dpu
}

pods() {
    local namespace=$1 selector=$2 mac ips
    shift 2
    down
    for _ in $(seq 120); do # an address means that the Pod's network namespace exists
        ips=$(kubectl get pods -n "$namespace" -l "$selector" -o jsonpath='{range .items[*]}{.status.podIP}/{"\n"}{end}')
        ! grep -q '^/' <<<"$ips" || { sleep 1; continue; }
        break
    done
    ips=${ips//\//}
    mac=$(ssh "$DPU" cat "/sys/class/net/$DPU_SF/address")
    root bash -s "$SF_NAME" "$SF_FIRST" "$DPU_IP" "$mac" "$REP_NAME" "$(paste -sd' ' <<<"$ips")" "$*" <<'HOST' >"/tmp/tcp-path.$$"
set -eu
sf=$2 dpu_ip=$3 dpu_mac=$4
for ip in $6; do
    ns=
    for n in $(ls /run/netns | grep '^cni-'); do
        if ip netns exec "$n" ip -o addr show | grep -qwF "$ip"; then ns=$n; fi
    done
    [ -n "$ns" ] || { echo "no network namespace has $ip" >&2; exit 1; }
    dev=$1$sf
    ip link set "$dev" netns "$ns"
    in_ns() { ip netns exec "$ns" "$@"; }
    in_ns ip link set "$dev" up
    in_ns ip route add "$dpu_ip/32" dev "$dev" src "$ip"
    in_ns ip neigh replace "$dpu_ip" lladdr "$dpu_mac" dev "$dev" nud permanent
    for service in $7; do in_ns ip route add "$service/32" via "$dpu_ip" dev "$dev" src "$ip"; done
    echo "$5$sf $(in_ns cat "/sys/class/net/$dev/address") $ip"
    sf=$((sf + 1))
done
HOST
    join_on_dpu
    # The Pods' first container waits for this mark.
    root bash -s "$SF_NAME" <<'HOST'
for ns in $(ls /run/netns | grep '^cni-'); do
    for dev in $(ip netns exec "$ns" ip -br link show | awk -v name="^$1" '$1 ~ name { print $1 }'); do
        ip netns exec "$ns" ip link set "$dev" alias dmesh-ready
    done
done
HOST
}

join_on_dpu() { # the DPU's end, from the list of SFs
    root_on_dpu "bash -c '$(cat <<'ARM'
set -eu
dev=$0 up=$1 ip=$2 proxies=$3 number=100
ip netns add strawman
ip link set "$dev" netns strawman
in_ns() { ip netns exec strawman "$@"; }
in_ns ip link set lo up
in_ns ip link set "$dev" up
in_ns ip addr replace "$ip/24" dev "$dev"
for i in $(seq 0 $((proxies - 1))); do
    in_ns iptables -t nat -A PREROUTING -i "$dev" -p tcp ! -d "$ip" -m statistic --mode nth --every $((proxies - i)) --packet 0 \
        -j REDIRECT --to-ports $((4140 + i))
done
ip link set "$up" up
tc qdisc add dev "$up" ingress
while read -r rep mac addresses; do
    ip link set "$rep" up
    tc qdisc add dev "$rep" ingress
    tc filter add dev "$rep" ingress protocol all prio 1 flower skip_sw action mirred egress redirect dev "$up"
    tc filter add dev "$up" ingress protocol all prio 1 handle $number flower skip_sw dst_mac "$mac" action mirred egress redirect dev "$rep"
    for address in $addresses; do
        in_ns ip route replace "$address/32" dev "$dev"
        in_ns ip neigh replace "$address" lladdr "$mac" dev "$dev" nud permanent
    done
    number=$((number + 1))
done
echo "TCP path: $((number - 100)) SFs behind $ip"
ARM
)' $DPU_SF $DPU_SF_REP $DPU_IP ${PROXIES:-1}" <"/tmp/tcp-path.$$"
}

case ${1:-} in
up) up "${2:-1}" ;;
pods) pods "${@:2}" ;;
down) down ;;
*) echo "usage: $0 up [pairs] | pods <namespace> <selector> <address...> | down" >&2; exit 2 ;;
esac
