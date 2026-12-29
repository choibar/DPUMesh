#!/bin/bash
# net.sh up | down | status | irq pin <cpus> | irq restore   (on jet2's DPU, as root): the DPU side of the
# strawman's host-DPU network. The DPU's end is PF1's SF $PORT (sfnum 0, mlnx-sf.conf; its representor $SF_REP) in
# the namespace $NETNS, away from the DPU's own namespace and its other users. jet2's PF1 netdev and the SF are joined
# in the NIC's switch by two hardware rules (tc flower skip_sw: everything from the host PF1 vport to the SF, and back),
# the datapath OVS installs once it has learned a flow; the host PF1 representor $HOST_REP leaves its OVS bridge
# $BRIDGE meanwhile, so OVS puts no rules of its own there. (OVS's own path cannot be used: with no link on the
# physical port p1, no cable, the eswitch delivers nothing to or from the representors, its slow path; the hardware
# path between vports is unaffected. Measured 2026-11-17.)
#   up       the SF in the namespace at $DPU_CIDR, routes through jet2 ($HOST_IP) to the cluster's pods
#            (10.244.0.0/16), Services (10.96.0.0/12, the control plane) and $SVC_NET (dialed as such with CP=mock), the redirect of the boutique pods'
#            connections (destination $SVC_NET: one or more networks, the backend Services' ClusterIPs) to the TCP entrance (:$TCP_PORT),
#            and the two eswitch rules
#   down     the rules removed, $HOST_REP back in $BRIDGE, the SF back in the DPU's namespace, the namespace deleted
#   status   the namespace's address, routes, the redirect's counters and the rules' hardware counters
#   vf add <pod ip> <vf mac> <vfnum>   the dedicated-VF path (user goal 2026-11-20 item 2; jet2: host-vf.sh attach): a pod's
#            own VF of jet2's PF1 joined to the SF in the NIC's switch by two hardware rules (everything from the VF's vport to
#            the SF; from the SF to the VF's MAC back to the VF, ahead of the catch-all to the host PF1), and in the namespace
#            a /32 route to the pod IP on the SF with a static neighbour (the VF's MAC; no ARP: the representors' slow path
#            carries nothing, see above). The VF's representor (vfnum on PF1) leaves any OVS bridge.
#   vf flush  every VF rule and route of vf add removed (the representors' ingress qdiscs, the SF's dst_mac rules)
#   irq pin <cpus> | irq restore   the SF's interrupts on <cpus> (irqbalance stopped), or back where they were;
#            <cpus> = each:<c0>,<c1>,... puts the queues' interrupts one per CPU in turn (the control one on c0)
#   rfs on [entries] | rfs off   Receive Flow Steering on the SF's receive queues: the kernel's TCP/IP receive work of a
#            connection runs on the CPU of the thread that last read it (its pinned proxy worker) instead of the CPU of
#            the queue's interrupt (driver and GRO stay there); the global flow table (net.core.rps_sock_flow_entries,
#            0 = off, the DPU's default) and rps_flow_cnt = entries / queues per queue. off sets both back to 0.
set -eu
NETNS=${NETNS:-strawman} PORT=${PORT:-enp3s0f1s0} SF_REP=${SF_REP:-en3f1pf1sf0} HOST_REP=${HOST_REP:-pf1hpf}
BRIDGE=${BRIDGE:-ovsbr2} DPU_CIDR=${DPU_CIDR:-10.201.0.2/24}
HOST_IP=${HOST_IP:-10.201.0.1} SVC_NET=${SVC_NET:-10.99.0.0/16} TCP_PORT=${TCP_PORT:-4140}
SAVE=/tmp/strawman-irq-affinity.txt
N() { ip netns exec "$NETNS" "$@"; }
# the SF's interrupts: its auxiliary device's irqs/ (control + completion vectors)
irqs() {
    local dev
    dev=$(N readlink -f "/sys/class/net/$PORT/device" 2>/dev/null || readlink -f "/sys/class/net/$PORT/device")
    ls "$dev/irqs"
}
case "${1:-}" in
up)
    ip netns list | grep -qw "$NETNS" || ip netns add "$NETNS"
    N ip link show "$PORT" >/dev/null 2>&1 || ip link set "$PORT" netns "$NETNS"
    N ip link set lo up
    N ip link set "$PORT" up
    N ip addr replace "$DPU_CIDR" dev "$PORT"
    N ip route replace 10.244.0.0/16 via "$HOST_IP" dev "$PORT"
    N ip route replace 10.96.0.0/12 via "$HOST_IP" dev "$PORT"
    for n in $SVC_NET; do       # one or more networks (OB: 10.99.0.0/16; DSB: each backend ClusterIP)
        N ip route replace "$n" via "$HOST_IP" dev "$PORT"   # a flow dialed to its ClusterIP (CP=mock: every flow)
        N iptables -t nat -C PREROUTING -i "$PORT" -p tcp -d "$n" -j REDIRECT --to-ports "$TCP_PORT" 2>/dev/null ||
            N iptables -t nat -A PREROUTING -i "$PORT" -p tcp -d "$n" -j REDIRECT --to-ports "$TCP_PORT"
    done
    ovs-vsctl --if-exists del-port "$BRIDGE" "$HOST_REP"
    ovs-vsctl --if-exists del-port "$BRIDGE" "$SF_REP"
    for d in "$HOST_REP" "$SF_REP"; do
        ip link set "$d" up
        tc qdisc show dev "$d" ingress | grep -q ingress || tc qdisc add dev "$d" ingress
    done
    tc filter replace dev "$HOST_REP" ingress protocol all prio 2 handle 1 flower skip_sw \
        action mirred egress redirect dev "$SF_REP"
    tc filter replace dev "$SF_REP" ingress protocol all prio 2 handle 1 flower skip_sw \
        action mirred egress redirect dev "$HOST_REP"
    for d in "$HOST_REP" "$SF_REP"; do
        tc filter show dev "$d" ingress | grep -q 'in_hw' || { echo "eswitch rule on $d not in hardware" >&2; exit 1; }
    done
    bash "$0" status ;;
vf)
    vfrep() { devlink port show | awk -v n="$1" '/flavour pcivf/ && / pfnum 1 / && $0 ~ ("vfnum " n "( |$)") {for (i = 1; i <= NF; i++) if ($i == "netdev") print $(i + 1)}'; }
    case "${2:-}" in
    add)
        pip=${3:?pod ip} mac=${4:?vf mac} n=${5:?vfnum}
        rep=
        for _ in $(seq 1 50); do rep=$(vfrep "$n"); [ -n "$rep" ] && break; sleep 0.2; done    # a new VF's representor
        [ -n "$rep" ] || { echo "no representor for PF1 vfnum $n"; exit 1; }
        for b in $(ovs-vsctl list-br); do ovs-vsctl --if-exists del-port "$b" "$rep"; done
        ip link set "$rep" up
        tc qdisc show dev "$rep" ingress | grep -q ingress || tc qdisc add dev "$rep" ingress
        tc filter replace dev "$rep" ingress protocol all prio 1 handle 1 flower skip_sw \
            action mirred egress redirect dev "$SF_REP"
        h=$((n + 100))
        tc filter replace dev "$SF_REP" ingress protocol all prio 1 handle "$h" flower skip_sw dst_mac "$mac" \
            action mirred egress redirect dev "$rep"
        for d in "$rep" "$SF_REP"; do
            tc filter show dev "$d" ingress | grep -q 'not_in_hw' && { echo "eswitch rule on $d not in hardware" >&2; exit 1; }
        done
        N ip route replace "$pip/32" dev "$PORT"
        N ip neigh replace "$pip" lladdr "$mac" dev "$PORT" nud permanent
        echo "vf $n ($rep, $mac) <-> $SF_REP for $pip" ;;
    flush)
        for rep in $(devlink port show | awk '/flavour pcivf/ && / pfnum 1 / {for (i = 1; i <= NF; i++) if ($i == "netdev") print $(i + 1)}'); do
            tc qdisc del dev "$rep" ingress 2>/dev/null || true
        done
        tc filter show dev "$SF_REP" ingress 2>/dev/null | grep -q 'pref 1 ' && tc filter del dev "$SF_REP" ingress prio 1 2>/dev/null || true
        if ip netns list | grep -qw "$NETNS"; then
            N ip -o route show dev "$PORT" | awk '$1 ~ /\/32$|^[0-9.]+$/ && $0 !~ / via / {print $1}' | while read -r r; do
                N ip route del "$r" dev "$PORT" 2>/dev/null || true
            done
            N ip neigh show dev "$PORT" nud permanent | awk '{print $1}' | while read -r a; do N ip neigh del "$a" dev "$PORT"; done
        fi
        echo "vf rules flushed" ;;
    *) echo "usage: $0 vf add <pod ip> <vf mac> <vfnum> | vf flush" >&2; exit 2 ;;
    esac ;;
rfs)
    ip netns list | grep -qw "$NETNS" || { echo "no namespace $NETNS"; exit 1; }
    case "${2:-}" in
    on)  n=${3:-32768} ;;
    off) n=0 ;;
    *) echo "usage: $0 rfs on [entries] | rfs off" >&2; exit 2 ;;
    esac
    q=$(N sh -c "ls -d /sys/class/net/$PORT/queues/rx-* | wc -l")
    [ "$n" -gt 0 ] && echo "$n" > /proc/sys/net/core/rps_sock_flow_entries
    N sh -c "for f in /sys/class/net/$PORT/queues/rx-*; do echo $((n / q)) > \$f/rps_flow_cnt; done"
    [ "$n" -eq 0 ] && echo 0 > /proc/sys/net/core/rps_sock_flow_entries
    echo "RFS $2: rps_sock_flow_entries $(cat /proc/sys/net/core/rps_sock_flow_entries), rps_flow_cnt" \
         "$(N sh -c "cat /sys/class/net/$PORT/queues/rx-*/rps_flow_cnt" | sort -u | paste -sd/) on $q queues," \
         "rps_cpus $(N sh -c "cat /sys/class/net/$PORT/queues/rx-*/rps_cpus" | sort -u | paste -sd/)" ;;
down)
    if ip netns list | grep -qw "$NETNS"; then       # RFS off (a no-op when it was not on)
        N sh -c "for f in /sys/class/net/$PORT/queues/rx-*; do echo 0 > \$f/rps_flow_cnt; done" 2>/dev/null || true
    fi
    echo 0 > /proc/sys/net/core/rps_sock_flow_entries
    bash "$0" vf flush >/dev/null 2>&1 || true
    for d in "$HOST_REP" "$SF_REP"; do tc qdisc del dev "$d" ingress 2>/dev/null || true; done
    ovs-vsctl --may-exist add-port "$BRIDGE" "$HOST_REP"
    if ip netns list | grep -qw "$NETNS"; then
        N ip link set "$PORT" netns 1 2>/dev/null || true
        ip netns del "$NETNS"
    fi
    ip link set "$PORT" up 2>/dev/null || true
    echo "eswitch rules removed, namespace $NETNS removed; $BRIDGE: $(ovs-vsctl list-ports "$BRIDGE" | paste -sd' '); $PORT: $(ip -br link show "$PORT" 2>/dev/null | awk '{print $2}')" ;;
status)
    ip netns list | grep -qw "$NETNS" || { echo "no namespace $NETNS"; exit 1; }
    N ip -br addr show "$PORT"
    N ip route
    N iptables -t nat -L PREROUTING -v -n -x | sed -n '3,$p'
    for d in "$HOST_REP" "$SF_REP"; do
        echo "eswitch rule $d: $(tc -s filter show dev "$d" ingress | grep -oE 'to device [^)]+|Sent hardware [0-9]+ bytes [0-9]+ pkt|not_in_hw' | paste -sd' ')"
    done
    for rep in $(devlink port show | awk '/flavour pcivf/ && / pfnum 1 / {for (i = 1; i <= NF; i++) if ($i == "netdev") print $(i + 1)}'); do
        tc filter show dev "$rep" ingress 2>/dev/null | grep -q flower || continue
        echo "eswitch rule $rep: $(tc -s filter show dev "$rep" ingress | grep -oE 'to device [^)]+|Sent hardware [0-9]+ bytes [0-9]+ pkt|not_in_hw' | paste -sd' ')"
    done
    echo "SF dst_mac rules: $(tc -s filter show dev "$SF_REP" ingress | grep -cE 'dst_mac') ($(tc -s filter show dev "$SF_REP" ingress | grep -oE 'Sent hardware [0-9]+ bytes [0-9]+ pkt' | paste -sd';'))"
    echo "SF interrupts: $(irqs | paste -sd, -)" ;;
irq)
    case "${2:-}" in
    pin)
        cpus=${3:?cpus}
        [ -f "$SAVE" ] || for i in $(irqs); do echo "$i $(cat /proc/irq/$i/smp_affinity_list)"; done > "$SAVE"
        systemctl stop irqbalance
        case $cpus in
        each:*)     # one CPU per interrupt in turn: the control vector and the first queue's on the first CPU
            IFS=, read -r -a each <<< "${cpus#each:}"
            n=0
            for i in $(irqs); do
                grep -qE "^ *$i:.*_ctrl" /proc/interrupts && c=${each[0]} || { c=${each[$((n % ${#each[@]}))]}; n=$((n + 1)); }
                echo "$c" > /proc/irq/$i/smp_affinity_list
            done ;;
        *) for i in $(irqs); do echo "$cpus" > /proc/irq/$i/smp_affinity_list; done ;;
        esac
        echo "SF interrupts on CPUs: $(for i in $(irqs); do echo -n "$i:$(cat /proc/irq/$i/smp_affinity_list) "; done)" ;;
    restore)
        [ -f "$SAVE" ] && while read -r i a _; do echo "$a" > /proc/irq/$i/smp_affinity_list; done < "$SAVE"
        rm -f "$SAVE"
        systemctl start irqbalance ;;
    *) echo "usage: $0 irq pin <cpus> | irq restore" >&2; exit 2 ;;
    esac ;;
*) echo "usage: $0 up | down | status | vf add <pod ip> <vf mac> <vfnum> | vf flush | irq pin <cpus> | irq restore | rfs on [entries] | rfs off" >&2; exit 2 ;;
esac
