#!/bin/bash
# net-sf1.sh up | down | status | irq pin <cpus> | irq restore   (jet1's DPU, as root; nodpainter-20261208): the DPU side of
# this set's control plane path on jet1, as intra's net.sh but on an SF of our own: PF1's sfnum 0 sits in another user's
# namespace, so a second DPU SF (controller 0, pfnum 1, sfnum 1, MAC $MAC) goes into namespace $NETNS at 10.202.0.2/24,
# routes through jet1 (10.202.0.1 on ens4f1np1, static neighbours both ways: ARP broadcasts from the host PF1 reach only
# the other user's SF). Two NIC switch rules: the host PF1 vport (pf1hpf) to our SF for our MAC only (prio 1, ahead of the
# other user's catch-all at prio 2), our SF's representor to pf1hpf. down removes only what up added.
set -eu
NETNS=${NETNS:-nodpainter} PCI=0000:03:00.1 SFNUM=1 MAC=02:d0:01:00:01:4e HOST_MAC=64:31:36:a4:f2:ef
DPU_CIDR=10.202.0.2/24 HOST_IP=10.202.0.1 HOST_REP=pf1hpf
M=/opt/mellanox/iproute2/sbin/mlxdevm
SAVE=/tmp/nodpainter-sf1-irq-affinity.txt
port() { $M port show 2>/dev/null | awk -v s=$SFNUM '/flavour pcisf controller 0 pfnum 1 / && $0 ~ ("sfnum " s " ") {sub(/:$/, "", $1); print $1; exit}'; }
rep() { $M port show 2>/dev/null | awk -v s=$SFNUM '/flavour pcisf controller 0 pfnum 1 / && $0 ~ ("sfnum " s " ") {for (i = 1; i < NF; i++) if ($i == "netdev") print $(i + 1); exit}'; }
sfdev() {    # the SF's own netdev (root or our namespace), by its MAC
    for d in /sys/class/net/*; do [ "$(cat $d/address 2>/dev/null)" = "$MAC" ] && { basename $d; return; }; done
    ip netns list | grep -qw "$NETNS" && ip netns exec "$NETNS" sh -c "for d in /sys/class/net/*; do [ \"\$(cat \$d/address)\" = \"$MAC\" ] && basename \$d; done"
    true    # an assignment from this function must not end the script (set -e) when nothing matched last
}
N() { ip netns exec "$NETNS" "$@"; }
case "${1:-}" in
up)
    if [ -z "$(port)" ]; then $M port add pci/$PCI flavour pcisf pfnum 1 sfnum $SFNUM > /dev/null; fi
    # hw_addr can only be set while the function is inactive: configure a new or inactive SF only
    $M port show "$(port)" 2>/dev/null | grep -q "state active" || $M port function set "$(port)" hw_addr $MAC trust off state active
    # a new SF's auxiliary device starts on the configuration driver: move it to mlx5_core.sf, which makes its netdev
    for _ in $(seq 1 50); do
        a=$(for d in /sys/bus/auxiliary/devices/mlx5_core.sf.*; do [ "$(cat $d/sfnum 2>/dev/null)" = $SFNUM ] && [ "$(basename "$(dirname "$(readlink -f $d)")")" = $PCI ] && basename $d; done | head -1)
        [ -n "$a" ] && break; sleep 0.2
    done
    if [ -n "$a" ] && [ "$(basename "$(readlink /sys/bus/auxiliary/devices/$a/driver)")" = mlx5_core.sf_cfg ]; then
        echo "$a" > /sys/bus/auxiliary/drivers/mlx5_core.sf_cfg/unbind
        echo "$a" > /sys/bus/auxiliary/drivers/mlx5_core.sf/bind
    fi
    for _ in $(seq 1 100); do [ -n "$(sfdev)" ] && [ -n "$(rep)" ] && break; sleep 0.2; done
    dev=$(sfdev) r=$(rep)
    [ -n "$dev" ] && [ -n "$r" ] || { echo "SF sfnum $SFNUM: no netdev ($dev) or representor ($r)"; exit 1; }
    ip netns list | grep -qw "$NETNS" || ip netns add "$NETNS"
    N ip link show "$dev" > /dev/null 2>&1 || ip link set "$dev" netns "$NETNS"
    N ip link set lo up; N ip link set "$dev" up
    N ip addr replace $DPU_CIDR dev "$dev"
    N ip neigh replace $HOST_IP lladdr $HOST_MAC dev "$dev" nud permanent
    N ip route replace 10.244.0.0/16 via $HOST_IP dev "$dev"
    N ip route replace 10.96.0.0/12 via $HOST_IP dev "$dev"
    for b in $(ovs-vsctl list-br); do ovs-vsctl --if-exists del-port "$b" "$r"; done
    ip link set "$r" up
    tc qdisc show dev "$r" ingress | grep -q ingress || tc qdisc add dev "$r" ingress
    tc filter replace dev "$r" ingress protocol all prio 2 handle 1 flower skip_sw action mirred egress redirect dev $HOST_REP
    tc filter replace dev $HOST_REP ingress protocol all prio 1 handle 77 flower skip_sw dst_mac $MAC action mirred egress redirect dev "$r"
    for d in "$r" $HOST_REP; do tc filter show dev "$d" ingress | grep -q not_in_hw && { echo "eswitch rule on $d not in hardware"; exit 1; }; done
    echo "SF sfnum $SFNUM ($dev, $r, $MAC) in $NETNS at $DPU_CIDR via $HOST_IP" ;;
down)
    r=$(rep)
    tc filter del dev $HOST_REP ingress prio 1 handle 77 flower 2>/dev/null || true
    [ -n "$r" ] && tc qdisc del dev "$r" ingress 2>/dev/null || true
    if ip netns list | grep -qw "$NETNS"; then
        dev=$(sfdev); [ -n "$dev" ] && N ip link set "$dev" netns 1 2>/dev/null || true
        ip netns del "$NETNS"
    fi
    p=$(port); if [ -n "$p" ]; then $M port function set "$p" state inactive 2>/dev/null || true; $M port del "$p"; fi
    echo "SF sfnum $SFNUM removed, rules removed, namespace $NETNS removed" ;;
status)
    echo "port $(port) rep $(rep) dev $(sfdev)"; N ip -br addr 2>/dev/null; N ip route 2>/dev/null
    tc filter show dev $HOST_REP ingress | grep -E "pref 1 |dst_mac|in_hw" | head -4 ;;
irq)
    dev=$(sfdev); sys=$(N readlink -f /sys/class/net/$dev/device 2>/dev/null)
    case "${2:-}" in
    pin) [ -f $SAVE ] || for i in $(ls $sys/irqs); do echo "$i $(cat /proc/irq/$i/smp_affinity_list)"; done > $SAVE
         for i in $(ls $sys/irqs); do echo "${3:?cpus}" > /proc/irq/$i/smp_affinity_list; done; echo "SF interrupts $(ls $sys/irqs | paste -sd,) on $3" ;;
    restore) [ -f $SAVE ] && while read -r i a; do echo "$a" > /proc/irq/$i/smp_affinity_list; done < $SAVE; rm -f $SAVE; echo "SF interrupts restored" ;;
    esac ;;
*) echo "usage: $0 up | down | status | irq pin <cpus> | irq restore" >&2; exit 2 ;;
esac
