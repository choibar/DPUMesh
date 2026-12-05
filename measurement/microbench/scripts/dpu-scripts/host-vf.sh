#!/bin/bash
# host-vf.sh create <n> | attach <ns> <pod> <vf> <services file> | list | remove   (on jet2, as root): the strawman's
# dedicated-VF path (user goal 2026-11-20 item 2). Instead of jet2's kernel forwarding a pod's connection (veth, cni0,
# netfilter, policy routing, PF1), each meshed pod gets one SR-IOV VF of the BlueField PF1 ($PF) in its own network
# namespace; the pod's connections to the backend ClusterIPs leave through that VF straight into the NIC's switch, where
# the DPU's hardware rules (net.sh vf add) deliver them to the DPU proxy's SF, and back. Only the pod's own TCP/IP stack
# and the VF driver remain on the host.
#   create <n>  n VFs on $PF (sriov_numvfs; NetworkManager keeps its hands off them); prints "<index> <vf netdev> <mac>"
#               per VF (index = the vfnum of its representor on the DPU)
#   attach <ns> <pod> <vf> <services file>
#               moves <vf> into the pod's network namespace and sets it up there: the pod IP as a /32 on the VF (the DPU
#               proxy dials the pod at it), the DPU's address $DPU_IP on-link through the VF with a static neighbour
#               ($SF_MAC: the DPU SF's MAC, no ARP), and a /32 route via the DPU for each ClusterIP of the services file
#               (mk_dpucp.py workloads: "<ClusterIP> <workload>" per line) with the pod IP as source. The pod's eth0 and
#               its default route stay: everything else (kubelet probes, the load generator, redis/databases) is as before.
#               Prints "<pod ip> <vf mac> <vf> <routes>"
#   ready <ns> <pod> <vf>  marks the VF (alias dmesh-ready): the pod's init container vf-wait then lets the app start, so
#               no connection of the app is ever opened before its routes exist (vfpath.py sets the DPU's rules first)
#   counters <ns>  per pod and interface: tx/rx packets and bytes, alias (the evidence that the calls used the VFs)
#   list        the VFs with their namespace (pid) and MAC
#   remove      sriov_numvfs back to 0 (a VF still inside a pod returns to jet2 when the pod's namespace goes)
set -eu
# run as root through sudo: kubectl reads the cluster from jukebox's kubeconfig
export KUBECONFIG=${KUBECONFIG:-/home/jukebox/.kube/config}
PF=${PF:-ens4f1np1} DPU_IP=${DPU_IP:-10.201.0.2}
dev=/sys/class/net/$PF/device
podpid() {  # a process of the pod (its sandbox or a container; all share the pod's network namespace), whatever state its
            # containers are in: the first pid of a scope under the pod's cgroup slice (jet2 has no crictl)
    local uid d f p
    uid=$(kubectl -n "$1" get pod "$2" -o jsonpath='{.metadata.uid}')
    [ -n "$uid" ] || return 1
    d=$(find /sys/fs/cgroup/kubepods.slice -maxdepth 3 -type d -name "*pod${uid//-/_}.slice" | head -1)
    [ -n "$d" ] || return 1
    for f in "$d"/*/cgroup.procs; do
        p=$(head -1 "$f" 2>/dev/null)
        [ -n "$p" ] && { echo "$p"; return 0; }
    done
    return 1
}
vfs() {     # the VF netdevs of PF in jet2's namespace: "<index> <netdev>"
    for v in "$dev"/virtfn*; do
        [ -e "$v" ] || continue
        i=${v##*virtfn}
        n=$(ls "$v/net" 2>/dev/null | head -1)
        echo "$i ${n:--}"
    done | sort -n
}
case "${1:-}" in
create)
    n=${2:?n}
    cur=$(cat "$dev/sriov_numvfs")
    if [ "$cur" != "$n" ]; then
        [ "$cur" = 0 ] || echo 0 > "$dev/sriov_numvfs"
        echo "$n" > "$dev/sriov_numvfs"
    fi
    for _ in $(seq 1 50); do [ "$(vfs | awk '$2 != "-"' | wc -l)" -ge "$n" ] && break; sleep 0.2; done
    vfs | while read -r i nd; do
        [ "$nd" = - ] && continue
        nmcli device set "$nd" managed no 2>/dev/null || true
        echo "$i $nd $(cat /sys/class/net/$nd/address)"
    done ;;
attach)
    ns=${2:?ns} pod=${3:?pod} vf=${4:?vf netdev} svcs=${5:?services file}
    : "${SF_MAC:?the MAC of the DPU SF}"
    pid=$(podpid "$ns" "$pod")
    pip=$(kubectl -n "$ns" get pod "$pod" -o jsonpath='{.status.podIP}')
    [ -n "$pid" ] && [ -n "$pip" ] || { echo "no sandbox or IP for $ns/$pod"; exit 1; }
    mac=$(cat /sys/class/net/$vf/address)
    ip link set "$vf" netns "$pid"
    N() { nsenter -t "$pid" -n "$@"; }
    N ip link set "$vf" up
    N ip addr replace "$pip/32" dev "$vf"
    N ip route replace "$DPU_IP/32" dev "$vf" src "$pip"
    N ip neigh replace "$DPU_IP" lladdr "$SF_MAC" dev "$vf" nud permanent
    k=0
    while read -r ip _; do
        [ -n "$ip" ] || continue
        N ip route replace "$ip/32" via "$DPU_IP" dev "$vf" src "$pip"
        k=$((k + 1))
    done < "$svcs"
    echo "$pip $mac $vf $k" ;;
ready)      # the pod's init container (vf-wait) waits for this mark on any of its interfaces, then the app starts
    ns=${2:?ns} pod=${3:?pod} vf=${4:?vf netdev}
    pid=$(podpid "$ns" "$pod")
    nsenter -t "$pid" -n ip link set "$vf" alias dmesh-ready
    echo "$ns/$pod $vf ready" ;;
counters)   # per pod and interface: tx/rx packets and bytes, alias (the evidence that the calls used the VFs). Read inside the
            # pod's network namespace from /proc/net/dev and `ip link` (sysfs under nsenter -n still shows jet2's devices)
    ns=${2:?ns}
    for pod in $(kubectl -n "$ns" get pods -o jsonpath='{.items[*].metadata.name}'); do
        pid=$(podpid "$ns" "$pod" 2>/dev/null) || continue
        [ -n "$pid" ] || continue
        nsenter -t "$pid" -n sh -c 'sed -n "3,\$p" /proc/net/dev | tr ":" " " | while read -r n rb rp _ _ _ _ _ _ tb tp _; do
            [ "$n" = lo ] && continue
            a=$(ip -o link show dev "$n" 2>/dev/null | grep -o "alias [^ ]*" | cut -d" " -f2)
            echo "'"$pod"' $n $tp $rp $tb $rb $a"; done'
    done ;;
list)
    vfs | while read -r i nd; do
        echo "vf$i ${nd} $([ "$nd" != - ] && cat /sys/class/net/$nd/address)"
    done
    echo "numvfs $(cat "$dev/sriov_numvfs") / total $(cat "$dev/sriov_totalvfs")" ;;
remove)
    echo 0 > "$dev/sriov_numvfs"
    echo "numvfs $(cat "$dev/sriov_numvfs")" ;;
*) echo "usage: $0 create <n> | attach <ns> <pod> <vf> <services file> | ready <ns> <pod> <vf> | counters <ns> | list | remove" >&2; exit 2 ;;
esac
