#!/bin/bash
# node2n.sh CMD [ARGS]: what the two-node runs do as root on ONE node. lib2n.sh's on_node runs it on NODE_A
# with sudo and on NODE_B through ssh (the script text goes over stdin), so both nodes get the same steps.
#
#   knobs-show                 this node's CPU settings on one line (what every report's settings table states)
#   knobs-set                  C6 and C6P disabled on every online CPU (POLL, C1, C1E stay); uncore min = max
#   knobs-restore              C6 and C6P enabled; uncore back to its boot values
#   state DEV                  what a mesh install may change on the node (cilium.sh host_state)
#   netd                       the CNI configuration files and the plugins of each
#   envoy                      cilium-envoy's --concurrency and its worker threads
#   clean-ambient              what istio-cni leaves (ambient.sh restore, the node part)
#   clean-cilium DEV HAD_TC    what the Cilium agent leaves (cilium.sh restore, the node part); HAD_TC=1 when
#                              DEV had tc filters before the install (they are then left alone)
# Core frequency is not set here: NODE_A's is set by cpu.sh (as in every earlier run), NODE_B's by its boot
# service cpufreq-pin; knobs-show prints both so run_2n.sh can refuse to start when a node is not at 2.3 GHz.
set -uo pipefail
C=/sys/devices/system/cpu
U=$C/intel_uncore_frequency
NETD=/etc/cni/net.d
cmd=${1:-knobs-show}
[ $# -gt 0 ] && shift

deep() {        # deep 0|1: enable (0) or disable (1) the idle states named C6 and C6P on every CPU
    local s
    for s in $C/cpu[0-9]*/cpuidle/state[0-9]*; do
        case $(cat $s/name 2>/dev/null) in C6|C6P) echo $1 > $s/disable ;; esac
    done
}
deep_show() {   # "<disabled states>/<C6+C6P states> disabled, <entries> entries so far"
    local s n=0 off=0 use=0
    for s in $C/cpu[0-9]*/cpuidle/state[0-9]*; do
        case $(cat $s/name 2>/dev/null) in C6|C6P) n=$((n + 1)); off=$((off + $(cat $s/disable))); use=$((use + $(cat $s/usage))) ;; esac
    done
    echo "$off/$n disabled, $use entries"
}
clean_ipt() {   # drop Cilium's jump rules and CILIUM_* chains (nft and legacy backends)
    local ipt t ch r
    for ipt in iptables iptables-legacy; do
        command -v $ipt >/dev/null || continue
        for t in filter nat mangle raw; do
            { $ipt -t $t -S 2>/dev/null | grep -- '^-A .*cilium-feeder' || true; } | sed 's/^-A/-D/' | while read -r r; do
                eval "$ipt -t $t $r"; done
            for ch in $($ipt -t $t -S 2>/dev/null | awk '/^-N CILIUM/{print $2}'); do $ipt -t $t -F "$ch"; done
            for ch in $($ipt -t $t -S 2>/dev/null | awk '/^-N CILIUM/{print $2}'); do $ipt -t $t -X "$ch"; done
        done
    done
}

case $cmd in
knobs-set)
    deep 1
    for d in $U/uncore0*; do cat $d/max_freq_khz > $d/min_freq_khz; done ;;
knobs-restore)
    deep 0
    for d in $U/uncore0*; do cat $d/initial_min_freq_khz > $d/min_freq_khz; cat $d/initial_max_freq_khz > $d/max_freq_khz; done ;;
knobs-show) ;;
state)
    DEV=$1
    echo "== links"; ip -br link | awk '{print $1}' | sort
    echo "== $DEV tc"; tc filter show dev $DEV ingress; tc filter show dev $DEV egress
    echo "== $DEV bpf"; bpftool net show dev $DEV 2>&1
    echo "== iptables"; for t in filter nat mangle raw; do echo "$t $(iptables -t $t -S | wc -l)"; done
    echo "== ip rule"; ip rule
    echo "== routes"; ip route
    echo "== netd"; ls $NETD
    exit 0 ;;
netd)
    for f in $NETD/*; do echo "$(hostname) $f: $(grep -o '"type": *"[a-z-]*"' "$f" | tr '\n' ' ')"; done
    exit 0 ;;
envoy)
    echo "$(hostname) cilium-envoy: $(ps -o args= -C cilium-envoy | grep -o -- '--concurrency [0-9]*' | head -1)" \
         "worker threads $(for p in $(pgrep -x cilium-envoy); do ps -L -p $p -o comm= | grep -c '^wrk:worker'; done | tr '\n' ' ')"
    exit 0 ;;
clean-ambient)
    if grep -q istio-cni $NETD/10-flannel.conflist; then
        echo "$(hostname): istio-cni still in 10-flannel.conflist: removing it"
        python3 -c '
import json, sys
c = json.load(open(sys.argv[1])); c["plugins"] = [p for p in c["plugins"] if p.get("type") != "istio-cni"]
print(json.dumps(c, indent=2))' $NETD/10-flannel.conflist > /tmp/10-flannel.conflist.$$ &&
            install -m 644 /tmp/10-flannel.conflist.$$ $NETD/10-flannel.conflist
        rm -f /tmp/10-flannel.conflist.$$
    fi
    rm -f /opt/cni/bin/istio-cni
    echo "$(hostname) $NETD: $(ls $NETD | tr '\n' ' ')| plugins: $(grep -o '"type": *"[a-z-]*"' $NETD/10-flannel.conflist | tr '\n' ' ')" \
         "| iptables ISTIO rules left: $(iptables-save | grep -c ISTIO || true)"
    exit 0 ;;
clean-cilium)
    DEV=$1 HAD_TC=${2:-0}
    if [ -e $NETD/05-cilium.conflist ]; then echo "$(hostname) left: $NETD/05-cilium.conflist, removing"; rm -f $NETD/05-cilium.conflist; fi
    for f in $NETD/*.cilium_bak; do
        if [ -e "$f" ]; then echo "$(hostname) renamed: $f, putting back"; mv "$f" "${f%.cilium_bak}"; fi
    done
    rm -f /opt/cni/bin/cilium-cni
    for l in cilium_host lxc_health; do
        if ip link show $l >/dev/null 2>&1; then ip link del $l; fi
    done
    clean_ipt
    if [ "$HAD_TC" != 1 ]; then      # no filter there before the install: what is there now is Cilium's
        if tc filter show dev $DEV ingress | grep -q cil; then tc filter del dev $DEV ingress; fi
        if tc filter show dev $DEV egress | grep -q cil; then tc filter del dev $DEV egress; fi
    fi
    # the L7 proxy's rules: fwmark rules to tables 2004/2005, and the local table's rule moved from priority 0 to 100
    for p in $(ip rule | awk -F: '/lookup 200[45]/{print $1}'); do ip rule del pref "$p"; done
    for t in 2004 2005; do ip route flush table $t 2>/dev/null || true; done
    if ip rule | grep -q '^100:.*lookup local' && ! ip rule | grep -q '^0:.*lookup local'; then
        ip rule add pref 0 lookup local && ip rule del pref 100 lookup local
    fi
    # pinned programs and maps; the run directory holds a cgroup2 mount of the agent's, unmounted first
    # (never rm -rf /run/cilium while it is mounted)
    rm -rf /sys/fs/bpf/cilium /sys/fs/bpf/tc/globals/cilium_* 2>/dev/null || true
    if awk '$2 == "/run/cilium/cgroupv2"' /proc/self/mounts | grep -q .; then umount /run/cilium/cgroupv2; fi
    if ! awk '$2 ~ "^/run/cilium(/|$)"' /proc/self/mounts | grep -q .; then rm -rf /run/cilium; fi
    echo "$(hostname) left: links [$(ip -br link | awk '/cilium/{print $1}' | tr '\n' ' ')] iptables CILIUM [$(iptables-save | grep -c CILIUM || true)]" \
         "$DEV tc [$(tc filter show dev $DEV ingress; tc filter show dev $DEV egress)] bpffs [$(ls /sys/fs/bpf/tc/globals 2>/dev/null | grep -c cilium || true)]"
    exit 0 ;;
*) echo "node2n.sh: unknown command $cmd" >&2; exit 2 ;;
esac
last=$(awk -F'[-,]' '{print $NF}' $C/online)
echo "$(hostname) kernel $(uname -r) smt=$(cat $C/smt/control) online=$(cat $C/online) no_turbo=$(cat $C/intel_pstate/no_turbo)" \
     "gov=$(cat $C/cpu0/cpufreq/scaling_governor) freq=$(cat $C/cpu0/cpufreq/scaling_min_freq)-$(cat $C/cpu0/cpufreq/scaling_max_freq)" \
     "cpu${last}=$(cat $C/cpu$last/cpufreq/scaling_min_freq)-$(cat $C/cpu$last/cpufreq/scaling_max_freq)" \
     "uncore=$(for d in $U/uncore0*; do echo -n "$(cat $d/min_freq_khz)-$(cat $d/max_freq_khz) "; done)" \
     "C6/C6P: $(deep_show) thp=$(grep -o '\[[a-z]*\]' /sys/kernel/mm/transparent_hugepage/enabled)" \
     "irqbalance=$(systemctl is-active irqbalance 2>/dev/null || true)"
