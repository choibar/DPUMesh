#!/bin/bash
# lg2n.sh CMD [ARGS]: what the two-node runs do as root on the load generator's machine when it is a third
# machine, not a cluster node (run_2n.sh LG=...; the script text goes over ssh's stdin, as node2n.sh).
#
#   show                   the machine's CPU settings, its route to NET and its load, on one line
#   state                  "GOVERNOR MIN_KHZ MAX_KHZ NO_TURBO" of cpu0 (what restore takes)
#   set KHZ                turbo off, every CPU's governor performance and its frequency range KHZ-KHZ
#   restore GOV MIN MAX NO_TURBO   the values state printed, on every CPU
#   route-add NET VIA DEV  NET (the frontends' ClusterIPs) through the cluster node VIA on DEV: that node's
#                          kube-proxy forwards to the frontend pods, as it does for a client on the node
#   route-del NET VIA      the route removed, only if it is the one route-add made
#   tw-state | tw-set V    net.ipv4.tcp_tw_reuse: print it | set it (wrk2 opens thousands of connections per point and
#                          the earlier points' TIME_WAIT ports run out; jet1, the one-node sets' load generator, has 1)
# Only core frequency is fixed here (the load generator is not measured). SMT is reported, not changed, when the
# machine has one thread per core.
set -uo pipefail
C=/sys/devices/system/cpu
cmd=${1:-show}
[ $# -gt 0 ] && shift
NET=10.99.0.0/24
case $cmd in
state) echo "$(cat $C/cpu0/cpufreq/scaling_governor) $(cat $C/cpu0/cpufreq/scaling_min_freq) $(cat $C/cpu0/cpufreq/scaling_max_freq) $(cat $C/intel_pstate/no_turbo)"; exit 0 ;;
set)
    echo 1 > $C/intel_pstate/no_turbo
    for c in $C/cpu[0-9]*/cpufreq; do
        echo performance > $c/scaling_governor
        echo "$1" > $c/scaling_max_freq; echo "$1" > $c/scaling_min_freq; echo "$1" > $c/scaling_max_freq
    done ;;
restore)
    for c in $C/cpu[0-9]*/cpufreq; do
        echo "$2" > $c/scaling_min_freq; echo "$3" > $c/scaling_max_freq; echo "$2" > $c/scaling_min_freq
        echo "$1" > $c/scaling_governor
    done
    echo "$4" > $C/intel_pstate/no_turbo
    for c in $C/cpu[0-9]*/cpufreq; do echo "$3" > $c/scaling_max_freq; done ;;
tw-state) sysctl -n net.ipv4.tcp_tw_reuse; exit 0 ;;
tw-set) sysctl -qw net.ipv4.tcp_tw_reuse="$1" ;;
route-add) NET=$1; ip route replace "$1" via "$2" dev "$3" ;;
route-del) NET=$1; if ip route show "$1" | grep -q "via $2 "; then ip route del "$1" via "$2"; fi ;;
show) NET=${1:-$NET} ;;
*) echo "lg2n.sh: unknown command $cmd" >&2; exit 2 ;;
esac
u() { sort | uniq -c | awk '{printf "%s%s x%s", (NR > 1 ? "," : ""), $2, $1}'; }
echo "$(hostname) kernel $(uname -r) online=$(cat $C/online) threads/core=$(lscpu | awk -F: '/^Thread/{gsub(/ /, "", $2); print $2}')" \
     "smt=$(cat $C/smt/control) no_turbo=$(cat $C/intel_pstate/no_turbo) gov=$(cat $C/cpu[0-9]*/cpufreq/scaling_governor | u)" \
     "freq=$(for c in $C/cpu[0-9]*/cpufreq; do echo "$(cat $c/scaling_min_freq)-$(cat $c/scaling_max_freq)"; done | u)" \
     "MHz now $(awk '/^cpu MHz/{s += $4; n++; if ($4 > m) m = $4} END {printf "avg %.0f max %.0f", s / n, m}' /proc/cpuinfo)" \
     "route=[$(ip route show "$NET" | tr -s ' ')] tcp_tw_reuse=$(sysctl -n net.ipv4.tcp_tw_reuse) load=$(cut -d' ' -f1-3 /proc/loadavg)"
