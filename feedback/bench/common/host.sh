#!/bin/bash
# The host's CPU settings for a measurement: SMT off, 2.3 GHz with turbo off, the uncore
# at its maximum, C6 off. On the host.
#
#   host.sh check [peer]     says what is not as above; never fails
#   host.sh fix [peer]       sets them and keeps what was there
#   host.sh restore [peer]   puts back what fix found
#
# peer: the other host (rig.sh), once two-node.sh copy has brought this script there.
set -euo pipefail
source "$(dirname "$0")/rig.sh"
if [ "${2:-}" = peer ]; then
    on peer "RIG_PW=/dev/stdin $PEER_DIR/feedback/bench/common/host.sh $1" <"$RIG_PW"
    exit
fi
cpu=/sys/devices/system/cpu
saved=/var/tmp/dpumesh-bench-host

settings() { # <file> <wanted value>
    local dir
    echo "$cpu/smt/control off"
    echo "$cpu/intel_pstate/no_turbo 1"
    for dir in "$cpu"/cpu[0-9]*/cpufreq; do
        [ "$(cat "${dir%/cpufreq}/online" 2>/dev/null || echo 1)" = 1 ] || continue
        echo "$dir/scaling_governor performance"
        echo "$dir/scaling_max_freq 2300000"
        echo "$dir/scaling_min_freq 2300000"
    done
    for dir in "$cpu"/intel_uncore_frequency/uncore0*; do echo "$dir/min_freq_khz $(cat "$dir/max_freq_khz")"; done
    for dir in "$cpu"/cpu[0-9]*/cpuidle/state[0-9]; do
        [[ "$(cat "$dir/name")" != C6* ]] || echo "$dir/disable 1"
    done
}
differences() { settings | while read -r file wanted; do [ "$(cat "$file")" = "$wanted" ] || echo "$file $wanted"; done; }

case ${1:-check} in
check)
    count=$(differences | wc -l)
    [ "$count" = 0 ] || echo "note: $count CPU settings of the host are not those of the measurements ($0 fix)" ;;
write) # as root: lines of <file> <value>
    while read -r file value; do echo "$value" >"$file" || true; done 2>/dev/null ;; # a CPU may be offline by now
fix)
    [ ! -f "$saved" ] || { echo "$saved exists: run restore first" >&2; exit 1; }
    differences >"$saved.new"
    while read -r file _; do echo "$file $(cat "$file")"; done <"$saved.new" >"$saved"
    { cat "$RIG_PW"; cat "$saved.new"; } | sudo -k -S -p '' bash "$0" write
    rm "$saved.new"
    "$0" check ;;
restore)
    { cat "$RIG_PW"; cat "$saved"; } | sudo -k -S -p '' bash "$0" write
    rm "$saved" ;;
esac
