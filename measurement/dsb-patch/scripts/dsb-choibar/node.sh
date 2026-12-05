#!/bin/bash
# node.sh show|set|restore: the node settings of the measurement/C_off campaign, on jet2 and jet1.
#
#                    jet2 (measured node)                         jet1 (k6, mesh control planes)
#   core clock       2.3 GHz, performance governor, turbo off     the same, from its boot service cpufreq-pin
#                    (../overhead/cpu.sh, run per phase by run_dsb_baselines.sh)
#   uncore clock     held at its maximum                          held at its maximum          [set]
#                    (../overhead/uncore.sh, run per phase by run_dsb_baselines.sh)
#   SMT              off (CPUs 16-31 offline)       [set]         off (booted with nosmt)
#   C-states         C6 and C6P disabled; POLL, C1, C1E stay  [set]   the same                 [set]
#   THP, irqbalance, kernel mitigations: left as they are (madvise; none; defaults), printed by show
#
#   show     prints every knob of both machines; changes nothing
#   set      the [set] items above
#   restore  C6/C6P enabled again on both, jet1's uncore back to its boot values, jet2 SMT on
# HELPERS: dir with sudo2 (root on jet2), j1 (ssh to jet1) and .pw (the sudo password; needed for jet1's root).
# chain-dsb.sh sources this file for the functions.
H=${HELPERS:?dir with sudo2, j1, .pw}
SMT=/sys/devices/system/cpu/smt/control
CPUS=/sys/devices/system/cpu
C6='for c in /sys/devices/system/cpu/cpu[0-9]*; do [ -e $c/cpuidle/state3/disable ] || continue; echo %s > $c/cpuidle/state3/disable; echo %s > $c/cpuidle/state4/disable; done'
KNOBS='c6=0; for c in /sys/devices/system/cpu/cpu[0-9]*/cpuidle; do [ -e $c/state3 ] && c6=$((c6 + $(cat $c/state3/usage) + $(cat $c/state4/usage))); done
    n=$(ls -d /sys/devices/system/cpu/cpu[0-9]* | wc -l); last=$(cat /sys/devices/system/cpu/online | sed "s/.*[-,]//")
    echo "kernel $(uname -r); online $(cat /sys/devices/system/cpu/online) smt $(cat /sys/devices/system/cpu/smt/control);" \
         "no_turbo $(cat /sys/devices/system/cpu/intel_pstate/no_turbo) gov $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor) $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_min_freq)-$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_max_freq);" \
         "uncore $(for d in /sys/devices/system/cpu/intel_uncore_frequency/uncore0*; do echo -n "$(basename $d) $(cat $d/min_freq_khz)-$(cat $d/max_freq_khz) "; done);" \
         "idle states $(for s in /sys/devices/system/cpu/cpu0/cpuidle/state*; do echo -n "$(cat $s/name)=$(cat $s/disable) "; done)(1 = disabled; cpu$last C6/C6P $(cat /sys/devices/system/cpu/cpu$last/cpuidle/state3/disable)$(cat /sys/devices/system/cpu/cpu$last/cpuidle/state4/disable)), governor $(cat /sys/devices/system/cpu/cpuidle/current_governor), C6+C6P entries so far $c6;" \
         "THP $(cat /sys/kernel/mm/transparent_hugepage/enabled); irqbalance $(systemctl is-active irqbalance 2>/dev/null || true); mitigations $(grep -o "mitigations=[a-z]*" /proc/cmdline || echo default)"'

jet2_show() { bash -c "$KNOBS"; }
jet1_show() { "$H/j1" "$KNOBS" 2>&1 | tail -1; }
jet2_deep() { "$H/sudo2" sh -c "$(printf "$C6" "$1" "$1")"; }     # jet2_deep 0|1: C6 and C6P enabled (0) or disabled (1)
jet1_root() {       # jet1_root SCRIPT: SCRIPT as root on jet1 (the password on the first stdin line, the script after it)
    { cat "$H/.pw"; echo; printf '%s\n' "$1"; } | "$H/j1" 'read -r PW; S=$(cat); echo "$PW" | sudo -S -p "" sh -c "$S"'
}
jet1_deep() { jet1_root "$(printf "$C6" "$1" "$1")"; }
jet1_uncore_pin()     { jet1_root 'for d in /sys/devices/system/cpu/intel_uncore_frequency/uncore0*; do cat $d/max_freq_khz > $d/min_freq_khz; done'; }
jet1_uncore_restore() { jet1_root 'for d in /sys/devices/system/cpu/intel_uncore_frequency/uncore0*; do cat $d/initial_min_freq_khz > $d/min_freq_khz; cat $d/initial_max_freq_khz > $d/max_freq_khz; done'; }
node_set() {
    "$H/sudo2" sh -c "echo off > $SMT"
    jet2_deep 1
    jet1_deep 1; jet1_uncore_pin
}
node_restore() {
    jet1_deep 0; jet1_uncore_restore
    # CPUs that come back online with SMT start with C6 enabled; the others are enabled before and after
    jet2_deep 0; "$H/sudo2" sh -c "echo on > $SMT"; jet2_deep 0
}
node_ok() {         # jet2 as a measurement needs it right now: SMT off, C6 disabled
    [ "$(cat $SMT)" = off ] && [ "$(cat $CPUS/cpu0/cpuidle/state3/disable)" = 1 ] && [ "$(cat $CPUS/cpu0/cpuidle/state4/disable)" = 1 ]
}

if [ "${BASH_SOURCE[0]}" = "$0" ]; then
    case ${1:-show} in
    show) ;;
    set) [ -s "$H/.pw" ] || { echo "no $H/.pw"; exit 1; }; node_set ;;
    restore) [ -s "$H/.pw" ] || { echo "no $H/.pw"; exit 1; }; node_restore ;;
    *) echo "usage: node.sh show|set|restore"; exit 1 ;;
    esac
    echo "jet2: $(jet2_show)"
    echo "jet1: $(jet1_show)"
fi
