#!/bin/bash
# chain-dsb-dpu.sh [PARTS]: DeathStarBench hotelReservation (choibar fork, measurement/dsb-patch's deployment: 30 pods,
# wrk2 + mixed-workload_type_1.lua from jet1) with a node proxy on jet2's DPU (2026-11-18, the user: "너가 모든 측정 다 해서
# 결과 말해줘": does DSB widen the strawman-DPUMesh gap), load curves as measurement/dsb-patch's (from 1,000 req/s in
# 500 steps until p50 500 ms and p99 1,000 ms, or 5% failed; fresh deployment per configuration):
#   s   S2-l7  the strawman (W=15 work-stealing, SF interrupts on DPU CPUs 0,4,8,12; OB's chosen setting)
# PERF_USER=1 DPU_PROXY_ENV=...: the balanced DPUMesh run (least-instr placement measuring, flow migration)
#   d   D2-l7  DPUMesh with every open PR merged (test/all-prs a777e23, linkerd2-proxy.allpr; services built by
#              dsb-choibar/build_dpumesh.sh), W=15 DMESH_DPA_MUX=64 event-driven
# jet2 AND jet1: 2.3 GHz fixed, uncore fixed, C6/C6P off; jet2 SMT off. Runner: dsb-choibar/run_dsb_dpu.py.
S=/tmp/claude-1002/-home-jukebox-DPUMesh/b23af6f8-4bfe-477b-8f14-51c64dc9e56a/scratchpad
H=$S/helpers; MB=/home/jukebox/microservices-demo/mesh-bench; OV=$MB/overhead; R=$MB/results
P=${P_OUT:-$R/dsb-dpu-20261118-noc6}
PARTS=${PARTS:-s d}
OBB=/home/jukebox/microservices-demo/dpumesh/.build; G=/home/jukebox/microservices-demo/dpumesh/.build-bench/bin
GO_SVCS="frontend checkoutservice productcatalogservice shippingservice"
DPU=jukebox@192.168.100.2
CPSETUP=$MB/dpumesh/dpu-jet2-cp/cp-setup.sh
SMT=/sys/devices/system/cpu/smt/control
CL=$P/chain.log
mkdir -p $P
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a $CL; }
sudo2() { "$H/sudo2" "$@"; }
dpussh() { ssh -o BatchMode=yes -o ConnectTimeout=10 $DPU "$@"; }
foreign() { pgrep -fa 'run_rpcsize\.py|run_rpctail\.py|run_mi\.py|run_wake\.py|run_dpumesh\.py|run_diag\.py|run_dpucp\.py|run_baselines\.sh|chain[-a-zA-Z0-9_]*\.sh|bin/rpc-size' \
            | grep -v -e "$S" -e pgrep || true; }
quiet() { local n=0; while [ $n -lt $1 ]; do f=$(foreign); if [ -n "$f" ]; then log "WAIT: $(echo "$f" | head -1 | cut -c1-150)"; n=0; sleep 30; else n=$((n + 1)); sleep 5; fi; done; }
deep() { sudo2 sh -c "for c in /sys/devices/system/cpu/cpu[0-9]*; do [ -e \$c/cpuidle/state3/disable ] || continue; echo $1 > \$c/cpuidle/state3/disable; echo $1 > \$c/cpuidle/state4/disable; done"; }
show2() {
    echo "smt $(cat $SMT) online $(cat /sys/devices/system/cpu/online); no_turbo $(cat /sys/devices/system/cpu/intel_pstate/no_turbo)" \
         "gov $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor) $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_min_freq)-$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_max_freq);" \
         "uncore $(for d in /sys/devices/system/cpu/intel_uncore_frequency/uncore0*; do echo -n "$(basename $d) $(cat $d/min_freq_khz)-$(cat $d/max_freq_khz) "; done);" \
         "idle states (1 = disabled) $(for s in /sys/devices/system/cpu/cpu0/cpuidle/state*; do echo -n "$(cat $s/name)=$(cat $s/disable) "; done);" \
         "cpu15 C6/C6P $(cat /sys/devices/system/cpu/cpu15/cpuidle/state3/disable)$(cat /sys/devices/system/cpu/cpu15/cpuidle/state4/disable);" \
         "THP $(cat /sys/kernel/mm/transparent_hugepage/enabled); kernel $(uname -r)"
}
knobs_ok() {
    [ "$(cat $SMT)" = off ] && [ "$(cat /sys/devices/system/cpu/intel_pstate/no_turbo)" = 1 ] &&
    [ "$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor)" = performance ] &&
    [ "$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_min_freq)" = 2300000 ] &&
    [ "$(cat /sys/devices/system/cpu/cpu15/cpufreq/scaling_max_freq)" = 2300000 ] &&
    [ "$(cat /sys/devices/system/cpu/cpu0/cpuidle/state3/disable)$(cat /sys/devices/system/cpu/cpu15/cpuidle/state4/disable)" = 11 ] &&
    for d in /sys/devices/system/cpu/intel_uncore_frequency/uncore0*; do [ "$(cat $d/min_freq_khz)" = "$(cat $d/max_freq_khz)" ] || return 1; done
}
knobs_on() { sudo2 bash $OV/cpu.sh fix > /dev/null; sudo2 bash $OV/uncore.sh pin > /dev/null; deep 1; }
j1root() { { cat $H/.pw; echo; printf '%s\n' "$1"; } | $H/j1 'read -r PW; S=$(cat); echo "$PW" | sudo -S -p "" sh -c "$S"'; }
j1show() {
    $H/j1 'echo "C6/C6P disable cpu0 $(cat /sys/devices/system/cpu/cpu0/cpuidle/state3/disable)$(cat /sys/devices/system/cpu/cpu0/cpuidle/state4/disable) cpu15 $(cat /sys/devices/system/cpu/cpu15/cpuidle/state3/disable)$(cat /sys/devices/system/cpu/cpu15/cpuidle/state4/disable);" \
                "uncore $(for d in /sys/devices/system/cpu/intel_uncore_frequency/uncore0*; do echo -n "$(basename $d) $(cat $d/min_freq_khz)-$(cat $d/max_freq_khz) "; done);" \
                "no_turbo $(cat /sys/devices/system/cpu/intel_pstate/no_turbo) gov $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor) $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_min_freq)-$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_max_freq) smt $(cat /sys/devices/system/cpu/smt/control) THP $(cat /sys/kernel/mm/transparent_hugepage/enabled) kernel $(uname -r); users $(who | cut -d" " -f1 | sort -u | paste -sd" ")"'
}
j1deep() { j1root "for c in /sys/devices/system/cpu/cpu[0-9]*; do [ -e \$c/cpuidle/state3/disable ] || continue; echo $1 > \$c/cpuidle/state3/disable; echo $1 > \$c/cpuidle/state4/disable; done"; }
j1unc_pin()     { j1root 'for d in /sys/devices/system/cpu/intel_uncore_frequency/uncore0*; do cat $d/max_freq_khz > $d/min_freq_khz; done'; }
j1unc_restore() { j1root 'for d in /sys/devices/system/cpu/intel_uncore_frequency/uncore0*; do cat $d/initial_min_freq_khz > $d/min_freq_khz; cat $d/initial_max_freq_khz > $d/max_freq_khz; done'; }
use_go() { for s in $GO_SVCS; do cp -a --remove-destination "$1/$s" "$OBB/bin/$s"; done
           log "go services from $1: $(for s in $GO_SVCS; do md5sum < "$OBB/bin/$s" | cut -c1-8; done | tr '\n' ' ')"; }
fin() {
    [ -n "${PUA_BEFORE:-}" ] && [ "$(dpussh cat /proc/sys/kernel/perf_user_access)" != "$PUA_BEFORE" ] && { dpusudo sysctl -q -w kernel.perf_user_access=$PUA_BEFORE; log "dpu kernel.perf_user_access back to $(dpussh cat /proc/sys/kernel/perf_user_access)"; }
    [ -n "${IDLE:-}" ] && kill $IDLE 2>/dev/null
    log "ending: control plane $(bash $CPSETUP down 2>&1 | tail -1)"
    log "jet1 at end (before restore): $(j1show 2>&1 | tail -1)"
    j1deep 0; j1unc_restore; log "jet1 restored: $(j1show 2>&1 | tail -1)"
    log "jet2 at end (before restore): $(show2)"
    sudo2 bash $OV/uncore.sh restore > /dev/null 2>&1; sudo2 bash $OV/cpu.sh restore > /dev/null 2>&1; deep 0
    if [ "${SMT_BEFORE:-on}" = on ]; then sudo2 sh -c "echo on > $SMT"; deep 0; fi
    log "jet2 restored: $(show2)"
    log "leftovers: host $(sudo2 bash $MB/dpumesh/dpu-jet2-strawman/host-net.sh status 2>&1 | head -1) | dpu $(dpussh 'pgrep -fa "linkerd2-proxy(.strawman)?$" | head -2; ip netns list' 2>&1 | paste -sd' '); hotel ns $(kubectl get ns hotel 2>&1 | tail -1)"
    ssh -O exit -o ControlPath=/tmp/claude-1002/j1cm88-%C jukebox@10.200.0.1 2>/dev/null
}
[ -s $H/.pw ] || { echo "no $H/.pw"; exit 1; }
dpussh 'cd ~/DPUMesh-ec/linkerd2-proxy/target/release && cmp -s linkerd2-proxy linkerd2-proxy.allpr' || { echo "DPU ~/DPUMesh-ec target/release/linkerd2-proxy is not linkerd2-proxy.allpr"; exit 1; }
[ -x /home/jukebox/DeathStarBench-choibar/.build-hotel-dpumesh/bin/search ] || { echo "no DSB DPUMesh build"; exit 1; }
[ -e /home/jukebox/DPUMesh-allpr/build/lib/libdpumesh.so.6 ] || { echo "no host library in ~/DPUMesh-allpr"; exit 1; }
log "chain-dsb-dpu start (parts: $PARTS) -> $P"
dpusudo() { { cat $H/.pw; } | ssh -o BatchMode=yes $DPU "sudo -S -p '' $*"; }
PUA_BEFORE=$(dpussh cat /proc/sys/kernel/perf_user_access)
if [ "${PERF_USER:-0}" = 1 ]; then
    dpusudo sysctl -q -w kernel.perf_user_access=1
    log "dpu kernel.perf_user_access $PUA_BEFORE -> $(dpussh cat /proc/sys/kernel/perf_user_access) (least-instr placement measures each flow)"
fi
quiet 2
trap fin EXIT
trap 'exit 143' TERM INT HUP
SMT_BEFORE=$(cat $SMT)
log "jet2 before: $(show2) | users: $(who | awk '{print $1}' | sort -u | tr '\n' ' ')| jihoon processes: $(pgrep -u jihoon | wc -l)"
log "jet1 before: $(j1show 2>&1 | tail -1)"
sudo2 sh -c "echo off > $SMT"
knobs_on
j1deep 1; j1unc_pin
log "jet2 set: $(show2)"
log "jet1 set: $(j1show 2>&1 | tail -1)"
knobs_ok || { log "jet2 knobs not as required, stop"; exit 1; }
log "dpu: $(dpussh 'echo "$(nproc) CPUs, kernel $(uname -r), up since $(uptime -s); THP $(cat /sys/kernel/mm/transparent_hugepage/enabled); irqbalance $(systemctl is-active irqbalance); users $(who | cut -d" " -f1 | sort -u | paste -sd" "); proxy $(md5sum ~/DPUMesh-ec/linkerd2-proxy/target/release/linkerd2-proxy | cut -c1-12); $(cat ~/DPUMesh-ec/SOURCE_REV)"')"
python3 $S/cpuidle_log.py $P/cpuidle.jsonl 1 & IDLE=$!
log "host lib $(md5sum /home/jukebox/DPUMesh-allpr/build/lib/libdpumesh.so.6 | cut -c1-12) ($(git -C /home/jukebox/DPUMesh-allpr log -1 --format='%h %s' | cut -c1-80)); stream lib $(md5sum /home/jukebox/DPUMesh/build/grpc/libdpumesh_stream.so | cut -c1-12)"
log "control plane (strawman identity): $(bash $CPSETUP up 2>&1 | tail -1)"
log "control plane (DPUMesh identity + forwarding): $(DPU_OB=DPUMesh-ec/ob-bench-cp bash $CPSETUP up 2>&1 | tail -1)"
log "dsb dpumesh build: $(head -1 /home/jukebox/DeathStarBench-choibar/.build-hotel-dpumesh/BUILD)"
log "control plane: $(bash $CPSETUP status 2>&1 | paste -sd';')"
export HELPERS=$H NO_PROFILE=1 LOADGEN=wrk2 WRK2_ALL=1 MI_FRESH=1 \
    HR_LAYOUT=frontend=6,search=4,profile=2,reservation=2,rate=2 \
    MI_STOP_P50_MS=500 MI_STOP_P99_MS=1000 MI_STOP_LOW=0.9 \
    MI_RATES=$(seq -s, 1000 500 25000) \
    STRAWMAN_PROXY_ENV='W=15 DMESH_TCP_STEAL=1 DMESH_FLOW_STATS=0' STRAWMAN_IRQ_CPUS=each:0,4,8,12 \
    DPU_OB='~/DPUMesh-ec/ob-bench-cp' DPU_PROXY_ENV="${DPU_PROXY_ENV:-W=15 DMESH_DPA_MUX=64 DMESH_BUSY_POLL=0}" \
    START_ENV='SHARD_BASE=1 MAIN_CPUS=0 MOCK_CPUS=0' IRQ_CPUS=0
run() {
    knobs_ok || { knobs_on; knobs_ok || { log "$1: jet2 knobs not as required, stop"; exit 1; }; }
    quiet 1
    log "$1 start: $3 ${*:4}"
    mkdir -p $2
    local n0; n0=$(wc -l < $2/run.log 2>/dev/null || echo 0)
    ( cd $MB/dsb-choibar && env MI_CFGS=$3 "${@:4}" python3 run_dsb_dpu.py $2 ) >> $2/driver-$1.out 2>&1
    local rc=$?
    log "$1 rc=$rc"
    tail -n +$((n0 + 1)) $2/run.log | grep -E 'latency1:| r[0-9]+: |evidence|!!|WAIT|capture|redirect|dpu proxy:|host net|dpu net|dpu irq|stops at|dpu sampler' | cut -c1-400 | sed 's/^/    /' >> $CL
    return $rc
}
for part in $PARTS; do
    case $part in
    s) run s $P S2-l7 ;;
    d) run d $P D2-l7 ;;
    *) log "unknown part $part" ;;
    esac
done
log "chain-dsb-dpu done"
