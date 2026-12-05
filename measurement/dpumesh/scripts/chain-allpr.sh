#!/bin/bash
# chain-allpr.sh [PARTS]: DPUMesh with every open PR merged (2026-11-18, the user: "지금 올라온 모든 PR이 전부 merge
# 되었다고 했을 때의 코드를 기준으로 같은 측정"), the strawman's load curve (chain-curve.sh / chain-steal.sh) on the same node config:
#   OB 26 pods (frontend 6, productcatalog 3, recommendation 8, currency 2, the rest 1; DPU layout
#   layout14rr-fe6-cat3-cur2-rec8.txt), jet2 AND jet1 2.3 GHz fixed + uncore fixed + C6/C6P off, jet2 SMT off; 20 s points;
#   250 req/s steps until p99 reaches 1,000 ms.
# Code: test/all-prs a777e23 = bench/all 3ba2e6b (main + #13 + #14 + #15) + PR #16 4653c00; proxy 2291fa80 = bench/all
#   a884efeb (proxy #2-#4) + PR #5 85c59540. Host library ~/DPUMesh-allpr/build/lib (built from a777e23); Go services
#   dpumesh/.build-bench (the Go adapter is unchanged since bench/all; they load the library through LD_LIBRARY_PATH);
#   C++ stream library ~/DPUMesh/build/grpc (its sources equal a777e23's). DPU: ~/DPUMesh-ec, linkerd2-proxy.allpr.
# DPU proxy setting as every DPUMesh OB run: W=15 workers on CPUs 1-15, DMESH_DPA_MUX=64, event-driven, main CPU 0,
#   interrupts CPU 0 (irq.sh), real Linkerd control plane.
#   d1  D2-l7 load curve
S=/tmp/claude-1002/-home-jukebox-DPUMesh/b23af6f8-4bfe-477b-8f14-51c64dc9e56a/scratchpad
H=$S/helpers; MB=/home/jukebox/microservices-demo/mesh-bench; OV=$MB/overhead; R=$MB/results
P=${P_OUT:-$R/dpumesh-allpr-curve-20261118-noc6}
PARTS=${PARTS:-d1}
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
    [ -n "${IDLE:-}" ] && kill $IDLE 2>/dev/null
    log "ending: control plane $(bash $CPSETUP down 2>&1 | tail -1)"
    [ -d $P/go-before ] && use_go $P/go-before
    log "jet1 at end (before restore): $(j1show 2>&1 | tail -1)"
    j1deep 0; j1unc_restore; log "jet1 restored: $(j1show 2>&1 | tail -1)"
    log "jet2 at end (before restore): $(show2)"
    sudo2 bash $OV/uncore.sh restore > /dev/null 2>&1; sudo2 bash $OV/cpu.sh restore > /dev/null 2>&1; deep 0
    if [ "${SMT_BEFORE:-on}" = on ]; then sudo2 sh -c "echo on > $SMT"; deep 0; fi
    log "jet2 restored: $(show2)"
    log "leftovers: host $(sudo2 bash $MB/dpumesh/dpu-jet2-strawman/host-net.sh status 2>&1 | head -1) | dpu $(dpussh 'pgrep -fa "DPUMesh-ec/linkerd2-proxy/target/release/linkerd2-proxy$" | head -2; ip netns list' 2>&1 | paste -sd' ')"
    ssh -O exit -o ControlPath=/tmp/claude-1002/j1cm88-%C jukebox@10.200.0.1 2>/dev/null
}
[ -s $H/.pw ] || { echo "no $H/.pw"; exit 1; }
dpussh 'cd ~/DPUMesh-ec/linkerd2-proxy/target/release && cmp -s linkerd2-proxy linkerd2-proxy.allpr' || { echo "DPU ~/DPUMesh-ec target/release/linkerd2-proxy is not linkerd2-proxy.allpr"; exit 1; }
[ -e /home/jukebox/DPUMesh-allpr/build/lib/libdpumesh.so.6 ] || { echo "no host library in ~/DPUMesh-allpr"; exit 1; }
log "chain-allpr start (parts: $PARTS) -> $P"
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
mkdir -p $P/go-before; for s in $GO_SVCS; do cp -a "$OBB/bin/$s" "$P/go-before/"; done
use_go $G
log "host lib $(md5sum /home/jukebox/DPUMesh-allpr/build/lib/libdpumesh.so.6 | cut -c1-12) ($(git -C /home/jukebox/DPUMesh-allpr log -1 --format='%h %s' | cut -c1-80)); stream lib $(md5sum /home/jukebox/DPUMesh/build/grpc/libdpumesh_stream.so | cut -c1-12)"
log "control plane: $(DPU_OB=DPUMesh-ec/ob-bench-cp bash $CPSETUP up 2>&1 | tail -1)"
log "control plane: $(bash $CPSETUP status 2>&1 | paste -sd';')"
export HELPERS=$H OB_N_FE=6 OB_N_CAT=3 OB_N_CUR=2 OB_N_REC=8 NO_PROFILE=1 \
    OB_LAYOUT=$MB/dpumesh/layout14rr-fe6-cat3-cur2-rec8.txt OB_DPUMESH_LIB=/home/jukebox/DPUMesh-allpr/build/lib \
    WAKE_HOST_REPO=/home/jukebox/DPUMesh-allpr WAKE_LIB=/home/jukebox/DPUMesh-allpr/build/lib/libdpumesh.so.6 \
    DPU_OB='~/DPUMesh-ec/ob-bench-cp' DPU_PROXY_ENV='W=15 DMESH_DPA_MUX=64 DMESH_BUSY_POLL=0' \
    START_ENV='SHARD_BASE=1 MAIN_CPUS=0 MOCK_CPUS=0' IRQ_CPUS=0 \
    DPU_REV="test/all-prs a777e23 (bench/all 3ba2e6b + PR #16 4653c00) + linkerd2-proxy 2291fa80 (bench/all a884efeb + PR #5 85c59540); linkerd2-proxy.allpr; W=15, DMESH_DPA_MUX=64"
run() {
    knobs_ok || { knobs_on; knobs_ok || { log "$1: jet2 knobs not as required, stop"; exit 1; }; }
    quiet 1
    log "$1 start: $3 ${*:4}"
    mkdir -p $2
    local n0; n0=$(wc -l < $2/run.log 2>/dev/null || echo 0)
    ( cd $OV && env "${@:4}" python3 run_dpucp.py $2 $3 ) >> $2/driver-$1.out 2>&1
    local rc=$?
    log "$1 rc=$rc"
    tail -n +$((n0 + 1)) $2/run.log | grep -E 'latency1:| r[0-9]+: |evidence|!!|WAIT|capture|redirect|dpu proxy:|host net|dpu net|dpu irq|stopping' | cut -c1-400 | sed 's/^/    /' >> $CL
    return $rc
}
CURVE=250,500,750,1000,1250,1500,1750,2000,2250,2500,2750,3000,3250,3500,3750,4000,4250,4500,4750,5000,5250,5500,5750,6000,6250,6500,6750,7000,7250,7500,7750,8000,8250,8500
for part in $PARTS; do
    case $part in
    d1) run d1 $P/curve D2-l7 DPU_RATES=$CURVE STOP_P99_MS=1000 ;;
    *) log "unknown part $part" ;;
    esac
done
log "chain-allpr done"
