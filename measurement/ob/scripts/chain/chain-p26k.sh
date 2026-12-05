#!/bin/bash
# chain-p26k.sh (2026-11-11, the user): the knee of every 26-pod load curve, 3 repetitions. chain-p26.sh: measurement/'s C_off campaign again with only the pod layout changed:
# frontend 6, productcatalog 3, recommendation 8, currency 2, the rest 1 (26 pods; C_off had 4 / 10 / 5, 32 pods).
# Same as C_off in everything else: jet2 AND jet1 core clock 2.3 GHz fixed, uncore fixed, SMT off, C6/C6P off; per-mesh
# settings (Linkerd 1 worker, Istio concurrency 1, ztunnel default, cilium-envoy default, Cilium access log off;
# waypoint 1 x 2 at 100-250 (low load), 1 x 8 at 500, 2 x 4 at 1,000 and from 2,000, 3 x 4 at 1,500); 20 s points;
# Go services .build-cw. The steps and their order are those of the four C_off chains:
#   chain-noc6.sh / chain-con-off.sh part 1 (every configuration at 250, 500, 1,000) -> p26-20261111-noc6
#   part 2 (above 1,000 req/s)                                                       -> p26-20261111-noc6/load
#   part 4 (perf at 500) + chain-remeasure.sh B (ambient all policies, own install)  -> p26-20261111-noc6/perf
#   chain-con-off.sh step 3 (100, 250 without perf)                                  -> p26-20261111-noc6-lowload-noperf
#   chain-lowload.sh (100, 250 with perf; only for the perf-effect comparison)       -> p26-20261111-noc6-lowload-perf
# Linkerd's control plane is on jet1 (as policy-20261110-noc6-l5dcp), so Linkerd runs inside part 1 like the others.
S=/tmp/claude-1002/-home-jukebox-DPUMesh/fd28d289-6d37-4220-a09e-0bf8e20445dd/scratchpad
H=$S/helpers; C=$S/cilium-chart/cilium-1.20.4.tgz; G=/home/jukebox/microservices-demo/dpumesh/.build-cw/bin
OV=/home/jukebox/microservices-demo/mesh-bench/overhead; R=/home/jukebox/microservices-demo/mesh-bench/results
NOLOG=$OV/cilium-nolog.yaml; ENVOY=$OV/cilium-envoy-default.yaml; ZT=$OV/istio-ambient-ztdef.yaml
P=$R/p26-20261111-noc6; PL=$R/p26-20261111-noc6-lowload-noperf; PLP=$R/p26-20261111-noc6-lowload-perf
SMT=/sys/devices/system/cpu/smt/control
CL=$P/chain.log
mkdir -p $P
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a $CL; }
deep() {
    $H/sudo2 sh -c "for c in /sys/devices/system/cpu/cpu[0-9]*; do [ -e \$c/cpuidle/state3/disable ] || continue; echo $1 > \$c/cpuidle/state3/disable; echo $1 > \$c/cpuidle/state4/disable; done"
    log "jet2 C6/C6P disable=$1: cpu0 $(cat /sys/devices/system/cpu/cpu0/cpuidle/state3/disable)$(cat /sys/devices/system/cpu/cpu0/cpuidle/state4/disable) cpu15 $(cat /sys/devices/system/cpu/cpu15/cpuidle/state3/disable)$(cat /sys/devices/system/cpu/cpu15/cpuidle/state4/disable)"
}
j1root() { { cat $H/.pw; echo; printf '%s\n' "$1"; } | $H/j1 'read -r PW; S=$(cat); echo "$PW" | sudo -S -p "" sh -c "$S"'; }
j1show() {
    $H/j1 'c6=0; for c in /sys/devices/system/cpu/cpu[0-9]*/cpuidle; do [ -e $c/state3 ] && c6=$((c6 + $(cat $c/state3/usage) + $(cat $c/state4/usage))); done
           echo "C6/C6P disable cpu0 $(cat /sys/devices/system/cpu/cpu0/cpuidle/state3/disable)$(cat /sys/devices/system/cpu/cpu0/cpuidle/state4/disable) cpu15 $(cat /sys/devices/system/cpu/cpu15/cpuidle/state3/disable)$(cat /sys/devices/system/cpu/cpu15/cpuidle/state4/disable); C6+C6P entries so far $c6;" \
                "uncore $(for d in /sys/devices/system/cpu/intel_uncore_frequency/uncore0*; do echo -n "$(basename $d) $(cat $d/min_freq_khz)-$(cat $d/max_freq_khz) "; done);" \
                "no_turbo $(cat /sys/devices/system/cpu/intel_pstate/no_turbo) gov $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor) $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_min_freq)-$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_max_freq) smt $(cat /sys/devices/system/cpu/smt/control) THP $(cat /sys/kernel/mm/transparent_hugepage/enabled)"'
}
j1deep() { j1root "for c in /sys/devices/system/cpu/cpu[0-9]*; do [ -e \$c/cpuidle/state3/disable ] || continue; echo $1 > \$c/cpuidle/state3/disable; echo $1 > \$c/cpuidle/state4/disable; done"; }
j1unc_pin()     { j1root 'for d in /sys/devices/system/cpu/intel_uncore_frequency/uncore0*; do cat $d/max_freq_khz > $d/min_freq_khz; done'; }
j1unc_restore() { j1root 'for d in /sys/devices/system/cpu/intel_uncore_frequency/uncore0*; do cat $d/initial_min_freq_khz > $d/min_freq_khz; cat $d/initial_max_freq_khz > $d/max_freq_khz; done'; }
fin() { kill $SPID $JPID 2>/dev/null
        log "jet1 at end (before restore): $(j1show 2>&1 | tail -1)"
        j1deep 0; j1unc_restore; log "jet1 restored: $(j1show 2>&1 | tail -1)"
        deep 0; $H/sudo2 sh -c "echo on > $SMT"; deep 0
        log "smt back: $(cat $SMT) online $(cat /sys/devices/system/cpu/online); jet2 C6 cpu31 disable $(cat /sys/devices/system/cpu/cpu31/cpuidle/state3/disable 2>/dev/null)"
        ssh -O exit -o ControlPath=/tmp/claude-1002/j1cmfd-%C jukebox@10.200.0.1 2>/dev/null
        rm -f $H/.pw; log "password file removed"; }
trap fin EXIT
trap 'exit 143' TERM INT HUP
[ -s $H/.pw ] || { echo "no $H/.pw"; exit 1; }
$H/sudo2 sh -c "echo off > $SMT"
log "chain-p26k start: linkerd pods $(kubectl get pods -n linkerd -o custom-columns=N:.metadata.name,NODE:.spec.nodeName --no-headers | awk '{print $2}' | sort | uniq -c | tr -s ' ' | tr '\n' ' ')| smt $(cat $SMT) online $(cat /sys/devices/system/cpu/online) -> $P"
log "jet2: kernel $(uname -r) THP $(cat /sys/kernel/mm/transparent_hugepage/enabled) | users: $(who | awk '{print $1}' | sort -u | tr '\n' ' ')| jihoon processes: $(pgrep -u jihoon | wc -l)"
log "jet1 before: $(j1show 2>&1 | tail -1)"
deep 1
j1deep 1; j1unc_pin
log "jet1 set: $(j1show 2>&1 | tail -1)"
python3 $S/cpuidle_log.py $P/cpuidle.jsonl 1 & SPID=$!
( while true; do echo "$(date +%H:%M:%S) procs $(pgrep -u jihoon | wc -l) cpu_s $(ps -u jihoon -o times= | awk '{s+=$1} END {print s+0}')"; sleep 30; done ) >> $P/jihoon-cpu.log 2>&1 & JPID=$!
COMMON="HELPERS=$H CHART=$C GO_BIN=$G OB_N_CAT=3 OB_N_CUR=2 OB_N_REC=8 NO_PROFILE=1"
run() {         # run NAME RES ENV...: one run_baselines.sh invocation, only while SMT is off and C6 is disabled
    [ "$(cat $SMT)" = off ] || { log "$1: smt is $(cat $SMT), stop"; exit 1; }
    [ "$(cat /sys/devices/system/cpu/cpu0/cpuidle/state3/disable)" = 1 ] || { log "$1: jet2 C6 enabled, stop"; exit 1; }
    log "$1 start: ${*:3}"
    mkdir -p $2
    ( env $COMMON RES=$2 "${@:3}" bash $OV/run_baselines.sh ) >> $2/driver-$1.out 2>&1 < /dev/null 3<&-
    log "$1 rc=$?"
}
knobs() {
    log "knobs jet2: $(bash $S/knobs.sh | tr '\n' ' ')"
    log "knobs jet1: $($H/j1 'bash -s' < $S/knobs.sh 2>&1 | tail -6 | tr '\n' ' ')"
}
knobs
cil() { local n=$1 res=$2 rates=$3; shift 3; run $n $res PHASES=cilium RATES=$rates CILIUM_OVERLAY=$NOLOG CILIUM_EXTRA=$ENVOY "$@"; }
# the knee of every load curve three more times (the user, 2026-11-11 20:45): from the load where p99 is about 200 ms to
# the first load past 1 s, 250 req/s steps, each repetition on fresh deployments that warm up at lower loads first.
# Figure: the mean over the 250 req/s curve, its redo and these repetitions (points with the login sessions at 0.3 core
# or more left out), every curve up to its first load past p99 1 s.
K=$R/p26-20261111-noc6-knee
N0R=1000,3000,5000,6250,6500,6750,7000,7250,7500,7750
L2R=1000,2000,2250,2500,2750,3000,3250,3500,3750
L2AR=1000,2000,2250,2500,2750
I2R=1000,2000,2250,2500,2750,3000,3250
I2AR=1000,1750,2000,2250,2500,2750,3000
AMBR=1000,2000,2250,2500,2750,3000,3250,3500,3750
CILR=1000,1500,1750,2000,2250,2500,2750,3000,3250,3500,3750,4000
for v in "$K" "$N0R" "$L2R" "$L2AR" "$I2R" "$I2AR" "$AMBR" "$CILR" "$ZT" "$NOLOG" "$ENVOY" "$H" "$C" "$G"; do
    [ -n "$v" ] || { log "empty variable, stop"; exit 1; }
done
[ -e $ZT ] && [ -e $NOLOG ] && [ -e $ENVOY ] && [ -e $C ] && [ -d $G ] || { log "missing file, stop"; exit 1; }
log "chain-p26k: the knees of the load curves, 3 repetitions into $K"
for rep in 1 2 3; do
    D=$K/r$rep
    run k$rep-n0 $D PHASES=sidecar RATES=$N0R SIDE_CFGS=N0-nosidecar
    run k$rep-l2 $D PHASES=sidecar RATES=$L2R SIDE_CFGS=L2-l7
    run k$rep-l2all $D PHASES=sidecar RATES=$L2AR SIDE_CFGS=L2all-all
    run k$rep-i2 $D PHASES=sidecar RATES=$I2R SIDE_CFGS=I2-l7
    run k$rep-i2all $D PHASES=sidecar RATES=$I2AR SIDE_CFGS=I2all-all
    run k$rep-amb $D/amb-wp-hi PHASES=ambient RATES=$AMBR AMB_IOP=$ZT OB_WAYPOINT_REPLICAS=2 OB_WAYPOINT_WORKERS=4 AMB_CFGS=A2-l7,A2all-all
    cil k$rep-cil $D $CILR CIL_CFGS=C2-l7 CIL_MET_CFGS=C2all-all
    log "repetition $rep done"; knobs
done
log "chain-p26k done"; knobs
