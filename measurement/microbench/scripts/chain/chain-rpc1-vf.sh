#!/bin/bash
# chain-rpc1-vf.sh (2026-11-20, user goal items 2 and 3): the one-DPU-core Go gRPC microbench (measurement/microbench rpc1)
# again, with the strawman's TCP configurations on dedicated VFs (STRAWMAN_VF=1: the client and the server pod each on their
# own VF of PF1, no jet2 kernel forwarding) and Linkerd as is both per node (L1-l7) and per pod (L1p-l7: the client pod's
# and the server pod's own stock proxies on the DPU, a TCP hop between them), plus Optimized proxy (S2-l7), Optimized
# transport (D3-l7) and no mesh again. Everything else as the 11-19 fine run: rates 500 apart, one DPU core (CPU 1) for the
# proxies and the path's interrupts. run_rpc1.py per configuration.
# chain-rpc1.sh (11-19): one DPU worker, Go gRPC unary echo (rpc-size), open-loop rate sweep (DPUMesh measurement/microbench),
# 2026-11-19; run_rpc1.py per configuration. After each deployment it waits for $P/go-rep<n> (the data checked) before the next.
# (header below kept from chain-cap.sh)
# h2load + nghttpd (GET of a 64 B object) in pods on jet2, the DPU proxy of each step on jet2's BlueField-3, closed loop
# with k streams per connection for k in CAP_KS. Node configuration as measurement/ob and measurement/strawman:
#   jet2 SMT off, cores 2.3 GHz fixed (performance, turbo off), uncore fixed, C6/C6P off, THP madvise, irqbalance off;
#   DPU set_emu_param.service stopped for the chain; every DPU proxy with the HTTP/2 reset limit raised (capenv.sh RST).
# Configurations per deployment (REPS deployments each, in this order):
#   L1-l7 S2-l7 D3-l7 L1all-all S2all-all D3all-all   (all-all: every policy but the access log, CAP_POLICY_PENV=TRACE=1)
# plus N0 (no mesh) once at the start. Layout: CAP_SERVICES x CAP_SERVERS_PER_SVC (exported by the caller).
S=/home/jukebox/microservices-demo/mesh-bench/goal-20261120
source $S/capenv.sh
H=$HELPERS; MB=/home/jukebox/microservices-demo/mesh-bench; OV=$MB/overhead; RES=$MB/results
P=${P_OUT:?results dir}
REPS=${REPS:-3}
CFGS=${CFGS:-"L1-l7 L1p-l7 S2-l7 D3-l7"}
DPU=jukebox@192.168.100.2
CPSETUP=$MB/dpumesh/dpu-jet2-cp/cp-setup.sh
SMT=/sys/devices/system/cpu/smt/control
CL=$P/chain.log
mkdir -p $P
cp $OV/run_rpc1.py $OV/run_cap.py $OV/vfpath.py $OV/vfinit.py $P/      # the harness as it ran (the chain runs these copies)
mkdir -p $P/dpu-scripts && cp $MB/dpumesh/dpu-jet2-strawman/{host-vf.sh,host-net.sh,net.sh} $MB/dpumesh/dpu-jet2-l5dnode/{pods.sh,pod-identity.sh,start.sh,env.sh} $P/dpu-scripts/
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a $CL; }
sudo2() { "$H/sudo2" "$@"; }
dpussh() { ssh -o BatchMode=yes -o ConnectTimeout=10 $DPU "$@"; }
dpusudo() { cat $H/.pw | ssh -o BatchMode=yes $DPU "sudo -S -p '' $*"; }
foreign() { pgrep -fa 'run_rpcsize\.py|run_rpctail\.py|run_mi\.py|run_wake\.py|run_dpumesh\.py|run_dpucp\.py|run_dsb\.py|run_dsb_dpu\.py|run_baselines\.sh|chain[-a-zA-Z0-9_]*\.sh|bin/rpc-size' \
            | grep -v -e "$S" -e pgrep || true; }
quiet() { local n=0; while [ $n -lt $1 ]; do f=$(foreign); if [ -n "$f" ]; then log "WAIT: $(echo "$f" | head -1 | cut -c1-150)"; n=0; sleep 30; else n=$((n + 1)); sleep 5; fi; done; }
deep() { sudo2 sh -c "for c in /sys/devices/system/cpu/cpu[0-9]*; do [ -e \$c/cpuidle/state3/disable ] || continue; echo $1 > \$c/cpuidle/state3/disable; echo $1 > \$c/cpuidle/state4/disable; done"; }
show2() {
    echo "smt $(cat $SMT) online $(cat /sys/devices/system/cpu/online); no_turbo $(cat /sys/devices/system/cpu/intel_pstate/no_turbo)" \
         "gov $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor) $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_min_freq)-$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_max_freq);" \
         "uncore $(for d in /sys/devices/system/cpu/intel_uncore_frequency/uncore0*; do echo -n "$(basename $d) $(cat $d/min_freq_khz)-$(cat $d/max_freq_khz) "; done);" \
         "idle states (1 = disabled) $(for s in /sys/devices/system/cpu/cpu0/cpuidle/state*; do echo -n "$(cat $s/name)=$(cat $s/disable) "; done);" \
         "cpu15 C6/C6P $(cat /sys/devices/system/cpu/cpu15/cpuidle/state3/disable)$(cat /sys/devices/system/cpu/cpu15/cpuidle/state4/disable);" \
         "THP $(cat /sys/kernel/mm/transparent_hugepage/enabled); irqbalance $(systemctl is-active irqbalance); kernel $(uname -r)"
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
fin() {
    if [ "${EMU_BEFORE:-}" = active ]; then dpusudo systemctl start set_emu_param; fi
    log "dpu set_emu_param: $(dpussh systemctl is-active set_emu_param) (was ${EMU_BEFORE:-?})"
    log "ending: control plane $(bash $CPSETUP down 2>&1 | tail -1)"
    log "jet2 at end (before restore): $(show2)"
    sudo2 bash $OV/uncore.sh restore > /dev/null 2>&1; sudo2 bash $OV/cpu.sh restore > /dev/null 2>&1; deep 0
    if [ "${SMT_BEFORE:-on}" = on ]; then sudo2 sh -c "echo on > $SMT"; deep 0; fi
    log "jet2 restored: $(show2)"
    log "leftovers: host $(sudo2 bash $MB/dpumesh/dpu-jet2-strawman/host-net.sh status 2>&1 | head -1) | dpu $(dpussh 'ip netns list; pgrep -fa linkerd2-proxy | head -2' 2>&1 | paste -sd' ')"
    log "chain-cap end"
}
[ -s $H/.pw ] || { echo "no $H/.pw"; exit 1; }
log "chain-cap start -> $P (runs ${RUNS:-reps}; layout ${CAP_SERVICES:-15} services x ${CAP_SERVERS_PER_SVC:-1} servers; ks ${CAP_KS:-default}; reps $REPS; cfgs $CFGS)"
quiet 2
trap fin EXIT
trap 'exit 143' TERM INT HUP
SMT_BEFORE=$(cat $SMT)
log "jet2 before: $(show2) | users: $(who | awk '{print $1}' | sort -u | tr '\n' ' ')| jihoon processes: $(pgrep -u jihoon | wc -l)"
sudo2 sh -c "echo off > $SMT"
knobs_on
log "jet2 set: $(show2)"
knobs_ok || { log "jet2 knobs not as required, stop"; exit 1; }
log "jet1: not used by this benchmark (the Linkerd control plane runs there; no load generator), left as it is"
log "dpu: $(dpussh 'echo "$(nproc) CPUs, kernel $(uname -r), up since $(uptime -s); THP $(cat /sys/kernel/mm/transparent_hugepage/enabled); irqbalance $(systemctl is-active irqbalance); users $(who | cut -d" " -f1 | sort -u | paste -sd" "); other users processes >1% CPU: $(ps -eo user,pcpu,comm --no-headers | awk "\$1!=\"jukebox\" && \$1!=\"root\" && \$2>1" | head -3 | paste -sd,)"')"
log "tools: $(h2load --version | head -1); $(nghttpd --version | head -1); host lib $(md5sum /home/jukebox/DPUMesh-allpr/build/lib/libdpumesh.so.6 | cut -c1-12), preload $(md5sum /home/jukebox/DPUMesh-allpr/build/lib/libdpumesh_preload.so | cut -c1-12)"
EMU_BEFORE=$(dpussh systemctl is-active set_emu_param)
dpusudo systemctl stop set_emu_param
log "dpu set_emu_param: $EMU_BEFORE -> $(dpussh systemctl is-active set_emu_param) (stopped for the chain: its 60 s sensor poll is not ours)"
log "control plane (strawman identity): $(bash $CPSETUP up 2>&1 | tail -1)"
log "control plane (DPUMesh identity + forwarding): $(DPU_OB=DPUMesh-ec/ob-bench-cp bash $CPSETUP up 2>&1 | tail -1)"
run() {   # run <results dir> <cfg> <step>
    knobs_ok || { knobs_on; knobs_ok || { log "$2: jet2 knobs not as required, stop"; exit 1; }; }
    quiet 1
    rpc1_env $3
    log "$2 start -> $1"
    local n0; n0=$(wc -l < $1/run.log 2>/dev/null || echo 0)
    ( cd $OV && env "${CAP_ENV[@]}" python3 $P/run_rpc1.py $1 $2 ) >> $1/driver.out 2>&1
    log "$2 rc=$?"
    tail -n +$((n0 + 1)) $1/run.log | grep -E "prime|evidence|r[0-9]+:|!!|ends|flow_check|redirect|dpu proxy|pinned|threads" | cut -c1-420 | sed 's/^/    /' >> $CL
}
rpc1_env() {   # the DPU side of one step on ONE core (CPU 1), every interrupt of the path on it
    case $1 in
    1) CAP_ENV=(STRAWMAN_OB='~/DPUMesh-bench/ob-bench-l5dnode' "STRAWMAN_PROXY_ENV=CORES=1 $RST" STRAWMAN_RFS=0 STRAWMAN_IRQ_CPUS=1 STRAWMAN_VF=1
                STRAWMAN_PERPOD_CORES=1 STRAWMAN_PERPOD_CPUS=1 "DPU_REV=$L_REV, CORES=1 pinned to CPU 1 (per pod: each proxy CORES=1 on CPU 1); pods on dedicated VFs") ;;
    2) CAP_ENV=(STRAWMAN_OB='~/DPUMesh-bench/ob-bench-strawman' "STRAWMAN_PROXY_ENV=W=1 $RST" STRAWMAN_RFS=32768 STRAWMAN_IRQ_CPUS=1 STRAWMAN_VF=1 "DPU_REV=$S_REV, W=1; pods on dedicated VFs") ;;
    3) CAP_ENV=(DPU_OB='~/DPUMesh-ec/ob-bench-cp' "DPU_PROXY_ENV=W=1 DMESH_DPA_MUX=64 DMESH_BUSY_POLL=0 $RST" IRQ_CPUS=1 "DPU_REV=$D_REV, W=1") ;;
    *) CAP_ENV=(RPC1_RATES=${N0_RATES:-1000,2000,4000,8000,16000,32000}) ;;
    esac
}
step_of() { case $1 in L1*) echo 1;; S2*) echo 2;; D3*) echo 3;; *) echo 0;; esac; }
[ "${NO_N0:-0}" = 1 ] || { mkdir -p $P/n0 && run $P/n0 N0 0; }
if [ -n "${RUNS:-}" ]; then
    # RUNS="<dir>:<cfg>[:<K=V>+<K=V>...] ...": the listed configurations only, each with its extra environment
    for rc in $RUNS; do
        IFS=: read -r d c x <<< "$rc"
        mkdir -p $P/$d
        ( [ -n "$x" ] && export ${x//+/ }; run $P/$d $c $(step_of $c) )
    done
else
    for r in $(seq 1 $REPS); do
        if [ $r -gt 1 ]; then
            log "rep$((r - 1)) done; waiting for $P/go-rep$r (the data checked) before rep$r"
            n=0; until [ -e $P/go-rep$r ] || [ $n -ge 720 ]; do sleep 5; n=$((n + 1)); done
            [ -e $P/go-rep$r ] || { log "no go for rep$r after 60 min; stopping"; break; }
            log "go for rep$r"
        fi
        for c in $CFGS; do
            mkdir -p $P/rep$r
            run $P/rep$r $c $(step_of $c)
        done
    done
fi
log "chain-cap done"
