#!/bin/bash
# chain-rpcsize.sh: one unary gRPC echo as the message grows (run_rpcsize.py), TCP vs the strawman vs DPUMesh with every
# open PR merged (2026-11-18, the user: "너가 모든 측정 다 해서 결과 말해줘": which workloads widen the strawman-DPUMesh gap).
#   N0         no mesh, the client dials the server's ClusterIP over TCP
#   S2         the strawman: the client's connection over PF1 to the DPU proxy's TCP entrance, mock control plane;
#              W=15 work-stealing runtime (DMESH_TCP_STEAL=1, DMESH_FLOW_STATS=0), SF interrupts on DPU CPUs 0,4,8,12
#              (the OB curve's setting, results/strawman-curve-20261118-noc6)
#   G1-allpr   DPUMesh, test/all-prs a777e23 host library + linkerd2-proxy.allpr (DPU ~/DPUMesh-ec), mock control plane,
#              W=15 DMESH_DPA_MUX=64 event-driven, interrupts CPU 0 (the OB curve's setting)
# rpc-size from test/all-prs (~/DPUMesh-allpr/integrations/grpc/go/bin/rpc-size); sizes 64 B .. 256 KiB; per size latency
# (one call outstanding), rate (open loop at RPC_RATES), max (4 connections x 16 outstanding), 8 s each after 3 s warm-up.
# jet2: SMT off, 2.3 GHz fixed, turbo off, uncore fixed, C6/C6P off; restored on exit.
S=/tmp/claude-1002/-home-jukebox-DPUMesh/b23af6f8-4bfe-477b-8f14-51c64dc9e56a/scratchpad
H=$S/helpers; MB=/home/jukebox/microservices-demo/mesh-bench; OV=$MB/overhead; R=$MB/results
P=${P_OUT:-$R/rpcsize-allpr-20261118-noc6}
SMT=/sys/devices/system/cpu/smt/control
CL=$P/chain.log
mkdir -p $P
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a $CL; }
sudo2() { "$H/sudo2" "$@"; }
deep() { sudo2 sh -c "for c in /sys/devices/system/cpu/cpu[0-9]*; do [ -e \$c/cpuidle/state3/disable ] || continue; echo $1 > \$c/cpuidle/state3/disable; echo $1 > \$c/cpuidle/state4/disable; done"; }
show2() {
    echo "smt $(cat $SMT) online $(cat /sys/devices/system/cpu/online); no_turbo $(cat /sys/devices/system/cpu/intel_pstate/no_turbo)" \
         "gov $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor) $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_min_freq)-$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_max_freq);" \
         "uncore $(for d in /sys/devices/system/cpu/intel_uncore_frequency/uncore0*; do echo -n "$(basename $d) $(cat $d/min_freq_khz)-$(cat $d/max_freq_khz) "; done);" \
         "C6/C6P cpu0 $(cat /sys/devices/system/cpu/cpu0/cpuidle/state3/disable)$(cat /sys/devices/system/cpu/cpu0/cpuidle/state4/disable) cpu15 $(cat /sys/devices/system/cpu/cpu15/cpuidle/state3/disable)$(cat /sys/devices/system/cpu/cpu15/cpuidle/state4/disable)"
}
fin() {
    log "jet2 at end (before restore): $(show2)"
    sudo2 bash $OV/uncore.sh restore > /dev/null 2>&1; sudo2 bash $OV/cpu.sh restore > /dev/null 2>&1; deep 0
    [ "${SMT_BEFORE:-on}" = on ] && { sudo2 sh -c "echo on > $SMT"; deep 0; }
    log "jet2 restored: $(show2)"
}
[ -s $H/.pw ] || { echo "no $H/.pw"; exit 1; }
log "chain-rpcsize start -> $P"
trap fin EXIT
trap 'exit 143' TERM INT HUP
SMT_BEFORE=$(cat $SMT)
sudo2 sh -c "echo off > $SMT"; sudo2 bash $OV/cpu.sh fix > /dev/null; sudo2 bash $OV/uncore.sh pin > /dev/null; deep 1
log "jet2 set: $(show2)"
cd $OV
export HELPERS=$H PYTHONPATH=$OV \
    RPC_BIN=/home/jukebox/DPUMesh-allpr/integrations/grpc/go/bin/rpc-size RPC_LIB_N0=/home/jukebox/DPUMesh-allpr/build/lib \
    RPC_LIB_allpr=/home/jukebox/DPUMesh-allpr/build/lib RPC_PROXY_allpr=linkerd2-proxy.allpr \
    DPU_OB='~/DPUMesh-ec/ob-bench' DPU_PROXY_ENV='W=15 DMESH_DPA_MUX=64 DMESH_BUSY_POLL=0' \
    START_ENV='SHARD_BASE=1 MAIN_CPUS=0 MOCK_CPUS=0' IRQ_CPUS=0 \
    STRAWMAN_PROXY_ENV="${STRAWMAN_PROXY_ENV:-W=15 DMESH_TCP_STEAL=1 DMESH_FLOW_STATS=0}" STRAWMAN_IRQ_CPUS=${STRAWMAN_IRQ_CPUS:-each:0,4,8,12} \
    RPC_SIZES=64,1024,4096,16384,65536,262144 RPC_RATES=5000,5000,4000,2000,1000,300 \
    RPC_PHASES=latency,rate,max RPC_CONNS=4 RPC_M=16 RPC_DUR=8s
python3 run_rpcsize.py $P ${CFGS:-N0,S2,G1-allpr} >> $P/driver.out 2>&1
log "run_rpcsize rc=$?"
log "chain-rpcsize done"
