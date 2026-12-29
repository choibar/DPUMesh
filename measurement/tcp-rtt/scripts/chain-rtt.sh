#!/bin/bash
# chain-rtt.sh (tcprtt-20261208, user /goal 12-08): gRPC RTT by message size on jet2 (intra), main + the TCP entrance
# (S2-l7, the strawman's optimized proxy over TCP/IP, pods on their own PF1 VFs) vs DMA (D3-l7), one DPU proxy binary
# (linkerd2-proxy.tcprtt-fat, fat LTO, 1 codegen unit). Both as the 12-08 microbench (measurement/no-dpa intra): mock
# control plane (MOCK_POLICY_ECHO_TARGET=1, repro-23k mocks), one DPU worker on CPU 1 (main runtime and mocks on CPU 0),
# the path's interrupts on CPU 1, one connection; DMA worker busy-poll on (user 12-08). Per size rpc-size's latency phase
# (one call outstanding), 3 s warm-up + 8 s, a new client process per size. Sizes 64 B .. 256 KiB by x2 (user).
# jet2: SMT off, 2.3 GHz fixed, turbo off, uncore fixed, C6/C6P off; restored as found at the end. DPU set_emu_param stopped.
N=/home/jukebox/microservices-demo/mesh-bench/tcprtt-20261208
H=$N/helpers; MB=/home/jukebox/microservices-demo/mesh-bench; OV=$MB/overhead
P=${P_OUT:?results dir}
CFGS=${CFGS:-"S2-l7 D3-l7"}
TREE=/home/jukebox/DPUMesh-rtt
DPU=jukebox@192.168.100.2
SMT=/sys/devices/system/cpu/smt/control
CL=$P/chain.log
mkdir -p $P
cp $N/run_rpc1_rtt.py $N/chain-rtt.sh $P/
mkdir -p $P/dpu-scripts && cp $N/dpu-strawman/{env.sh,start.sh,net.sh} $MB/dpumesh/dpu-jet2-strawman/host-vf.sh $P/dpu-scripts/
export HELPERS=$H PYTHONPATH=$OV NO_PROFILE=1 MB_NS=jukebox-rpc CP_NS=jukebox-cp
export RPC1_BIN=$TREE/integrations/grpc/go/bin/rpc-size RPC1_LIB=$TREE/build/lib
export RPC1_CP=mock RPC1_MOCK_BIN_DIR=/home/jukebox/DPUMesh-nodpa/repro-23k/proxy-root/target/release
export RPC1_CONNS=1 RPC1_WARM=${RTT_WARM:-3} RPC1_DUR=${RTT_DUR:-8}
export RPC1_RATES=${RTT_SIZES:-64,128,256,512,1024,2048,4096,8192,16384,32768,65536,131072,262144}
export START_ENV='SHARD_BASE=1 MAIN_CPUS=0 MOCK_CPUS=0'
RST=LINKERD2_PROXY_OUTBOUND_SERVER_HTTP2_MAX_PENDING_ACCEPT_RESET_STREAMS=100000
ID=default.jukebox-rpc.serviceaccount.identity.linkerd.cluster.local
REV="test/strawman-rtt $(git -C $TREE rev-parse --short HEAD) (main 08c7061) proxy $(git -C $TREE rev-parse --short HEAD:linkerd2-proxy) linkerd2-proxy.tcprtt-fat (fat LTO, 1 codegen unit)"
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a $CL; }
sudo2() { "$H/sudo2" "$@"; }
dpussh() { ssh -o BatchMode=yes -o ConnectTimeout=10 $DPU "$@"; }
dpusudo() { cat $H/.pw | ssh -o BatchMode=yes $DPU "sudo -S -p '' $*"; }
deep() { sudo2 sh -c "for c in /sys/devices/system/cpu/cpu[0-9]*; do [ -e \$c/cpuidle/state3/disable ] || continue; echo $1 > \$c/cpuidle/state3/disable; echo $1 > \$c/cpuidle/state4/disable; done"; }
show2() {
    echo "smt $(cat $SMT) online $(cat /sys/devices/system/cpu/online); no_turbo $(cat /sys/devices/system/cpu/intel_pstate/no_turbo)" \
         "gov $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor) $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_min_freq)-$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_max_freq);" \
         "uncore $(for d in /sys/devices/system/cpu/intel_uncore_frequency/uncore0*; do echo -n "$(basename $d) $(cat $d/min_freq_khz)-$(cat $d/max_freq_khz) "; done);" \
         "idle states (1 = disabled) $(for s in /sys/devices/system/cpu/cpu0/cpuidle/state*; do echo -n "$(cat $s/name)=$(cat $s/disable) "; done);" \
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
    log "jet2 at end (before restore): $(show2)"
    if [ "${FOUND_SET:-0}" = 1 ]; then log "jet2 left as found (it was in the measurement state already): $(show2)"; else
    if [ "${UNC_FOUND:-}" = pinned ]; then sudo2 bash $OV/uncore.sh pin > /dev/null 2>&1; else sudo2 bash $OV/uncore.sh restore > /dev/null 2>&1; fi
    sudo2 bash $OV/cpu.sh restore > /dev/null 2>&1; deep "${C6_FOUND:-0}"
    if [ "${SMT_BEFORE:-on}" = on ]; then sudo2 sh -c "echo on > $SMT"; deep "${C6_FOUND:-0}"; fi
    log "jet2 restored: $(show2)"; fi
    log "leftovers: jet2 vfs $(cat /sys/class/net/ens4f1np1/device/sriov_numvfs) | dpu $(dpussh 'ip netns list; pgrep -fa "linkerd2-proxy|mock-" | head -3' 2>&1 | paste -sd' ')"
    log "chain-rtt end"
}
[ -s $H/.pw ] || { echo "no $H/.pw"; exit 1; }
log "chain-rtt start -> $P (cfgs $CFGS; sizes $RPC1_RATES; warm $RPC1_WARM s, measured $RPC1_DUR s)"
UNC_FOUND=pinned
for d in /sys/devices/system/cpu/intel_uncore_frequency/uncore0*; do [ "$(cat $d/min_freq_khz)" = "$(cat $d/max_freq_khz)" ] || UNC_FOUND=free; done
C6_FOUND=$(cat /sys/devices/system/cpu/cpu0/cpuidle/state3/disable)
trap fin EXIT
trap 'exit 143' TERM INT HUP
SMT_BEFORE=$(cat $SMT)
FOUND_SET=0; knobs_ok && FOUND_SET=1
log "jet2 before: $(show2) | users: $(who | awk '{print $1}' | sort -u | tr '\n' ' ')| jihoon processes: $(pgrep -u jihoon | wc -l)"
sudo2 sh -c "echo off > $SMT"
knobs_on
log "jet2 set: $(show2)"
knobs_ok || { log "jet2 knobs not as required, stop"; exit 1; }
log "cluster: $(kubectl get nodes --no-headers | awk '{print $1}' | paste -sd' '); other pods on jet2: $(kubectl get pods -A -o wide --no-headers --field-selector spec.nodeName=jet2 | awk '$1!="kube-system" && $1!="'$MB_NS'" {print $1"/"$2}' | paste -sd' ')"
log "dpu: $(dpussh 'echo "$(nproc) CPUs, kernel $(uname -r), up since $(uptime -s); users $(who | cut -d" " -f1 | sort -u | paste -sd" "); other users processes >1% CPU: $(ps -eo user,pcpu,comm --no-headers | awk "\$1!=\"jukebox\" && \$1!=\"root\" && \$2>1" | head -3 | paste -sd,)"')"
log "tree: $REV | host lib $(md5sum $RPC1_LIB/libdpumesh.so.6 | cut -c1-12), rpc-size $(md5sum $RPC1_BIN | cut -c1-12) | dpu proxy $(dpussh md5sum tcprtt/linkerd2-proxy.tcprtt-fat | cut -c1-12)"
EMU_BEFORE=$(dpussh systemctl is-active set_emu_param)
dpusudo systemctl stop set_emu_param
log "dpu set_emu_param: $EMU_BEFORE -> $(dpussh systemctl is-active set_emu_param)"
for cfg in $CFGS; do
    knobs_ok || { knobs_on; knobs_ok || { log "$cfg: jet2 knobs not as required, stop"; exit 1; }; }
    case $cfg in
    S2-l7) ENV=(STRAWMAN_OB='~/tcprtt/ob-bench-strawman' "STRAWMAN_PROXY_ENV=W=1 DMESH_TCP_WORKLOAD=$ID $RST" STRAWMAN_RFS=32768
                STRAWMAN_IRQ_CPUS=1 STRAWMAN_VF=1 "DPU_REV=$REV; TCP entrance W=1, pods on their own PF1 VFs, mock CP") ;;
    D3-l7) ENV=(DPU_OB='~/tcprtt/ob-bench' "DPU_PROXY_ENV=W=1 DMESH_BUSY_POLL=1 DMESH_DPA_MUX=64 $RST" IRQ_CPUS=1
                "DPU_REV=$REV; DMA W=1 busy-poll, mock CP") ;;
    esac
    log "$cfg start: ${ENV[*]}"
    ( cd $OV && env "${ENV[@]}" python3 $P/run_rpc1_rtt.py $P $cfg ) >> $P/driver.out 2>&1
    log "$cfg rc=$?"
    grep -E "== $cfg|prime|r[0-9]+:|!!|ends|path:|dnat|dpu proxy|vf path|mocks" $P/run.log | tail -n 40 | cut -c1-300 | sed 's/^/    /' >> $CL
done
log "chain-rtt done"
