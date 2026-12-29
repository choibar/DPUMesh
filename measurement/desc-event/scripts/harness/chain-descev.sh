#!/bin/bash
# chain-descev.sh (descev-20261208, user 12-08 /goal): the intra microbench of measurement/no-dpa (chain-nodpa-fat.sh as it
# ran for nodpa-intra1-mock-20261208, copied; mock control plane, busy-poll, one connection, one DPU core) on the tree
# test/desc-event (main 08c7061 + DMESH_NETNS/probe proxy + rpc-size fix + the DESC_EVENT switch), with its own fat-LTO DPU
# proxy (linkerd2-proxy.descev-fat) and host library. Modes: Mbp = DPUMesh as is (busy-poll); E = the same with descriptor
# events (DPU DMESH_DESC_EVENT=1, pods DPUMESH_DESC_EVENT=1: the reverse DPA thread sends each descriptor as a Comch event
# to the host flow slot's consumer instead of the slot ring + sync event). Everything else is the copied chain.
# --- header of the copied chain:
# chain-nodpa-fat.sh (nodpainter-20261208/intra1, user 12-08): chain-nodpa.sh on inter's tree and binaries, the DPU proxy
# built with fat LTO over one codegen unit (ob-bench-cpns-fat), one connection, rates per run (RUNS <dir>:<mode>:<rates>).
# chain-nodpa.sh (nodpainter-20261208/intra1, user 12-08: intra again with ONE connection, NODPA_CONNS=1; otherwise
# the nodpamain-20261207 chain as it ran. Its header:)
# chain-nodpa.sh (nodpamain-20261207: the nodpa-20261206 chain on the tree test/nodpa-main = test/arm-dma-pr with main
# 069f16b merged, on the shared cluster in our own namespaces; nothing else changed): the one-DPU-core Go gRPC microbench of measurement/microbench, its Optimized transport
# configuration (D3-l7) exactly as the 11-23 aligned run (mesh-bench/aligned-20261123/chain-rpc1-aligned.sh, which this file
# copies: the same node knobs, DPU state, control plane path, netns strawman, pods, rates, stop rule, harness), on the
# DPUMesh tree test/arm-dma-pr (main + PR feature/sf-and-policy-order + DMESH_ARM_DMA / DMESH_HOST_FWD + DMESH_NETNS), one
# proxy binary (linkerd2-proxy.nodpa) and one host library for every configuration. What differs between runs is listed in
# nodpa_env below (the DPU proxy's DMESH_ARM_DMA, DMESH_HOST_FWD, DMESH_BUSY_POLL and W; the pods' DPUMESH_HOST_FWD).
# RUNS="<dir>:<mode> ...": the runs in order; P_OUT the results dir. The harness keeps each run's DPU proxy log (with the
# Arm and host transfer counters) in <dir>/D3-l7/.
#
# (header of the copied chain)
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
S=/home/jukebox/microservices-demo/mesh-bench/descev-20261208
export HELPERS=$S/helpers
TREE=/home/jukebox/DPUMesh-descev  # test/desc-event
export RPC1_BIN=${RPC1_BIN:-$S/bin/rpc-size} RPC1_LIB=${RPC1_LIB:-$TREE/build/lib}   # overridable for one-variable checks
if [ "${NODPA_CP:-l5d}" = mock ]; then export RPC1_CP=mock RPC1_MOCK_BIN_DIR=/home/jukebox/DPUMesh-nodpa/repro-23k/proxy-root/target/release; fi
# 12-07 (user): one shared cluster (control plane rapids4, workers jet1 and jet2), each person in their own namespaces
export MB_NS=jukebox-rpc CP_NS=jukebox-cp
# aligned-20261123 (user 2026-11-23: every strawman configuration with the same settings): D3-l7 in the TCP strawman's network
# namespace (DPU ob-bench-cpns, linkerd2-proxy.allpr-ns = 2291fa80 + DMESH_NETNS, control plane by ClusterIP over PF1's SF,
# jet2's host-net.sh up while D3 runs); everything else as this chain's original (goal-20261120)
H=$HELPERS; MB=/home/jukebox/microservices-demo/mesh-bench; OV=$MB/overhead; RES=$MB/results
P=${P_OUT:?results dir}
REPS=${REPS:-3}
CFGS=${CFGS:-"L1-l7 L1p-l7 S2-l7 D3-l7"}
DPU=jukebox@192.168.100.2
CPSETUP=$MB/dpumesh/dpu-jet2-cp/cp-setup.sh
SMT=/sys/devices/system/cpu/smt/control
CL=$P/chain.log
mkdir -p $P
cp $OV/run_rpc1.py $OV/run_cap.py $OV/run_rpc1_ns.py $S/run_rpc1_nodpa.py $S/chain-descev.sh $S/descev.sh $P/   # the harness as it ran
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
    # as found (nodpainter-20261208): uncore pinned or not, C6/C6P disabled or not
    if [ "${UNC_FOUND:-}" = pinned ]; then sudo2 bash $OV/uncore.sh pin > /dev/null 2>&1; else sudo2 bash $OV/uncore.sh restore > /dev/null 2>&1; fi
    sudo2 bash $OV/cpu.sh restore > /dev/null 2>&1; deep "${C6_FOUND:-0}"
    if [ "${SMT_BEFORE:-on}" = on ]; then sudo2 sh -c "echo on > $SMT"; deep 0; fi
    log "jet2 restored: $(show2)"
    log "leftovers: host $(sudo2 bash $MB/dpumesh/dpu-jet2-strawman/host-net.sh status 2>&1 | head -1) | dpu $(dpussh 'ip netns list; pgrep -fa linkerd2-proxy | head -2' 2>&1 | paste -sd' ')"
    log "chain-cap end"
}
[ -s $H/.pw ] || { echo "no $H/.pw"; exit 1; }
log "chain-cap start -> $P (runs ${RUNS:-reps}; layout ${CAP_SERVICES:-15} services x ${CAP_SERVERS_PER_SVC:-1} servers; ks ${CAP_KS:-default}; reps $REPS; cfgs $CFGS)"
quiet 2
UNC_FOUND=pinned
for d in /sys/devices/system/cpu/intel_uncore_frequency/uncore0*; do [ "$(cat $d/min_freq_khz)" = "$(cat $d/max_freq_khz)" ] || UNC_FOUND=free; done
C6_FOUND=$(cat /sys/devices/system/cpu/cpu0/cpuidle/state3/disable)
trap fin EXIT
trap 'exit 143' TERM INT HUP
SMT_BEFORE=$(cat $SMT)
log "jet2 before: $(show2) | users: $(who | awk '{print $1}' | sort -u | tr '\n' ' ')| jihoon processes: $(pgrep -u jihoon | wc -l)"
sudo2 sh -c "echo off > $SMT"
knobs_on
log "jet2 set: $(show2)"
knobs_ok || { log "jet2 knobs not as required, stop"; exit 1; }
log "cluster: $(kubectl get nodes --no-headers | awk '{print $1}' | paste -sd' '); Linkerd $(kubectl -n linkerd get pods -o wide --no-headers | awk '{print $1"@"$7}' | paste -sd' '); other pods on jet2: $(kubectl get pods -A -o wide --no-headers --field-selector spec.nodeName=jet2 | awk '$1!="kube-system" && $1!="linkerd" && $1!="'$MB_NS'" {print $1"/"$2}' | paste -sd' ')"
log "dpu: $(dpussh 'echo "$(nproc) CPUs, kernel $(uname -r), up since $(uptime -s); THP $(cat /sys/kernel/mm/transparent_hugepage/enabled); irqbalance $(systemctl is-active irqbalance); users $(who | cut -d" " -f1 | sort -u | paste -sd" "); other users processes >1% CPU: $(ps -eo user,pcpu,comm --no-headers | awk "\$1!=\"jukebox\" && \$1!=\"root\" && \$2>1" | head -3 | paste -sd,)"')"
log "tree: $(git -C $TREE log --oneline -1) | proxy $(git -C $TREE rev-parse --short=8 HEAD:linkerd2-proxy) | host lib $(md5sum $RPC1_LIB/libdpumesh.so.6 | cut -c1-12), rpc-size $(md5sum $RPC1_BIN | cut -c1-12) | dpu proxy $(dpussh md5sum descev/linkerd2-proxy.descev-fat | cut -c1-12)"
EMU_BEFORE=$(dpussh systemctl is-active set_emu_param)
dpusudo systemctl stop set_emu_param
log "dpu set_emu_param: $EMU_BEFORE -> $(dpussh systemctl is-active set_emu_param) (stopped for the chain: its 60 s sensor poll is not ours)"
log "control plane (strawman identity): $(bash $CPSETUP up 2>&1 | tail -1)"
log "control plane (DPUMesh identity + forwarding): $(DPU_OB=DPUMesh-nodpa/ob-bench-cp bash $CPSETUP up 2>&1 | tail -1)"
CPADDR="CP_ID_ADDR=$(kubectl -n linkerd get svc linkerd-identity -o jsonpath='{.spec.clusterIP}'):8080 CP_DST_ADDR=$(kubectl -n linkerd get svc linkerd-dst -o jsonpath='{.spec.clusterIP}'):8086 CP_POL_ADDR=$(kubectl -n linkerd get pod -l linkerd.io/control-plane-component=destination -o jsonpath='{.items[0].status.podIP}'):8090"
log "D3 control plane (namespace strawman): $CPADDR"
: > $P/no-services.txt
dnet() {    # dnet up|down: jet2's side of the PF1 network (host-net.sh, no backend ClusterIPs: only D3's control plane path)
    if [ "$1" = up ]; then log "  host net for D3: $(sudo2 bash $MB/dpumesh/dpu-jet2-strawman/host-net.sh up $P/no-services.txt 2>&1 | head -1)"
    else log "  host net for D3: $(sudo2 bash $MB/dpumesh/dpu-jet2-strawman/host-net.sh down 2>&1 | tail -1)"; fi
}
run() {   # run <results dir> <cfg> <step>
    knobs_ok || { knobs_on; knobs_ok || { log "$2: jet2 knobs not as required, stop"; exit 1; }; }
    quiet 1
    nodpa_env $3
    log "$2 ($3) start -> $1: ${CAP_ENV[*]}"
    local n0; n0=$(wc -l < $1/run.log 2>/dev/null || echo 0)
    dnet up
    ( cd $OV && env "${CAP_ENV[@]}" python3 $P/run_rpc1_nodpa.py $1 $2 ) >> $1/driver.out 2>&1
    log "$2 rc=$?"
    dnet down
    tail -n +$((n0 + 1)) $1/run.log | grep -E "prime|evidence|r[0-9]+:|!!|ends|flow_check|redirect|dpu proxy|pinned|threads" | cut -c1-420 | sed 's/^/    /' >> $CL
}
nodpa_env() {   # nodpa_env <mode>: the D3-l7 step of the aligned chain on ONE core (CPU 1), and what this run changes
    local base="DMESH_DPA_MUX=64 $RST DPU_NETNS=strawman SF_IRQ_CPUS=1 $CPADDR" w=1 irq=1 dpu pod= rates conns=${NODPA_CONNS:-1}
    # NODPA_CP=mock (user 2026-12-08: as youngmin's repro-23k): the DPU's mocks, the proxy in the DPU's root namespace
    [ "${NODPA_CP:-l5d}" = mock ] && base="DMESH_DPA_MUX=64 $RST"
    case $1 in
    E)   dpu="DMESH_BUSY_POLL=1 DMESH_DESC_EVENT=1"; pod="DPUMESH_DESC_EVENT=1" ;;   # descev: each descriptor a Comch event
    M)   dpu="DMESH_BUSY_POLL=0" ;;                                  # main + PR: the DPA both ways (the published setting)
    Mbp) dpu="DMESH_BUSY_POLL=1" ;;                                  # the same, the worker busy-polls (A's polling, DPA moves)
    A)   dpu="DMESH_BUSY_POLL=1 DMESH_ARM_DMA=both" ;;               # the Arm core both ways; its forward polling needs busy-poll
    A0)  dpu="DMESH_BUSY_POLL=0 DMESH_ARM_DMA=both" ;;               # A with DPUMesh's worker setting (busy-poll off): only the transport differs from M
    As)  dpu="DMESH_BUSY_POLL=0 DMESH_ARM_DMA=both DMESH_ARM_SLEEP=1" ;;   # A whose poller sleeps after 50 us of still tails; a post that finds it asleep wakes it
    B)   dpu="DMESH_BUSY_POLL=0 DMESH_HOST_FWD=1 DMESH_ARM_DMA=rev"; pod="DPUMESH_HOST_FWD=1" ;;   # host -> DPU by the host
    Bbp) dpu="DMESH_BUSY_POLL=1 DMESH_HOST_FWD=1 DMESH_ARM_DMA=rev"; pod="DPUMESH_HOST_FWD=1" ;;   # B with the worker busy-polling (user 12-08)
    M2)  dpu="DMESH_BUSY_POLL=0"; w=2; irq=1-2 ;;                    # two DPU cores (CPUs 1-2)
    A2)  dpu="DMESH_BUSY_POLL=1 DMESH_ARM_DMA=both"; w=2; irq=1-2 ;;
    A02) dpu="DMESH_BUSY_POLL=0 DMESH_ARM_DMA=both"; w=2; irq=1-2 ;;   # A0 on two DPU cores (CPUs 1-2), as M2
    # every DPU core (12-06 user): 15 workers on CPUs 1-15, the main runtime on CPU 0; 16 connections so that every worker
    # gets one (a connection stays on one worker; with 4 at most 4 workers work)
    M16)  dpu="DMESH_BUSY_POLL=0"; w=15; irq=1-15; conns=16 ;;
    B16)  dpu="DMESH_BUSY_POLL=0 DMESH_HOST_FWD=1 DMESH_ARM_DMA=rev"; pod="DPUMESH_HOST_FWD=1"; w=15; irq=1-15; conns=16 ;;
    As16) dpu="DMESH_BUSY_POLL=0 DMESH_ARM_DMA=both DMESH_ARM_SLEEP=1"; w=15; irq=1-15; conns=16 ;;
    *) log "unknown mode $1"; exit 1 ;;
    esac
    rates=${NODPA_RUN_RATES:-${NODPA_RATES:-$(seq -s, 500 500 $((w > 2 ? 120000 : 18000 * w)))}}
    CAP_ENV=(DPU_OB='~/descev/ob-bench' "DPU_PROXY_ENV=W=$w $dpu $base" IRQ_CPUS=$irq "RPC1_POD_ENV=$pod" RPC1_CONNS=$conns
             RPC1_INST_CPUS=1-$w
             RPC1_RATES=$rates "DPU_REV=test/desc-event $(git -C $TREE rev-parse --short HEAD) proxy $(git -C $TREE rev-parse --short=8 HEAD:linkerd2-proxy) linkerd2-proxy.descev-fat (fat LTO, 1 codegen unit); mode $1: W=$w $dpu; pods $pod; conns $conns")
}
step_of() { case $1 in L1*) echo 1;; S2*) echo 2;; D3*) echo 3;; *) echo 0;; esac; }
for rc in ${RUNS:?RUNS="<dir>:<mode>[:<rates>] ..."}; do
    IFS=: read -r d m NODPA_RUN_RATES <<< "$rc"
    mkdir -p $P/$d
    run $P/$d D3-l7 $m
done
log "chain-cap done"
