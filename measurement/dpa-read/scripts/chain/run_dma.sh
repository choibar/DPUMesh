#!/bin/bash
# run_dma.sh OUT (dparead-20261206, experiment 1): the DMA benchmark pair (apps/dma_bench) on one DPU core, the pod mux's
# two ways of finding new host->DPU work:
#   T  the tail table (DPUMesh): a pass reads the session's tail table, one 64 B line per sixteen rings
#   E  DMESH_MUX_TAILS=each: a pass reads each open ring's own producer_tail, one host read per ring
#   C  DMESH_EC_CURSOR=each: the reverse DPA thread reads the host's cursor before every batch (VARS picks them)
# DPU: dpumesh_dpu (echo, one worker, DMESH_BUSY_POLL=0, DMESH_DPA_MUX=64, DMESH_DPA_MUX_STATS=1) under taskset -c 1, the
# DOCA device's interrupts on CPU 1, a fresh process per run. Host: dpumesh_host, one process (one session), BENCH_THREADS
# = N connections (one per thread), echo of 64 B messages, BENCH_WINDOW 64 B (one message in flight per connection) or
# 4096 B (64), DUR s, on host CPUs 2-15. jet2 as the microbench: SMT off, cores 2.3 GHz fixed, uncore fixed, C6/C6P off.
# Each run: the DPU's and jet2's /proc/stat once a second. Order per repeat: N, window, then T and E (E first in repeat 2).
set -u
N=$(cd "$(dirname "$0")" && pwd)
H=$N/helpers OV=/home/jukebox/microservices-demo/mesh-bench/overhead
OUT=${1:?results dir}
REPS=${REPS:-3} NS=${NS:-"1 4 16 32"} WINS=${WINS:-"64 4096"} DUR=${DUR:-20} VARS=${VARS:-"T E"}
DPU=jukebox@192.168.100.2
DB=/home/jukebox/DPUMesh-nodpa/apps/dma_bench
HB=/home/jukebox/DPUMesh-armdma/apps/dma_bench/build/dpumesh_host
SMT=/sys/devices/system/cpu/smt/control
mkdir -p "$OUT"; CL=$OUT/run.log
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a $CL; }
sudo2() { "$H/sudo2" "$@"; }
dpussh() { ssh -o BatchMode=yes -o ConnectTimeout=10 $DPU "$@"; }
dpusudo() { cat $H/.pw | ssh -o BatchMode=yes $DPU "sudo -S -p '' $*"; }
deep() { sudo2 sh -c "for c in /sys/devices/system/cpu/cpu[0-9]*; do [ -e \$c/cpuidle/state3/disable ] || continue; echo $1 > \$c/cpuidle/state3/disable; echo $1 > \$c/cpuidle/state4/disable; done"; }
show2() {
    echo "smt $(cat $SMT) online $(cat /sys/devices/system/cpu/online); no_turbo $(cat /sys/devices/system/cpu/intel_pstate/no_turbo)" \
         "gov $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor) $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_min_freq)-$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_max_freq);" \
         "uncore $(for d in /sys/devices/system/cpu/intel_uncore_frequency/uncore0*; do echo -n "$(basename $d) $(cat $d/min_freq_khz)-$(cat $d/max_freq_khz) "; done);" \
         "cpu15 C6/C6P $(cat /sys/devices/system/cpu/cpu15/cpuidle/state3/disable)$(cat /sys/devices/system/cpu/cpu15/cpuidle/state4/disable)"
}
knobs_ok() {
    [ "$(cat $SMT)" = off ] && [ "$(cat /sys/devices/system/cpu/intel_pstate/no_turbo)" = 1 ] &&
    [ "$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_min_freq)" = 2300000 ] &&
    [ "$(cat /sys/devices/system/cpu/cpu0/cpuidle/state3/disable)$(cat /sys/devices/system/cpu/cpu15/cpuidle/state4/disable)" = 11 ]
}
dpu_stop() {   # stop our dpumesh_dpu (only a process whose binary is ours)
    dpusudo "bash -c 'for p in \$(pgrep -x dpumesh_dpu); do [ \"\$(readlink /proc/\$p/exe)\" = $DB/build/dpumesh_dpu ] || continue; kill -INT \$p; for i in \$(seq 20); do kill -0 \$p 2>/dev/null || break; sleep 0.5; done; kill -0 \$p 2>/dev/null && kill -KILL \$p; done; true'" > /dev/null 2>&1
}
fin() {
    dpu_stop
    dpussh 'pkill -f dparead-samp.sh; rm -f /tmp/dparead-samp.sh' 2>/dev/null
    log "dpu irq: $(dpusudo "env CPUS=1 bash /home/jukebox/DPUMesh-nodpa/ob-bench-cpns/irq.sh restore" 2>&1 | tail -1)"
    [ "${EMU_BEFORE:-}" = active ] && dpusudo systemctl start set_emu_param
    log "dpu set_emu_param: $(dpussh systemctl is-active set_emu_param) (was ${EMU_BEFORE:-?})"
    sudo2 bash $OV/uncore.sh restore > /dev/null 2>&1; sudo2 bash $OV/cpu.sh restore > /dev/null 2>&1; deep 0
    [ "${SMT_BEFORE:-on}" = on ] && sudo2 sh -c "echo on > $SMT"
    log "jet2 restored: $(show2)"
    log "run_dma end"
}
[ -s $H/.pw ] || { echo "no $H/.pw"; exit 1; }
trap fin EXIT
trap 'exit 143' TERM INT HUP
log "run_dma start -> $OUT (reps $REPS, N $NS, windows $WINS, $DUR s)"
log "jet2 users: $(who | awk '{print $1}' | sort -u | tr '\n' ' '); dpu users: $(dpussh "who | cut -d' ' -f1 | sort -u | paste -sd' '"); dpu procs: $(dpussh 'pgrep -fa "linkerd2-proxy|dpumesh_dpu|dmesh-router" | grep -v pgrep | head -2')"
SMT_BEFORE=$(cat $SMT)
sudo2 sh -c "echo off > $SMT"; sudo2 bash $OV/cpu.sh fix > /dev/null; sudo2 bash $OV/uncore.sh pin > /dev/null; deep 1
log "jet2 set: $(show2)"
knobs_ok || { log "jet2 knobs not as required, stop"; exit 1; }
log "binaries: dpumesh_dpu $(dpussh md5sum $DB/build/dpumesh_dpu | cut -c1-12), dpumesh_host $(md5sum $HB | cut -c1-12), host lib $(md5sum /home/jukebox/DPUMesh-armdma/build/lib/libdpumesh.so.6 | cut -c1-12), tree $(git -C /home/jukebox/DPUMesh-armdma log --oneline -1 | cut -c1-60)"
EMU_BEFORE=$(dpussh systemctl is-active set_emu_param)
dpusudo systemctl stop set_emu_param
log "dpu set_emu_param: $EMU_BEFORE -> $(dpussh systemctl is-active set_emu_param)"
log "dpu irq: $(dpusudo "env CPUS=1 bash /home/jukebox/DPUMesh-nodpa/ob-bench-cpns/irq.sh pin" 2>&1 | tail -1) $(dpussh 'grep 03:00.1 /proc/interrupts | head -1 | cut -c1-40')"
dpussh "cat > /tmp/dparead-samp.sh" <<'EOF'
#!/bin/sh
out=$1; : > "$out"
while :; do echo "T $(date +%s.%N)" >> "$out"; grep '^cpu' /proc/stat >> "$out"; sleep 1; done
EOF
run_one() {   # run_one <tag> <T|E> <N> <window>
    local tag=$1 v=$2 n=$3 win=$4 each= ok hp
    [ "$v" = E ] && each=DMESH_MUX_TAILS=each
    [ "$v" = C ] && each=DMESH_EC_CURSOR=each
    dpu_stop
    dpusudo "bash -c 'cd $DB; nohup env DMESH_MODE=echo DMESH_BUSY_POLL=0 DMESH_DPA_MUX=64 DMESH_DPA_MUX_STATS=1 $each taskset -c 1 ./build/dpumesh_dpu > /tmp/dparead-run.dpu.log 2>&1 < /dev/null &'" > /dev/null 2>&1
    ok=
    for i in $(seq 30); do dpussh 'grep -q "^dpumesh_dpu: server=" /tmp/dparead-run.dpu.log' && { ok=1; break; }; sleep 1; done
    [ -z "$ok" ] && { log "$tag: dpumesh_dpu did not start"; dpussh 'tail -3 /tmp/dparead-run.dpu.log'; return; }
    dpussh "nohup sh /tmp/dparead-samp.sh /tmp/dparead-run.dpu.stat > /dev/null 2>&1 < /dev/null &"
    ( while :; do echo "T $(date +%s.%N)"; grep '^cpu' /proc/stat; sleep 1; done ) > $OUT/$tag.host.stat 2>&1 & hp=$!
    DPUMESH_PCI_ADDR=0b:00.1 DPUMESH_POD_IP=10.0.0.1 BENCH_THREADS=$n BENCH_MODE=echo BENCH_SIZE=64 BENCH_WINDOW=$win \
        BENCH_DURATION=$DUR timeout $((DUR + 60)) taskset -c 2-15 $HB > $OUT/$tag.host.log 2>&1
    kill $hp 2>/dev/null
    dpussh 'pkill -f dparead-samp.sh' 2>/dev/null
    sleep 1
    dpu_stop
    scp -q $DPU:/tmp/dparead-run.dpu.log $OUT/$tag.dpu.log; scp -q $DPU:/tmp/dparead-run.dpu.stat $OUT/$tag.dpu.stat
    log "$tag: $(grep -o 'HOST_BENCH_DONE.*' $OUT/$tag.host.log | cut -c1-200) | $(grep -o 'DPU_BENCH_DONE.*recv_dma_per_sec=[0-9]*' $OUT/$tag.dpu.log) | $(grep -o 'reads/pass=[0-9.]*' $OUT/$tag.dpu.log | sort | uniq -c | sort -rn | head -1)"
}
for rep in $(seq 1 $REPS); do
    for n in $NS; do
        for win in $WINS; do
            if [ $((rep % 2)) = 1 ]; then order="$VARS"; else order=$(echo $VARS | awk '{for (i = NF; i > 0; i--) printf "%s ", $i}'); fi
            for v in $order; do run_one "$v-n$n-w$win-r$rep" $v $n $win; done
        done
    done
done
