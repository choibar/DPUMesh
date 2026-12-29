#!/bin/bash
# wake-prof.sh (wake-20261207, 12-07 user: "응 측정해줘. 논문에 넣을 수 있도록 해줘"): where the DPU worker's time goes.
# Proxy 1571c92b (DMESH_LOOP_STATS). Three configurations, once each, the worker loop's counters on (one line a second in the
# proxy log) and DPU_PERF=1 (after each measured point a second client at the same rate and perf record -a -F 999 for 4.5 s,
# leaf samples; the measured window carries no profiler): DPUMesh (lw-p: 500, 1,000, 1,500, 2,000, 4,000, 8,000, 12,000
# calls/s), one completion per pass with no sleep (lp-p) and one completion per wake (ld-p) at 500, 1,000, 1,500. Into
# results/wake-prof-20261207. Waits until nobody else uses the hardware before each run; the password file goes at the end.
N=/home/jukebox/microservices-demo/mesh-bench/wake-20261207
R=/home/jukebox/microservices-demo/mesh-bench/results
P=$R/wake-prof-20261207
source <(sed -n '/^log() {/,/^ALL=\$(seq/p' $N/wake-main.sh | sed '$d')
mkdir -p $P
for s in lw-p:LW:500,1000,1500,2000,4000,8000,12000 lp-p:LP:500,1000,1500 ld-p:LD:500,1000,1500; do
    IFS=: read -r d m rates <<< "$s"
    free; cp $N/chain-nodpa.sh $P/chain-nodpa.$d.sh
    log "$m: $d at $rates"
    ( cd $P && env DPU_PERF=1 NODPA_RATES=$rates P_OUT=$P RUNS="$d:$m" bash $P/chain-nodpa.$d.sh > $P/chain-$d.out 2>&1 )
    log "$d end: $(tail -1 $P/chain-$d.out); points $(ls -d $P/$d/D3-l7/r* 2>/dev/null | wc -l), perf files $(ls $P/$d/D3-l7/r*/dpu_perf.txt.gz 2>/dev/null | wc -l), loop lines $(grep -c dmesh-loop $P/$d/D3-l7/proxy-*.log 2>/dev/null)"
done
log "wake-prof end"
