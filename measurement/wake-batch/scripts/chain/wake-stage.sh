#!/bin/bash
# wake-stage.sh (wake-20261207, 12-07 user: "Linkerd 안의 어느 단계가 나눠지는지 확인해봐"): the stage profile. DPUMesh (ls-w:
# 1,000, 1,500, 2,000, 4,000, 8,000, 12,000 calls/s) and one completion per pass (ls-p: 1,000, 1,500), once each, the worker
# loop's counters on and DPU_PROF2=1 (run_rpc1_nodpa.py: after each measured point a second client at the same rate; on the
# worker CPU perf record of instructions, then of cycles, then perf stat of cycles, instructions, cache refills and stall
# cycles). Into results/wake-stage-20261207. Waits until nobody else uses the hardware; the password file goes at the end.
N=/home/jukebox/microservices-demo/mesh-bench/wake-20261207
R=/home/jukebox/microservices-demo/mesh-bench/results
P=$R/wake-stage-20261207
source <(sed -n '/^log() {/,/^ALL=\$(seq/p' $N/wake-main.sh | sed '$d')
mkdir -p $P
for s in ls-w:LW:1000,1500,2000,4000,8000,12000 ls-p:LP:1000,1500; do
    IFS=: read -r d m rates <<< "$s"
    free; cp $N/chain-nodpa.sh $P/chain-nodpa.$d.sh
    log "$m: $d at $rates"
    ( cd $P && env DPU_PROF2=1 NODPA_RATES=$rates P_OUT=$P RUNS="$d:$m" bash $P/chain-nodpa.$d.sh > $P/chain-$d.out 2>&1 )
    log "$d end: $(tail -1 $P/chain-$d.out); points $(ls -d $P/$d/D3-l7/r* 2>/dev/null | wc -l), profiles $(ls $P/$d/D3-l7/r*/dpu_prof.json 2>/dev/null | wc -l)"
done
log "wake-stage end"
