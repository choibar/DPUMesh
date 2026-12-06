#!/bin/bash
# A0 (Arm transfers with DPUMesh's worker setting, DMESH_BUSY_POLL=0): two sweeps into results/nodpa-a0-20261206-noc6,
# then the instruction pass into results/nodpa-a0-inst-20261206-noc6. Each chain from its own copy of chain-nodpa.sh;
# before each, nobody else on the DPU. The runtime sudo password file goes at the end.
N=/home/jukebox/microservices-demo/mesh-bench/nodpa-20261206
R=/home/jukebox/microservices-demo/mesh-bench/results
log() { echo "[$(date +%H:%M:%S)] $*"; }
trap 'rm -f $N/helpers/.pw; log "password file removed"' EXIT
free() {
    while :; do
        o=$(timeout 30 ssh -o BatchMode=yes jukebox@192.168.100.2 'who | awk "{print \$1}" | grep -v jukebox | sort -u | tr "\n" " "; pgrep -f "[l]inkerd2-proxy|[d]pumesh_dpu|[d]mesh-router" | head -1')
        [ -z "$(echo $o | tr -d ' ')" ] && return
        log "DPU in use ($o), waiting"; sleep 120
    done
}
free
M=$R/nodpa-a0-20261206-noc6; mkdir -p $M
cp $N/chain-nodpa.sh $M/chain-nodpa.run.sh
log "sweeps -> $M"
( cd $M && P_OUT=$M RUNS="a0-1:A0 a0-2:A0" bash $M/chain-nodpa.run.sh > $M/chain.out 2>&1 )
log "sweeps: $(tail -1 $M/chain.out)"
free
I=$R/nodpa-a0-inst-20261206-noc6; mkdir -p $I
cp $N/chain-nodpa.sh $I/chain-nodpa.run.sh
log "instruction pass -> $I"
( cd $I && DPU_INST=1 NODPA_RATES=500,1000,2000,4000,8000,12000 P_OUT=$I RUNS="a0-i:A0" bash $I/chain-nodpa.run.sh > $I/chain.out 2>&1 )
log "instruction pass: $(tail -1 $I/chain.out)"
log "a0-main end"
