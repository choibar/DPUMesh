#!/bin/bash
# A02 (Arm transfers with DPUMesh's worker setting, DMESH_BUSY_POLL=0, on two DPU workers, CPUs 1-2, as M2): two sweeps
# into results/nodpa-a02-20261206-noc6, from a copy of chain-nodpa.sh; before it, nobody else on the DPU. The runtime sudo
# password file goes at the end.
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
M=$R/nodpa-a02-20261206-noc6; mkdir -p $M
cp $N/chain-nodpa.sh $M/chain-nodpa.run.sh
log "sweeps -> $M"
( cd $M && P_OUT=$M RUNS="a02-1:A02 a02-2:A02" bash $M/chain-nodpa.run.sh > $M/chain.out 2>&1 )
log "sweeps: $(tail -1 $M/chain.out)"
log "a02-main end"

