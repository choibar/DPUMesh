#!/bin/bash
# wake-next.sh (wake-20261207, 12-07 user: "그 구성 추가해서 재줘. 그리고 한번씩만 재도 돼"): after wake-main.sh ends, the
# DPU worker taking one completion per loop pass without sleeping between (DMESH_WAKE_EACH=pass; proxy 924805ba): push and
# build the tree on the DPU (incremental), then one sweep into results/wake-20261207-noc6 (wp-1) and the instruction pass
# into results/wake-inst-20261207-noc6 (wp-i). The password comes back from the private copy wake-main's end removed, and
# both copies go at the end.
N=/home/jukebox/microservices-demo/mesh-bench/wake-20261207
R=/home/jukebox/microservices-demo/mesh-bench/results
PW=/tmp/claude-1002/s/652902970745/scratchpad/wake-pw
log() { echo "[$(date +%H:%M:%S)] $*"; }
trap 'rm -f $N/helpers/.pw $PW; log "password files removed"' EXIT
while pgrep -f "bash $N/wake-main.sh" > /dev/null; do sleep 20; done
log "wake-main ended: $(tail -1 $R/wake-main-20261207.out)"
(umask 077; cp $PW $N/helpers/.pw)
bash $N/push.sh 2>&1 | tail -1
timeout 3000 ssh -o BatchMode=yes jukebox@192.168.100.2 'bash ~/DPUMesh-nodpa/build.sh > ~/wake-build2.log 2>&1; echo "build rc=$?"' || { log "build failed"; exit 1; }
m=$(ssh -o BatchMode=yes jukebox@192.168.100.2 'strings ~/DPUMesh-nodpa/linkerd2-proxy/target/release/linkerd2-proxy.nodpa | grep -c "DMESH_WAKE_EACH=pass"; md5sum ~/DPUMesh-nodpa/linkerd2-proxy/target/release/linkerd2-proxy.nodpa | cut -c1-12' | paste -sd' ')
log "dpu proxy: $m (pass-string count, md5)"
case "$m" in 0*) log "the new binary lacks the switch, stop"; exit 1 ;; esac
# the runner's functions (free, chain, measure, state) without its runs
source <(sed -n '/^log() {/,/^ALL=\$(seq/p' $N/wake-main.sh | sed '$d')
trap 'rm -f $N/helpers/.pw $PW; log "password files removed"' EXIT    # the sourced block set its own
ALL=$(seq -s, 500 500 18000) INST=500,1000,2000,4000,8000,12000
M=$R/wake-20261207-noc6 I=$R/wake-inst-20261207-noc6
chain $M wp-1 WP $ALL; measure $M wp 1 WP $ALL
chain $I wp-i WP $INST inst; measure $I wp i WP $INST inst
log "wake-next end"
