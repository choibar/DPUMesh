#!/bin/bash
# push.sh (descev-20261208): the measured tree to jet2's DPU, ~/descev: jet2 /home/jukebox/DPUMesh-descev (test/desc-event)
# by content without build outputs, and its linkerd2-proxy 385aa3d6 from /home/jukebox/DPUMesh-nodpainter/linkerd2-proxy
# (the same commit, checked out there; the worktree has no submodule checkout); then the build script and, once, the DPU
# start scripts as ~/descev/ob-bench (a copy of ~/DPUMesh-nodpa/ob-bench-cpns-fat with BIN = linkerd2-proxy.descev-fat).
set -eu
N=$(cd "$(dirname "$0")" && pwd)
DPU=jukebox@192.168.100.2
SRC=/home/jukebox/DPUMesh-descev
PX=/home/jukebox/DPUMesh-nodpainter/linkerd2-proxy
git -C "$SRC" status --short | grep -v '^??' && { echo "uncommitted changes in $SRC"; exit 1; }
[ "$(git -C $PX rev-parse HEAD)" = "$(git -C $SRC rev-parse HEAD:linkerd2-proxy)" ] || { echo "proxy source is not the tree's commit"; exit 1; }
git -C "$PX" status --short | grep -v '^??' && { echo "uncommitted changes in $PX"; exit 1; }
echo "tree $(git -C $SRC rev-parse --short HEAD), proxy $(git -C $PX rev-parse --short HEAD)"
EX=(--exclude .git --exclude /src/transport/build --exclude /build --exclude 'target/' --exclude /measurement
    --exclude /research_notes --exclude /paper --exclude /bench-results --exclude '*.pdf' --exclude 'apps/*/build'
    --exclude 'integrations/grpc/go/bin' --exclude /linkerd2-proxy --exclude /ob-bench)
rsync -rlc --no-times --delete "${EX[@]}" "$SRC/" $DPU:descev/
rsync -rlc --no-times --delete --exclude .git --exclude 'target/' "$PX/" $DPU:descev/linkerd2-proxy/
rsync -c --no-times "$N/build-dpu.sh" $DPU:descev/build-dpu.sh
ssh $DPU 'set -e; cd ~/descev
    if [ ! -d ob-bench ]; then
        cp -a ~/DPUMesh-nodpa/ob-bench-cpns-fat ob-bench
        rm -rf ob-bench/run && mkdir ob-bench/run
    fi
    sed -i "s|^BIN=.*|BIN=/home/jukebox/descev/linkerd2-proxy.descev-fat   # descev-20261208: the fat-LTO build of test/desc-event|" ob-bench/start.sh
    grep -n "^BIN=" ob-bench/start.sh'
echo "pushed: $(git -C $SRC log --oneline -1)"
