#!/bin/bash
# push.sh (dparead-20261206, from nodpa-20261206's): the measured tree to the DPU. jet2 /home/jukebox/DPUMesh-armdma (test/arm-dma-pr) ->
# DPU ~/DPUMesh-nodpa, by content (-c --no-times: rsync -a keeps jet2's mtimes and ninja then skips rebuilds), without
# build outputs; then this set's DPU run scripts as ~/DPUMesh-nodpa/ob-bench-cpns and the build script.
set -eu
N=$(cd "$(dirname "$0")" && pwd)
DPU=jukebox@192.168.100.2
SRC=/home/jukebox/DPUMesh-armdma
git -C "$SRC" status --short | grep -v '^??' && { echo "uncommitted changes in $SRC"; exit 1; }
echo "tree $(git -C $SRC rev-parse --short HEAD), proxy $(git -C $SRC/linkerd2-proxy rev-parse --short HEAD)"
ssh -o BatchMode=yes $DPU "mkdir -p DPUMesh-nodpa/ob-bench-cpns DPUMesh-nodpa/ob-bench-cp"
rsync -rlc --no-times --delete \
    --exclude .git --exclude /src/transport/build --exclude /build --exclude 'target/' --exclude /measurement \
    --exclude /research_notes --exclude /paper --exclude /bench-results --exclude '*.pdf' \
    --exclude /ob-bench-cpns --exclude /ob-bench-cp --exclude 'apps/*/build' --exclude 'integrations/grpc/go/bin' \
    "$SRC/" $DPU:DPUMesh-nodpa/
rsync -rlc --no-times "$N/dpu-jet2-nodpa/" $DPU:DPUMesh-nodpa/ob-bench-cpns/
rsync -c --no-times "$N/build.sh" $DPU:DPUMesh-nodpa/build.sh
echo "pushed: $(git -C $SRC log --oneline -1)"
