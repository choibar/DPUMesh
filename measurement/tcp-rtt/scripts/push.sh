#!/bin/bash
# push.sh (tcprtt-20261208): the measured tree to jet2's DPU, ~/tcprtt: jet2 /home/jukebox/DPUMesh-rtt (test/strawman-rtt =
# main 08c7061 + the proxy pointer) by content without build outputs, and its linkerd2-proxy 16049ed5 (test/strawman-rtt =
# c18f3f12 + PF0-safe probe + TCP entrance) from /home/jukebox/strawman-rtt-proxy; then the build script. As descev-20261208.
set -eu
N=$(cd "$(dirname "$0")" && pwd)
DPU=jukebox@192.168.100.2
SRC=/home/jukebox/DPUMesh-rtt
PX=/home/jukebox/strawman-rtt-proxy
git -C "$SRC" status --short | grep -v '^??' && { echo "uncommitted changes in $SRC"; exit 1; }
[ "$(git -C $PX rev-parse HEAD)" = "$(git -C $SRC rev-parse HEAD:linkerd2-proxy)" ] || { echo "proxy source is not the tree's commit"; exit 1; }
git -C "$PX" status --short | grep -v '^??' && { echo "uncommitted changes in $PX"; exit 1; }
echo "tree $(git -C $SRC rev-parse --short HEAD), proxy $(git -C $PX rev-parse --short HEAD)"
EX=(--exclude .git --exclude /src/transport/build --exclude /build --exclude 'target/' --exclude /measurement
    --exclude /research_notes --exclude /paper --exclude /bench-results --exclude '*.pdf' --exclude 'apps/*/build'
    --exclude 'integrations/grpc/go/bin' --exclude /linkerd2-proxy --exclude /ob-bench --exclude /ob-bench-strawman
    --exclude '/linkerd2-proxy.*' --exclude /build-dpu.sh --exclude /build-dpu.log)
rsync -rlc --no-times --delete "${EX[@]}" "$SRC/" $DPU:tcprtt/
rsync -rlc --no-times --delete --exclude .git --exclude 'target/' "$PX/" $DPU:tcprtt/linkerd2-proxy/
rsync -c --no-times "$N/build-dpu.sh" $DPU:tcprtt/build-dpu.sh
echo "pushed: $(git -C $SRC log --oneline -1)"
