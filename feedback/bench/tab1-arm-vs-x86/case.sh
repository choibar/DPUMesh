# <program> on one core of the host, then on one Arm core of the DPU.
source "$(dirname "$0")/../common/rig.sh"
require_free dpu
set -euo pipefail
logs=$OUT/tab1-arm-vs-x86
mkdir -p "$logs"
measure_both() {
    local here=$BENCH/tab1-arm-vs-x86
    "$BENCH/common/host.sh" check
    echo "== x86"
    { cat "$RIG_PW"; } | sudo -k -S -p '' bash "$here/one-core.sh" "$1" "$ROOT/build/tab1/x86" "$ROOT/linkerd2-proxy" 2>&1 | tee "$logs/$1-x86.txt"
    rsync -a "$here/one-core.sh" "$DPU:$DPU_DIR/tab1/"
    echo "== Arm"
    ssh "$DPU" "cd $DPU_DIR && sudo -S -p '' bash tab1/one-core.sh $1 tab1/out linkerd2-proxy" <"$RIG_PW" 2>&1 | tee "$logs/$1-arm.txt"
}
