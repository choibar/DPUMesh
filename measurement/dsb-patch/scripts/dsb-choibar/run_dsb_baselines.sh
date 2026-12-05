#!/bin/bash
# run_dsb_baselines.sh: ../overhead/run_baselines.sh for DeathStarBench hotelReservation (the choibar fork's chart and
# build.sh's image of it, mk.py): the same phases
# and mesh installs, run_dsb.py as the runner. Per phase jet2's cores are fixed at 2.3 GHz (turbo off) and
# its uncore is held at max; both are put back on exit. Each configuration runs on a fresh deployment:
# latency1, then 20 s per load.
#   sidecar  no mesh, Linkerd and Istio sidecar configurations (SIDE_CFGS)
#   ambient  Istio ambient (ambient.sh install ... restore): AMB_CFGS
#   cilium   Cilium chained after flannel (cilium.sh install ... restore): CIL_CFGS, then the same install
#            with Envoy's access log on (CIL_LOG_CFGS), with Hubble metrics (CIL_MET_CFGS), without Hubble
#            (CIL_NOHUB_CFGS)
# Usage: RES=... RATES=250,500,1000 HELPERS=dir [PHASES="sidecar ambient cilium"] [SIDE_CFGS=N0-nosidecar,L2-l7]
#        [AMB_CFGS=A2-l7] [AMB_IOP=istio-ambient-ztdef.yaml] [CIL_CFGS=C2-l7] [CILIUM_OVERLAY=cilium-nolog.yaml]
#        [CILIUM_EXTRA=cilium-envoy-default.yaml] [NO_PROFILE=1] [HR_LAYOUT=frontend=6,...]
#        (OB_PROXY_WORKERS, OB_WAYPOINT_REPLICAS, OB_WAYPOINT_WORKERS reach mk.py/run.py)  run_dsb_baselines.sh
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
OV=$(cd "$HERE/../overhead" && pwd)
RES=${RES:?}
PHASES=${PHASES-sidecar ambient cilium}
export HELPERS=${HELPERS:?} CHART=${CHART:-$HERE/cilium-1.20.4.tgz} STATE=$RES/cilium-state MI_FRESH=1 MI_RATES=${RATES:?}
NS=hotel
BUILD=${HR_BUILD:-$HOME/DeathStarBench-choibar/.build-hotel/BUILD}
IMAGE=$(sed -n 's/^image \([^ ]*\) .*/\1/p' "$BUILD" 2>/dev/null)
[ -n "$IMAGE" ] && "$HELPERS/sudo2" ctr -n k8s.io images ls -q | grep -qx "$IMAGE" || { echo "image of $BUILD not in jet2's containerd (build.sh)"; exit 1; }
mkdir -p "$RES/config"
cp -a "$0" "$HERE"/{mk.py,run_dsb.py,patch_hotel.py,build.sh} \
      "$OV"/{istio.yaml,istio-ambient.yaml,istio-ambient-ztdef.yaml,cilium-envoy-default.yaml,cilium-values.yaml,cilium-cni.yaml,cilium-nolog.yaml,cilium-metrics.yaml,cilium-nohubble.yaml,ambient.sh,cilium.sh} "$RES/config/"
cp -a "$BUILD" "$RES/config/BUILD"
HR_TIER= python3 "$HERE/mk.py" nosidecar > "$RES/config/manifest-nosidecar.json"
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$RES/run.log"; }
uncore() { "$HELPERS/sudo2" bash "$OV/uncore.sh" "$@" | tr '\n' ' '; }
restore() {
    log "uncore restore: $(uncore restore)"
    log "cpu restore: $("$HELPERS/sudo2" bash "$OV/cpu.sh" restore | tr '\n' ' ')"
}
mi() {          # mi CFG,...: run_dsb.py on these configurations
    log "uncore check: $(uncore show)"
    MI_CFGS=$1 python3 "$HERE/run_dsb.py" "$RES"
}
step() {        # step NAME CMD...: a mesh install step, its output kept in RES/NAME.log
    log "$1"
    "${@:2}" 2>&1 | tee -a "$RES/$1.log"
}
drop_ns() {     # no application pod left (before a CNI change)
    kubectl delete ns $NS --ignore-not-found --wait=true --timeout=300s
}
trap restore EXIT
"$HELPERS/sudo2" bash "$OV/cpu.sh" fix
"$HELPERS/sudo2" bash "$OV/uncore.sh" pin
log "uncore pinned: $(uncore show)"
log "knobs: HR_LAYOUT=${HR_LAYOUT:-} OB_PROXY_WORKERS=${OB_PROXY_WORKERS:-} OB_WAYPOINT_REPLICAS=${OB_WAYPOINT_REPLICAS:-} OB_WAYPOINT_WORKERS=${OB_WAYPOINT_WORKERS:-} CILIUM_OVERLAY=${CILIUM_OVERLAY:-} AMB_IOP=${AMB_IOP:-} CILIUM_EXTRA=${CILIUM_EXTRA:-} NO_PROFILE=${NO_PROFILE:-}"
log "services: $(head -2 "$BUILD" | tr '\n' ' ')"
for ph in $PHASES; do
    log "== phase $ph | users: $(who | awk '{print $1}' | sort -u | tr '\n' ' ')| jihoon processes: $(pgrep -u jihoon | wc -l)"
    case $ph in
    sidecar) mi "${SIDE_CFGS:?}" ;;
    ambient)
        drop_ns
        step ambient-install bash "$OV/ambient.sh" install
        mi "${AMB_CFGS:?}"
        drop_ns
        step ambient-restore bash "$OV/ambient.sh" restore ;;
    cilium)
        drop_ns
        step cilium-install bash "$OV/cilium.sh" install
        mi "${CIL_CFGS:?}"
        # the same install with other values: Envoy's access log on (Cilium's default), Hubble
        # metrics on (cilium-metrics.yaml), Hubble off (cilium-nohubble.yaml)
        for v in "log::${CIL_LOG_CFGS:-}" "met:$OV/cilium-metrics.yaml:${CIL_MET_CFGS:-}" "nohub:$OV/cilium-nohubble.yaml:${CIL_NOHUB_CFGS:-}"; do
            IFS=: read -r name overlay cfgs <<< "$v"
            [ -n "$cfgs" ] || continue
            drop_ns
            step cilium-$name-install env CILIUM_OVERLAY="$overlay" bash "$OV/cilium.sh" install
            # the agent reads its ConfigMap (envoy-access-log-enabled, hubble-*) at start only
            step cilium-$name-restart kubectl -n kube-system rollout restart ds/cilium ds/cilium-envoy
            step cilium-$name-wait kubectl -n kube-system rollout status ds/cilium --timeout=300s
            step cilium-$name-wait2 kubectl -n kube-system rollout status ds/cilium-envoy --timeout=300s
            step cilium-$name-config kubectl -n kube-system get cm cilium-config -o jsonpath='{.data.enable-hubble} {.data.hubble-metrics} {.data.envoy-access-log-enabled}{"\n"}'
            mi "$cfgs"
        done
        drop_ns
        step cilium-restore bash "$OV/cilium.sh" restore ;;
    *) log "unknown phase $ph"; exit 1 ;;
    esac
done
log "baselines done"
