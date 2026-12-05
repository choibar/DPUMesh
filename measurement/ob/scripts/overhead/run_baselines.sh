#!/bin/bash
# run_baselines.sh: every baseline on Online Boutique with jet2's uncore pinned at
# max (the user, 2026-11-01), otherwise as loads-20261021: cores at 2.3 GHz, turbo
# off, SMT on, k6 on jet1, each configuration on a fresh deployment, latency1 then
# 20 s per load, Go services of the 10-14 build (bin-fix1).
#   sidecar  N0, L1-L5, I1, I2n, I2-I5 (sidecar installs, before any CNI change)
#   ambient    Istio ambient A1-A5 (ambient.sh install ... restore)
#   cilium     Cilium chained after flannel: C0, C2, C3 (cilium.sh install ... restore)
#   cilium-zt  Cilium as jet2's CNI with ztunnel encryption: C1 (cilium.sh install-zt);
#              skipped while jihoon is logged in or runs anything
# Usage: RES=... CHART=cilium-1.20.4.tgz [PHASES="sidecar ambient cilium cilium-zt"]
#        [CIL_CFGS=C2-l7,C3-authz] [CILIUM_OVERLAY=cilium-nolog.yaml] [CIL_LOG_CFGS=C2l-log: then without the overlay]
#        [CIL_MET_CFGS=C2m-metrics: then with cilium-metrics.yaml] [CIL_NOHUB_CFGS=C0n-nohubble: cilium-nohubble.yaml]
#        [SIDE_CFGS=N0-nosidecar,L2-l7] [AMB_CFGS=A2-l7] [GO_BIN=dir of the Go services, default bin-fix1]
#        (OB_PROXY_WORKERS, OB_WAYPOINT_REPLICAS, OB_WAYPOINT_WORKERS reach mk.py/run.py)
#        [RATES=100,500,1000,3000,6000] run_baselines.sh      (HELPERS: j1, sudo2)
set -euo pipefail
OV=$(cd "$(dirname "$0")" && pwd)
RES=${RES:?}
PHASES=${PHASES-sidecar ambient cilium cilium-zt}
export HELPERS=${HELPERS:?} CHART=${CHART:?} STATE=$RES/cilium-state MI_FRESH=1 MI_RATES=${RATES:-100,500,1000,3000,6000}
OBB=/home/jukebox/microservices-demo/dpumesh/.build
GO_SVCS="frontend checkoutservice productcatalogservice shippingservice"
SIDECAR=${SIDE_CFGS:-N0-nosidecar,L1-opaque,L2-l7,L3-authz,L4-traffic,L5-telemetry,I1-l4,I2n-l7-notls,I2-l7,I3-authz,I4-traffic,I5-telemetry}
GO_BIN=${GO_BIN:-$OBB/bin-fix1}
mkdir -p "$RES/go-before" "$RES/config"
cp -a "$0" "$OV"/{istio.yaml,istio-ambient.yaml,istio-ambient-ztdef.yaml,cilium-envoy-default.yaml,cilium-values.yaml,cilium-cni.yaml,cilium-primary.yaml,cilium-nolog.yaml,cilium-metrics.yaml,cilium-nohubble.yaml,ambient.sh,cilium.sh} "$RES/config/"
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$RES/run.log"; }
uncore() { "$HELPERS/sudo2" bash "$OV/uncore.sh" "$@" | tr '\n' ' '; }
use_go() {      # the Go service binaries the pods run (a new inode: old pods may still run)
    for s in $GO_SVCS; do cp -a --remove-destination "$1/$s" "$OBB/bin/$s"; done
    log "go services from $1: $(for s in $GO_SVCS; do md5sum < "$OBB/bin/$s" | cut -c1-8; done | tr '\n' ' ')"
}
restore() {
    use_go "$RES/go-before" || true
    log "uncore restore: $(uncore restore)"
    log "cpu restore: $("$HELPERS/sudo2" bash "$OV/cpu.sh" restore | tr '\n' ' ')"
}
mi() {          # mi CFG,...: run_mi.py on these configurations
    log "uncore check: $(uncore show)"
    MI_CFGS=$1 python3 ${MI_PY:-"$OV/run_mi.py"} "$RES"   # MI_PY: another runner over run_mi.py (2026-11-06)
}
step() {        # step NAME CMD...: a mesh install step, its output kept in RES/NAME.log
    log "$1"
    "${@:2}" 2>&1 | tee -a "$RES/$1.log"
}
drop_ns() {     # no boutique pod left (before a CNI change)
    kubectl delete ns boutique --ignore-not-found --wait=true --timeout=300s
}
for s in $GO_SVCS; do cp -a "$OBB/bin/$s" "$RES/go-before/"; done
trap restore EXIT
"$HELPERS/sudo2" bash "$OV/cpu.sh" fix
"$HELPERS/sudo2" bash "$OV/uncore.sh" pin
log "uncore pinned: $(uncore show)"
log "knobs: OB_PROXY_WORKERS=${OB_PROXY_WORKERS:-} OB_WAYPOINT_REPLICAS=${OB_WAYPOINT_REPLICAS:-} OB_WAYPOINT_WORKERS=${OB_WAYPOINT_WORKERS:-} CILIUM_OVERLAY=${CILIUM_OVERLAY:-} AMB_IOP=${AMB_IOP:-} CILIUM_EXTRA=${CILIUM_EXTRA:-}"
use_go "$GO_BIN"
for ph in $PHASES; do
    log "== phase $ph | users: $(who | awk '{print $1}' | sort -u | tr '\n' ' ')| jihoon processes: $(pgrep -u jihoon | wc -l)"
    case $ph in
    sidecar) mi $SIDECAR ;;
    ambient)
        step ambient-install bash "$OV/ambient.sh" install
        mi ${AMB_CFGS:-A1-l4,A2-l7,A3-authz,A4-traffic,A5-telemetry}
        step ambient-restore bash "$OV/ambient.sh" restore ;;
    cilium)
        step cilium-install bash "$OV/cilium.sh" install
        mi ${CIL_CFGS:-C0-base,C2-l7,C3-authz}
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
            mi $cfgs
        done
        drop_ns
        step cilium-restore bash "$OV/cilium.sh" restore ;;
    cilium-zt)
        if who | grep -q '^jihoon ' || pgrep -u jihoon >/dev/null; then log "jihoon active: cilium-zt skipped"; continue; fi
        drop_ns
        step cilium-install-zt bash "$OV/cilium.sh" install-zt
        mi C1-l4
        drop_ns
        step cilium-zt-restore bash "$OV/cilium.sh" restore ;;
    *) log "unknown phase $ph"; exit 1 ;;
    esac
done
log "baselines done"
