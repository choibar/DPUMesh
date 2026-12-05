#!/bin/bash
# run_cs2n.sh PLAN: the two-node client/server measurement (DPUMesh/measurement/two_node/rpc/DESIGN.md): Istio's
# official benchmark pods (mk_fortio.py), client pods on NODE_B (jet1), server pods on NODE_A (jet2), the CPU of both
# nodes per mesh structure (run_cs2n.py). The node settings and mesh installs are run_2n.sh's:
#   - both nodes: cores at 2.3 GHz with turbo off (NODE_A: cpu.sh; NODE_B: its boot service, only checked), uncore at
#     its maximum, SMT off (NODE_A: turned off here; NODE_B: boots without it, only checked), C6 and C6P disabled; on any
#     exit everything set here goes back to what it was and the node label is removed
#   - ambient and Cilium installed on both nodes per call (mesh2n.sh), removed after it; Linkerd and the Istio
#     sidecar install stay as they are
# PLAN is a file sourced here (a copy made at the start): its lines call
#   side NAME SUBDIR CFGS [ENV=VALUE ...]              no mesh, Linkerd, Istio sidecars
#   amb  NAME SUBDIR CFGS PLACE RxW [ENV=VALUE ...]    ambient with the waypoint R replicas x W workers placed PLACE
#   cil  NAME SUBDIR CFGS nolog|met [ENV=VALUE ...]    Cilium: Envoy's access log off (the L7 base) or on with Hubble
#                                                      metrics (every policy), cilium-envoy's default 16 workers
# with run_cs2n.py's environment (CS_POINTS, CS_SERVERS, ...) after the arguments.
# Usage: HELPERS=dir RES=.../results/cs2n-<date>-noc6 run_cs2n.sh PLAN
set -uo pipefail
OV=${OV2N_DIR:-$(cd "$(dirname "$0")" && pwd)}
. "$OV/lib2n.sh"
H=$HELPERS
RES=${RES:?results directory}
PLAN=${1:?plan file}
CHART=${CHART:-/home/jukebox/microservices-demo/mesh-bench/dsb/cilium-1.20.4.tgz}
NS=fortio
SMT=/sys/devices/system/cpu/smt/control
CL=$RES/chain.log
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$CL"; }
[ -s "$PLAN" ] || { echo "no plan $PLAN"; exit 1; }
others=$(pgrep -u "$(id -un)" -fa 'run_mi\.py|run_2n\.(py|sh)|run_cs2n\.(py|sh)|run_dsb\.py|run_dpucp\.py|run_wake\.py|run_rpc|run_baselines\.sh|chain[-_a-z0-9]*\.sh' | grep -v " $0" | grep -v pgrep || true)
[ -z "$others" ] || { echo "another measurement of ours is running, not starting: $(echo "$others" | head -1 | cut -c1-120)"; exit 1; }
for f in sudo2 j1; do [ -x "$H/$f" ] || { echo "no $H/$f (lib2n.sh)"; exit 1; }; done
[ -s "$H/.pw" ] || { echo "no $H/.pw (root on $NODE_B, lib2n.sh)"; exit 1; }
mkdir -p "$RES/config"

show() { on_node "$1" knobs-show 2>&1 | tail -1; }
require() { show "$1" | grep -q -- "$2" || { log "$1: $3 not set ($(show "$1"))"; exit 1; }; }
fin() {
    for n in "$NODE_A" "$NODE_B"; do log "$n at end (before restore): $(show "$n")"; on_node "$n" knobs-restore >/dev/null 2>&1; done
    "$SUDO" bash "$OV/cpu.sh" restore >/dev/null 2>&1
    "$SUDO" sh -c "echo $SMT0 > $SMT"; on_node "$NODE_A" knobs-restore >/dev/null 2>&1
    bash "$OV/mesh2n.sh" unlabel >/dev/null 2>&1
    for n in "$NODE_A" "$NODE_B"; do log "$n restored: $(show "$n")"; done
    [ -z "${MONPID:-}" ] || kill "$MONPID" 2>/dev/null
    rm -f "$H/.pw"; log "password file removed"
}

SMT0=$(cat $SMT)
STAMP=$(date +%H%M%S)
cp -a "$0" "$OV"/{run_cs2n.py,mk_fortio.py,run_2n.py,nodesnap.py,node2n.sh,lib2n.sh,mesh2n.sh,istio.yaml,istio-ambient-2n.yaml,cilium-values.yaml,cilium-cni.yaml,cilium-nolog.yaml,cilium-metrics.yaml,cilium-envoy-default.yaml} "$RES/config/"
cp -a "$OV/fortio-bench" "$RES/config/" 2>/dev/null
cp -a "$PLAN" "$RES/config/plan-$STAMP-$(basename "$PLAN")"
trap fin EXIT
trap 'exit 143' TERM INT HUP
log "run_cs2n start -> $RES | plan $PLAN"
for n in "$NODE_A" "$NODE_B"; do log "$n before: $(show "$n")"; done
log "$NODE_A users: $(who | awk '{print $1}' | sort -u | tr '\n' ' ')| $NODE_B users: $("$NB" "who | awk '{print \$1}' | sort -u | tr '\n' ' '") | $NODE_B load: $("$NB" uptime | tail -1)"
"$SUDO" sh -c "echo off > $SMT"
"$SUDO" bash "$OV/cpu.sh" fix >/dev/null
for n in "$NODE_A" "$NODE_B"; do on_node "$n" knobs-set; log "$n set: $(show "$n")"; done
for n in "$NODE_A" "$NODE_B"; do
    require "$n" 'smt=off' 'SMT off'
    require "$n" 'no_turbo=1 gov=performance freq=2300000-2300000' 'cores at 2.3 GHz, turbo off'
    show "$n" | grep -Eq 'C6/C6P: ([0-9]+)/\1 disabled' || { log "$n: C6/C6P not disabled ($(show "$n"))"; exit 1; }
    show "$n" | grep -Eq 'uncore=([0-9]+)-\1 ([0-9]+)-\2 ([0-9]+)-\3 ' || { log "$n: uncore not fixed ($(show "$n"))"; exit 1; }
done
bash "$OV/mesh2n.sh" label | tee -a "$CL"
( while true; do
    echo "$(date +%H:%M:%S) $NODE_A users $(who | awk '{print $1}' | sort -u | tr '\n' ' ')jihoon procs $(pgrep -u jihoon | wc -l) cpu_s $(ps -u jihoon -o times= | awk '{s += $1} END {print s + 0}') load $(cut -d' ' -f1 /proc/loadavg)"
    sleep 30
  done ) >> "$RES/other-cpu.log" 2>&1 &
MONPID=$!
# the images the pods run: the same digests on both nodes (mk_fortio.py pins them)
img_check() {
    local q="ctr -n k8s.io images ls | awk '/fortio\/fortio@|alpine-bash-curl-jq@/ {print \$1}' | sort | tr '\n' ' '" a b
    a=$("$SUDO" sh -c "$q"); b=$(echo "$q" | nb_root)
    log "images: $NODE_A [$a] | $NODE_B [$b]"
    [ "$a" = "$b" ] && [ "$(echo "$a" | wc -w)" = 2 ] || { log "the pinned images differ between the nodes: stop"; exit 1; }
}
img_check

r2n() {         # r2n NAME SUBDIR CFGS [ENV=...]: run_cs2n.py, only while the settings still hold
    local name=$1 sub=$2 n
    [ "$(cat $SMT)" = off ] || { log "$name: smt is $(cat $SMT), stop"; exit 1; }
    for n in "$NODE_A" "$NODE_B"; do
        show "$n" | grep -Eq 'C6/C6P: ([0-9]+)/\1 disabled' || { log "$name: $n C6/C6P enabled, stop"; exit 1; }
    done
    log "$name start: $sub configs $3 ${*:4}"
    mkdir -p "$RES/$sub"
    ( env HELPERS="$H" CS_CFGS="$3" MI_REDO_CORES="${MI_REDO_CORES-0.3}" "${@:4}" python3 "$OV/run_cs2n.py" "$RES/$sub" ) \
        >> "$RES/$sub/driver-$name.out" 2>&1 < /dev/null
    log "$name rc=$? | $(grep -c '^\[.*!!' "$RES/$sub/run.log" 2>/dev/null || echo 0) failed deployments"
}
step() { log "$1"; "${@:2}" 2>&1 | tee -a "$RES/$1.log"; }
drop_ns() { kubectl delete ns $NS --ignore-not-found --wait=true --timeout=300s; }
side() { r2n "$@"; }
amb() {         # amb NAME SUBDIR CFGS PLACE RxW [ENV=...]
    step "$1-install" bash "$OV/mesh2n.sh" ambient-install
    r2n "$1" "$2" "$3" WP_PLACE="$4" OB_WAYPOINT_REPLICAS="${5%x*}" OB_WAYPOINT_WORKERS="${5#*x}" "${@:6}"
    drop_ns
    step "$1-restore" bash "$OV/mesh2n.sh" ambient-restore
}
cil() {         # cil NAME SUBDIR CFGS nolog|met [ENV=...]
    local ov
    case $4 in nolog) ov=$OV/cilium-nolog.yaml ;; met) ov=$OV/cilium-metrics.yaml ;; *) log "cil $1: values $4?"; exit 1 ;; esac
    step "$1-install" env CHART="$CHART" STATE="$RES/cilium-state" CILIUM_EXTRA="$OV/cilium-envoy-default.yaml" \
        CILIUM_OVERLAY="$ov" bash "$OV/mesh2n.sh" cilium-install
    log "$1 cilium-config (hubble, hubble metrics, envoy access log): $(kubectl -n kube-system get cm cilium-config -o jsonpath='{.data.enable-hubble} [{.data.hubble-metrics}] {.data.envoy-access-log-enabled}')"
    r2n "$1" "$2" "$3" "${@:5}"
    drop_ns
    step "$1-restore" env STATE="$RES/cilium-state" bash "$OV/mesh2n.sh" cilium-restore
}
# shellcheck disable=SC1090
. "$RES/config/plan-$STAMP-$(basename "$PLAN")"
log "run_cs2n done"
