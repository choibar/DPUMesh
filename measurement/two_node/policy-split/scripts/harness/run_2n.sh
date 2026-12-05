#!/bin/bash
# run_2n.sh: the two-node baseline campaign. The application of the one-node sets (DPUMesh/measurement/ob, dsb) on
# two nodes (NODE_A jet2, NODE_B jet1), measured as it was on one node: the same builds, mesh versions and worker
# settings, the same four CPU conditions on both nodes, a fresh deployment per configuration, latency1 then one
# point per load, no profiler. Design and figures: DPUMesh/measurement/two_node/DESIGN.md. Runner: run_2n.py; node
# layouts: mk2n.py.
#
# APP=ob (default): Online Boutique, the one-node set's 26 pods (OB_N_CAT=3 OB_N_CUR=2 OB_N_REC=8, frontend 6, the
#   rest 1), k6.
# APP=dsb: DeathStarBench hotelReservation, the one-node set's 25 pods (HR_LAYOUT), DeathStarBench's wrk2 and
#   workload script for every load point (LOADGEN=wrk2; latency1 is k6's one request at a time).
# APP=dsbp: the choibar fork's hotelReservation as DPUMesh/measurement/dsb-patch runs it (../dsb-choibar: its chart and
#   image, HR_LAYOUT, every load DeathStarBench's wrk2 incl. latency1: WRK2_ALL=1; cilium-envoy with a 4-core request).
#   Node layouts one and split (the frontend Deployment on NODE_B).
# Every point whose CPU window had MI_REDO_CORES (0.3) or more of login sessions + other users' pods on either node is
# measured again (run_2n.py).
#
# Phases (PHASES, in this order; default: check cost wp load):
#   check     no mesh, every pod on NODE_A, 500 req/s with k6: the changed harness against the one-node value
#             (ONE_RAW/load_curve.csv)
#   plan=F    file F is sourced: its lines call side, amb and cil (below) with the configurations, loads and mesh
#             settings of a campaign (run_2n-plans/)
#   layout=F  pod counts on two nodes: each line of file F is one fresh deployment,
#               NAME PODS CFGS RATES [ENV=VALUE ...]
#             PODS: ob = catalog,currency,recommendation (3,2,8); dsb = HR_LAYOUT (frontend=6,search=2,...) or -
#             for the default. Node layout spread unless the line sets NODE_LAYOUT. The application threads and
#             each container's wait for a CPU are recorded on both nodes (OB_APP_THREADS=1); layout2n.py prints
#             each line's table. Results in RES/layout/<NAME>.
#   cost      per layout of LAYOUTS (ob: split, spread; dsb: one, split, spread): no mesh and the four meshes' L7 base at latency1, COST_LO
#             (100, 250) and COST_HI (500, 1,000) req/s. Ambient's waypoint is placed WP_MAIN (ab: a replica on each
#             node), WP_LO (2 x 1) for COST_LO and WP_HI (2 x 4) for COST_HI
#   wp        ambient only, COST_HI, the other waypoint placements at WP_HI: all replicas on NODE_A (a) or NODE_B (b).
#             split runs a and b (with the frontends / with the backends); spread runs a alone
#   load      per layout of LOAD_LAYOUTS (spread): the same five configurations from LOAD_FROM in steps of LOAD_STEP
#             to LOAD_TOP (no mesh: LOAD_N0_TOP), each ended as the one-node load curves are: once its p50 and its
#             p99 have reached STOP_P50 and STOP_P99 (500 and 1,000 ms) or 5% of its requests failed. split is left
#             out by default: every backend pod is on one node, so where it stops says how full that node is
#
# Usage: HELPERS=dir CHART=cilium-1.20.4.tgz RES=.../results/twonode-<date>-noc6 [APP=ob|dsb] [PHASES=...]
#        [LAYOUTS=...] [LOAD_LAYOUTS=...] [COST_LO=...] [COST_HI=...] [LOAD_FROM= LOAD_STEP= LOAD_TOP= LOAD_N0_TOP=]
#        [WP_MAIN=ab] [WP_LO=2x1] [WP_HI=2x4] [GO_BIN=dir] run_2n.sh
#   The load generator is on NODE_B (cores 4-15), as in the one-node sets, unless LG names a third machine:
#     LG=program    runs its argument as a shell command there (HELPERS/r4); its root is sudo with HELPERS/.pw
#     LG_CPUS       the CPUs k6 may use there (0-35)       LG_NIC   its network device towards the cluster
#     LG_VIA        the cluster node's address its route to the frontends' ClusterIPs (LG_NET, 10.99.0.0/24)
#                   goes through: that node's kube-proxy forwards to the frontend pods
#     LG_FREQ       the core frequency fixed there, kHz (turbo off, governor performance): lg2n.sh
#     LG_TW         net.ipv4.tcp_tw_reuse there while it runs (default 1), or keep: left as the machine has it
#   k6 and its scripts are copied there (NODE_B's k6, the scripts of this directory, checked against NODE_B's).
#   HELPERS: sudo2 (root on NODE_A), j1 (a command on NODE_B), .pw (the sudo password, for root on NODE_B; removed
#   on exit): lib2n.sh.
#
# On both nodes while it runs: cores at 2.3 GHz with turbo off (NODE_A: cpu.sh; NODE_B: its boot service, only
# checked), uncore at its maximum, SMT off (NODE_A: turned off here; NODE_B: boots without it, only checked),
# C6 and C6P disabled. On any exit everything set here goes back to what it was, the node label is removed and
# (ob) the Go service binaries are put back on both nodes.
set -uo pipefail
OV=${OV2N_DIR:-$(cd "$(dirname "$0")" && pwd)}     # OV2N_DIR: this script run from a copy (a running chain's file is never edited)
DSB=$(cd "$OV/../dsb" && pwd)
DSBC=$(cd "$OV/../dsb-choibar" && pwd)
. "$OV/lib2n.sh"
H=$HELPERS
RES=${RES:?results directory}
APP=${APP:-ob}
PHASES=${PHASES-check cost wp load}
LOAD_LAYOUTS=${LOAD_LAYOUTS-spread}
COST_LO=${COST_LO-100,250}
COST_HI=${COST_HI-500,1000}
LOAD_FROM=${LOAD_FROM:-1000}; LOAD_STEP=${LOAD_STEP:-250}; LOAD_TOP=${LOAD_TOP:-10000}; LOAD_N0_TOP=${LOAD_N0_TOP:-14000}
STOP="MI_STOP_P50_MS=${STOP_P50:-500} MI_STOP_P99_MS=${STOP_P99:-1000}"
WP_MAIN=${WP_MAIN-ab}
WP_LO=${WP_LO-2x1}          # waypoint replicas x workers
WP_HI=${WP_HI-2x4}
# the application: the one-node set's pods, whose 'one' bars the figures reuse (ONE_RAW)
case $APP in
ob)
    NS=boutique
    OB_N_CAT=${OB_N_CAT:-3}; OB_N_CUR=${OB_N_CUR:-2}; OB_N_REC=${OB_N_REC:-8}
    APPENV=(APP=ob OB_N_CAT="$OB_N_CAT" OB_N_CUR="$OB_N_CUR" OB_N_REC="$OB_N_REC")
    LOADENV=()              # load points: k6, as the one-node set
    CHECKENV=(LOADGEN=k6)
    LAYOUTS=${LAYOUTS-split spread}     # the 'one' bars come from the one-node set (k6 there too)
    ONE_RAW=${ONE_RAW:-/home/jukebox/DPUMesh/measurement/ob/raw} ;;
dsbp)
    NS=hotel
    HR_LAYOUT=${HR_LAYOUT:-frontend=6,search=4,profile=2,reservation=2,rate=2}
    APPENV=(APP=dsbp HR_LAYOUT="$HR_LAYOUT")
    LOADENV=(LOADGEN=wrk2 WRK2_ALL=1)
    CHECKENV=()
    LAYOUTS=${LAYOUTS-split}
    ONE_RAW=${ONE_RAW:-/home/jukebox/DPUMesh/measurement/dsb-patch/raw} ;;
dsb)
    NS=hotel
    HR_LAYOUT=${HR_LAYOUT:-frontend=6,search=2,profile=2,geo=1,rate=1,reservation=2,recommendation=1,memcached-reserve=1}
    HR_BIN=${HR_BIN:-$HOME/DeathStarBench/.build-hotel/bin}
    APPENV=(APP=dsb HR_LAYOUT="$HR_LAYOUT" HR_BIN="$HR_BIN")
    # load points: DeathStarBench's wrk2 (run.py LOADGEN=wrk2), the memcached client timeout of the one-node wrk2
    # curves (with the upstream 2 s the services exit past the overload)
    LOADENV=(LOADGEN=wrk2 HR_MEMC_TIMEOUT="${HR_MEMC_TIMEOUT:-60}")
    CHECKENV=(LOADGEN=k6 HR_MEMC_TIMEOUT=2)
    # 'one' is measured here too: the one-node set's points below 1,000 req/s are k6's, these are wrk2's
    LAYOUTS=${LAYOUTS-one split spread}
    ONE_RAW=${ONE_RAW:-/home/jukebox/DPUMesh/measurement/dsb/raw} ;;
*) echo "APP=$APP (ob, dsb or dsbp)"; exit 1 ;;
esac
# cilium-envoy: Envoy's default workers (dsbp: with the 4-core CPU request of measurement/dsb-patch); a plan line may set
# CIL_EXTRA for its call (dsbp: $DSBC/cilium-envoy-req4-c32.yaml, 32 workers)
CIL_EXTRA=$OV/cilium-envoy-default.yaml; [ "$APP" = dsbp ] && CIL_EXTRA=$DSBC/cilium-envoy-req4.yaml
REDOENV=(MI_REDO_CORES="${MI_REDO_CORES-0.3}")
case " $PHASES " in *" cost "*|*" wp "*|*" load "*|*" plan="*) CHART=${CHART:?cilium chart tgz} ;; esac
for ph in $PHASES; do case $ph in layout=*|plan=*) [ -s "${ph#*=}" ] || { echo "no file ${ph#*=}"; exit 1; } ;; esac; done
LG=${LG:-}
K6DIR=/home/jukebox/k6bin
if [ -n "$LG" ]; then
    LG_CPUS=${LG_CPUS:?CPUs of the load generator}; LG_NIC=${LG_NIC:?its network device}; LG_VIA=${LG_VIA:?a cluster node address}
    LG_NET=${LG_NET:-10.99.0.0/24}; LG_FREQ=${LG_FREQ:?kHz}
    LGENV=(LG="$LG" LG_NODE= LG_CPUS="$LG_CPUS" LG_NIC="$LG_NIC")
else
    LGENV=()
fi
lg_do() {       # lg_do CMD [ARGS]: lg2n.sh as root on the load generator's machine
    { cat "$H/.pw"; echo; printf 'set -- %s\n' "$(printf '%q ' "$@")"; cat "$OV/lg2n.sh"; } |
        "$LG" 'read -r PW; S=$(cat); echo "$PW" | sudo -S -p "" bash -c "$S"'
}
lg_show() { lg_do show "$LG_NET" 2>&1 | tail -1; }
OBB=/home/jukebox/microservices-demo/dpumesh/.build
GO_BIN=${GO_BIN:-/home/jukebox/microservices-demo/dpumesh/.build-cw/bin}
GO_SVCS="frontend checkoutservice productcatalogservice shippingservice"
SMT=/sys/devices/system/cpu/smt/control
CL=$RES/chain.log
steps() { seq -s, "$1" "$LOAD_STEP" "$2"; }        # steps FROM TO: a load curve's rates
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$CL"; }

# one run at a time on the two nodes (the other chains look for run_2n the same way)
others=$(pgrep -u "$(id -un)" -fa 'run_mi\.py|run_2n\.(py|sh)|run_dsb\.py|run_dpucp\.py|run_wake\.py|run_rpc|run_baselines\.sh|chain[-_a-z0-9]*\.sh' | grep -v " $0" | grep -v pgrep || true)
[ -z "$others" ] || { echo "another measurement of ours is running, not starting: $(echo "$others" | head -1 | cut -c1-120)"; exit 1; }
for f in sudo2 j1; do [ -x "$H/$f" ] || { echo "no $H/$f (lib2n.sh)"; exit 1; }; done
[ -s "$H/.pw" ] || { echo "no $H/.pw (root on $NODE_B, lib2n.sh)"; exit 1; }
mkdir -p "$RES/config"

show() { on_node "$1" knobs-show 2>&1 | tail -1; }
require() {     # require NODE PATTERN WHAT: NODE's settings line must contain PATTERN
    show "$1" | grep -q -- "$2" || { log "$1: $3 not set ($(show "$1"))"; exit 1; }
}
use_go() {      # use_go A_DIR B_DIR: the Go service binaries the pods run, on both nodes (a new inode: old pods may still run)
    local s
    for s in $GO_SVCS; do
        cp -a --remove-destination "$1/$s" "$OBB/bin/$s"
        "$NB" "cat > $OBB/bin/$s.2n && chmod 755 $OBB/bin/$s.2n && mv -f $OBB/bin/$s.2n $OBB/bin/$s" < "$2/$s"
    done
    log "go services: $NODE_A $(for s in $GO_SVCS; do md5sum < "$OBB/bin/$s" | cut -c1-8; done | tr '\n' ' ')| $NODE_B $("$NB" "cd $OBB/bin && md5sum $GO_SVCS | cut -c1-8" | tr '\n' ' ')"
}
fin() {
    # the Go binaries go back only when all of them were saved (an exit before that changed nothing)
    if [ "$APP" = ob ] && [ "$(ls "$RES/go-before" "$RES/go-before-$NODE_B" 2>/dev/null | grep -c .)" -ge 8 ] \
        && ! find "$RES/go-before" "$RES/go-before-$NODE_B" -type f -size 0 | grep -q .; then
        use_go "$RES/go-before" "$RES/go-before-$NODE_B" || true
    fi
    for n in "$NODE_A" "$NODE_B"; do log "$n at end (before restore): $(show "$n")"; on_node "$n" knobs-restore >/dev/null 2>&1; done
    "$SUDO" bash "$OV/cpu.sh" restore >/dev/null 2>&1
    # CPUs that come back online with SMT start with C6 enabled; the others are enabled before and after
    "$SUDO" sh -c "echo $SMT0 > $SMT"; on_node "$NODE_A" knobs-restore >/dev/null 2>&1
    bash "$OV/mesh2n.sh" unlabel >/dev/null 2>&1
    for n in "$NODE_A" "$NODE_B"; do log "$n restored: $(show "$n")"; done
    if [ -n "$LG" ] && [ -s "$RES/lg-before.txt" ]; then
        log "load generator at end (before restore): $(lg_show)"
        # shellcheck disable=SC2046
        lg_do restore $(cat "$RES/lg-before.txt") >/dev/null 2>&1; lg_do route-del "$LG_NET" "$LG_VIA" >/dev/null 2>&1
        [ -s "$RES/lg-tw-before.txt" ] && lg_do tw-set "$(cat "$RES/lg-tw-before.txt")" >/dev/null 2>&1
        log "load generator restored: $(lg_show)"
    fi
    [ -z "${MONPID:-}" ] || kill "$MONPID" 2>/dev/null
    rm -f "$H/.pw"; log "password file removed"
}

# --- settings on both nodes
SMT0=$(cat $SMT)
cp -a "$0" "$OV"/{run_2n.py,mk2n.py,nodesnap.py,node2n.sh,lg2n.sh,lib2n.sh,mesh2n.sh,layout2n.py,istio.yaml,istio-ambient-2n.yaml,cilium-values.yaml,cilium-cni.yaml,cilium-nolog.yaml,cilium-metrics.yaml,cilium-envoy-default.yaml,boutique.js,latency1.js} "$RES/config/"
for ph in $PHASES; do case $ph in plan=*) cp -a "${ph#plan=}" "$RES/config/plan-$(date +%H%M%S)-$(basename "${ph#plan=}")" ;; esac; done
trap fin EXIT
trap 'exit 143' TERM INT HUP
log "run_2n start -> $RES | app $APP (${APPENV[*]}) | phases: $PHASES | layouts: $LAYOUTS | load layouts: $LOAD_LAYOUTS"
log "loads: cost $COST_LO + $COST_HI, load $LOAD_FROM..$LOAD_TOP (no mesh ..$LOAD_N0_TOP) step $LOAD_STEP, $STOP | waypoint: $WP_MAIN, $WP_LO at $COST_LO, $WP_HI above | load generator: ${LOADENV[*]:-k6} ${LG:-$NB} on $([ -n "$LG" ] && echo "a third machine, through $LG_VIA" || echo "$NODE_B") CPUs ${LG_CPUS:-4-15}"
for n in "$NODE_A" "$NODE_B"; do log "$n before: $(show "$n")"; done
log "$NODE_A users: $(who | awk '{print $1}' | sort -u | tr '\n' ' ')| $NODE_B users: $("$NB" "who | awk '{print \$1}' | sort -u | tr '\n' ' '") | $NODE_B load: $("$NB" uptime | tail -1)"
"$SUDO" sh -c "echo off > $SMT"
"$SUDO" bash "$OV/cpu.sh" fix >/dev/null
for n in "$NODE_A" "$NODE_B"; do on_node "$n" knobs-set; log "$n set: $(show "$n")"; done
for n in "$NODE_A" "$NODE_B"; do
    require "$n" 'smt=off' 'SMT off'
    require "$n" 'no_turbo=1 gov=performance freq=2300000-2300000' 'cores at 2.3 GHz, turbo off'
    show "$n" | grep -Eq 'C6/C6P: ([0-9]+)/\1 disabled' || { log "$n: C6/C6P not disabled ($(show "$n"))"; exit 1; }
done
bash "$OV/mesh2n.sh" label | tee -a "$CL"
if [ -n "$LG" ]; then       # the third machine: frequency fixed, the route to the frontends, k6 and its scripts
    log "load generator before: $(lg_show)"
    [ -s "$RES/lg-before.txt" ] || lg_do state 2>/dev/null | tail -1 > "$RES/lg-before.txt"
    [ "$(wc -w < "$RES/lg-before.txt")" = 4 ] || { log "load generator: no state read ($(cat "$RES/lg-before.txt"))"; rm -f "$RES/lg-before.txt"; exit 1; }
    lg_do set "$LG_FREQ" >/dev/null; lg_do route-add "$LG_NET" "$LG_VIA" "$LG_NIC" >/dev/null
    # TIME_WAIT ports reused for new connections, as on jet1 (wrk2: thousands of new connections per point);
    # LG_TW=keep leaves the machine's value (the two-node OB campaign of 2026-11-13 ran before this setting existed)
    if [ "${LG_TW:-1}" != keep ]; then
        [ -s "$RES/lg-tw-before.txt" ] || lg_do tw-state 2>/dev/null | tail -1 > "$RES/lg-tw-before.txt"
        lg_do tw-set "${LG_TW:-1}" >/dev/null
    fi
    log "load generator set: $(lg_show)"
    lg_show | grep -q -- "no_turbo=1 gov=performance x[0-9]* freq=$LG_FREQ-$LG_FREQ x[0-9]* " || { log "load generator: frequency not fixed"; exit 1; }
    lg_show | grep -q -- "route=\[$LG_NET via $LG_VIA dev $LG_NIC" || { log "load generator: no route to $LG_NET"; exit 1; }
    [ "${LG_TW:-1}" = keep ] || lg_show | grep -q -- "tcp_tw_reuse=${LG_TW:-1} " || { log "load generator: tcp_tw_reuse not set"; exit 1; }
    "$NB" "cat $K6DIR/k6" | "$LG" "mkdir -p $K6DIR && cat > $K6DIR/k6.2n && chmod 755 $K6DIR/k6.2n && mv -f $K6DIR/k6.2n $K6DIR/k6"
    for f in boutique.js latency1.js; do "$LG" "cat > $K6DIR/$f" < "$OV/$f"; done
    a=$("$LG" "cd $K6DIR && md5sum k6 boutique.js latency1.js"); b=$("$NB" "cd $K6DIR && md5sum k6 boutique.js latency1.js")
    log "k6 on the load generator: $(echo "$a" | cut -c1-8,33- | tr -s ' \n' ' ')| $("$LG" "$K6DIR/k6 version" 2>&1 | head -1)"
    [ "$a" = "$b" ] || { log "k6 or its scripts differ from $NODE_B's (the one-node sets'): $(echo "$b" | cut -c1-8,33- | tr -s ' \n' ' ')"; exit 1; }
    if [ "$APP" = dsbp ]; then     # DeathStarBench's wrk2 (built there from the fork's wrk2/, wrk2-build.txt) and its script
        LUA=$HOME/DeathStarBench-choibar/hotelReservation/wrk2/scripts/hotel-reservation/mixed-workload_type_1.lua
        "$LG" "cat > /home/jukebox/wrk2bin/mixed-workload_type_1.lua" < "$LUA"
        log "wrk2 on the load generator: $("$LG" 'cd /home/jukebox/wrk2bin && md5sum wrk mixed-workload_type_1.lua && cat wrk2-build.txt' 2>&1 | tr -s ' \n' ' ')| the fork's script $(md5sum < "$LUA" | cut -c1-12)"
        [ "$("$LG" 'md5sum < /home/jukebox/wrk2bin/mixed-workload_type_1.lua' | cut -c1-32)" = "$(md5sum < "$LUA" | cut -c1-32)" ] || { log "the load generator's workload script is not the fork's"; exit 1; }
        "$LG" 'test -x /home/jukebox/wrk2bin/wrk' || { log "no wrk2 on the load generator"; exit 1; }
    fi
    log "load generator -> $LG_VIA: $("$LG" "ping -c 50 -i 0.1 -q $LG_VIA" 2>&1 | tail -1) | users: $("$LG" "who | awk '{print \$1}' | sort -u | tr '\n' ' '")"
fi
# other CPU use on the measured nodes, every 30 s (the points record each node's login sessions themselves)
( while true; do
    echo "$(date +%H:%M:%S) $NODE_A users $(who | awk '{print $1}' | sort -u | tr '\n' ' ')jihoon procs $(pgrep -u jihoon | wc -l) cpu_s $(ps -u jihoon -o times= | awk '{s += $1} END {print s + 0}') load $(cut -d' ' -f1 /proc/loadavg)"
    sleep 30
  done ) >> "$RES/other-cpu.log" 2>&1 &
MONPID=$!
if [ "$APP" = ob ]; then
    mkdir -p "$RES/go-before" "$RES/go-before-$NODE_B"
    for s in $GO_SVCS; do cp -a "$OBB/bin/$s" "$RES/go-before/"; "$NB" "cat $OBB/bin/$s" > "$RES/go-before-$NODE_B/$s"; done
    use_go "$GO_BIN" "$GO_BIN"
elif [ "$APP" = dsbp ]; then
    cp -a "$DSBC"/{mk.py,run_dsb.py,patch_hotel.py,build.sh,cilium-envoy-req4.yaml,cilium-envoy-req4-c32.yaml} "$RES/config/"
    img=$(sed -n 's/^image \([^ ]*\) .*/\1/p' "$HOME/DeathStarBench-choibar/.build-hotel/BUILD")
    cp -a "$HOME/DeathStarBench-choibar/.build-hotel/BUILD" "$RES/config/BUILD"
    dig() {     # dig NODE: the image's digest in that node's containerd (absent when it has none)
        local q="ctr -n k8s.io images ls | awk -v i=$img '\$1 == i {print \$3}'" d
        if [ "$1" = "$NODE_A" ]; then d=$("$SUDO" sh -c "$q"); else d=$(echo "$q" | nb_root); fi
        echo "${d:-absent}"
    }
    log "image $img: $NODE_A $(dig "$NODE_A") | $NODE_B $(dig "$NODE_B")"
    [ "$(dig "$NODE_A")" = "$(dig "$NODE_B")" ] && [ "$(dig "$NODE_A")" != absent ] || { log "the image differs between the nodes: stop"; exit 1; }
else
    cp -a "$DSB"/{mk.py,run_dsb.py,hotel.js,hotel_latency1.js,patch_hotel.py} "$RES/config/"
    for f in hotel.js hotel_latency1.js; do "$NB" "cat > /home/jukebox/k6bin/$f" < "$DSB/$f"; done
    log "k6 scripts on $NODE_B: $("$NB" 'cd /home/jukebox/k6bin && md5sum hotel.js hotel_latency1.js' 2>&1 | tr '\n' ' ')| here: $(cd "$DSB" && md5sum hotel.js hotel_latency1.js | tr '\n' ' ')"
    log "wrk2 on $NODE_B: $("$NB" 'cd /home/jukebox/wrk2bin && md5sum wrk ${WRK2_SCRIPT:-mixed-workload_type_1.lua}' 2>&1 | tr '\n' ' ')| DSB's script: $(md5sum "$HOME/DeathStarBench/hotelReservation/wrk2/scripts/hotel-reservation/mixed-workload_type_1.lua" | cut -c1-32)"
fi
# the same build on both nodes (a pod runs its node's copy): prep2n.sh check must find no difference (dsbp: the image)
if [ "$APP" != dsbp ] && ! APP=$APP bash "$OV/prep2n.sh" check > "$RES/prep-check.txt" 2>&1; then
    log "the builds differ between $NODE_A and $NODE_B ($RES/prep-check.txt; prep2n.sh sync): stop"; tail -5 "$RES/prep-check.txt" | tee -a "$CL"; exit 1
fi
[ "$APP" = dsbp ] || log "builds: the same on both nodes ($RES/prep-check.txt)"

# --- one runner invocation, one mesh install
r2n() {         # r2n NAME SUBDIR LAYOUT CONFIGS RATES [ENV=...]: run_2n.py, only while the settings still hold
    local name=$1 sub=$2 n
    [ "$(cat $SMT)" = off ] || { log "$name: smt is $(cat $SMT), stop"; exit 1; }
    for n in "$NODE_A" "$NODE_B"; do
        show "$n" | grep -Eq 'C6/C6P: ([0-9]+)/\1 disabled' || { log "$name: $n C6/C6P enabled, stop"; exit 1; }
    done
    log "$name start: $sub layout $3 configs $4 loads $5 ${*:6}"
    mkdir -p "$RES/$sub"
    ( env HELPERS="$H" NODE_LAYOUT="$3" MI_CFGS="$4" MI_RATES="$5" MI_FRESH=1 "${APPENV[@]}" "${LOADENV[@]}" "${LGENV[@]}" "${REDOENV[@]}" "${@:6}" \
        python3 "$OV/run_2n.py" "$RES/$sub" ) >> "$RES/$sub/driver-$name.out" 2>&1 < /dev/null
    log "$name rc=$?"
}
step() {        # step NAME CMD...: a mesh install step, its output kept in RES/NAME.log
    log "$1"
    "${@:2}" 2>&1 | tee -a "$RES/$1.log"
}
drop_ns() { kubectl delete ns $NS --ignore-not-found --wait=true --timeout=300s; }
sidecars() {    # sidecars PHASE LAYOUT RATES [ENV=...]: no mesh, Linkerd and the Istio sidecars need no node install
    r2n "$1-$2-side" "$1/$2" "$2" N0-nosidecar,L2-l7,I2-l7 "$3" "${@:4}"
}
ambient() {     # ambient PHASE LAYOUT RATES PLACE RxW [ENV=...]: its own ambient install: the waypoint check
                # counts each ztunnel's connections since it started
    local tag="$1-$2-amb-$4-$5"
    step "$tag-install" bash "$OV/mesh2n.sh" ambient-install
    r2n "$tag" "$1/$2/amb-$4-$5" "$2" A2-l7 "$3" WP_PLACE="$4" OB_WAYPOINT_REPLICAS="${5%x*}" OB_WAYPOINT_WORKERS="${5#*x}" "${@:6}"
    drop_ns
    step "$tag-restore" bash "$OV/mesh2n.sh" ambient-restore
}
cilium() {      # cilium PHASE LAYOUT RATES [ENV=...]: Envoy's default workers, its access log off (the one-node L7 base)
    step "$1-$2-cilium-install" env CHART="$CHART" STATE="$RES/cilium-state" CILIUM_EXTRA="$CIL_EXTRA" \
        CILIUM_OVERLAY="$OV/cilium-nolog.yaml" bash "$OV/mesh2n.sh" cilium-install
    r2n "$1-$2-cilium" "$1/$2" "$2" C2-l7 "$3" "${@:4}"
    drop_ns
    step "$1-$2-cilium-restore" env STATE="$RES/cilium-state" bash "$OV/mesh2n.sh" cilium-restore
}
# the plan files' calls: one fresh mesh install per call, as each run of the one-node chains
side() { r2n "$@"; }                    # side NAME SUBDIR LAYOUT CONFIGS RATES [ENV=...]: no mesh, Linkerd, Istio sidecars
amb() {         # amb NAME SUBDIR LAYOUT CONFIGS RATES PLACE RxW [ENV=...]: waypoint R replicas x W workers placed PLACE
    step "$1-install" bash "$OV/mesh2n.sh" ambient-install
    r2n "$1" "$2" "$3" "$4" "$5" WP_PLACE="$6" OB_WAYPOINT_REPLICAS="${7%x*}" OB_WAYPOINT_WORKERS="${7#*x}" "${@:8}"
    drop_ns
    step "$1-restore" bash "$OV/mesh2n.sh" ambient-restore
}
cil() {         # cil NAME SUBDIR LAYOUT CONFIGS RATES nolog|log|met [ENV=...]: Envoy's default workers; its access log
                # off (the L7 base), on (Cilium's default), or on with Hubble metrics (every policy: cilium-metrics.yaml)
    local ov
    case $6 in nolog) ov=$OV/cilium-nolog.yaml ;; log) ov= ;; met) ov=$OV/cilium-metrics.yaml ;; *) log "cil $1: values $6?"; exit 1 ;; esac
    step "$1-install" env CHART="$CHART" STATE="$RES/cilium-state" CILIUM_EXTRA="$CIL_EXTRA" \
        CILIUM_OVERLAY="$ov" bash "$OV/mesh2n.sh" cilium-install
    log "$1 cilium-config (hubble, hubble metrics, envoy access log): $(kubectl -n kube-system get cm cilium-config -o jsonpath='{.data.enable-hubble} [{.data.hubble-metrics}] {.data.envoy-access-log-enabled}')"
    r2n "$1" "$2" "$3" "$4" "$5" "${@:7}"
    drop_ns
    step "$1-restore" env STATE="$RES/cilium-state" bash "$OV/mesh2n.sh" cilium-restore
}

for ph in $PHASES; do
    log "== phase $ph | $NODE_A users: $(who | awk '{print $1}' | sort -u | tr '\n' ' ')| jihoon processes: $(pgrep -u jihoon | wc -l)"
    case $ph in
    check)
        r2n check check/one one N0-nosidecar "${CHECK_RATES:-500}" "${CHECKENV[@]}"
        log "check: $(python3 - "$RES/check/one/N0-nosidecar/rep1/r500/summary.json" "$ONE_RAW/load_curve.csv" "$NODE_A" "$NODE_B" <<'PY'
import csv, json, sys
point, one_csv, a, b = sys.argv[1:5]
try:
    s = json.load(open(point))
    one = next(r for r in csv.DictReader(open(one_csv)) if r['config'] == 'N0-nosidecar' and r['rate_rps'] == '500')
    print(f"no mesh on one node at 500 req/s: host {s['nodes'][a]['host']:.2f} cores (one-node set: {float(one['host_cores']):.2f}), "
          f"p50 {s['p50_ms']:.2f} ms (one-node set: {float(one['p50_ms']):.2f}), {b} host {s['nodes'][b]['host']:.2f} cores")
except Exception as e:
    print('no point:', e)
PY
)" ;;
    cost)
        for L in $LAYOUTS; do
            sidecars cost "$L" "$COST_LO,$COST_HI"
            wp=$WP_MAIN; [ "$L" = one ] && wp=a       # every pod on NODE_A: the waypoint there too
            ambient cost "$L" "$COST_LO" "$wp" "$WP_LO"
            ambient cost "$L" "$COST_HI" "$wp" "$WP_HI"
            cilium cost "$L" "$COST_LO,$COST_HI"
        done ;;
    wp)
        for L in $LAYOUTS; do
            [ "$L" = one ] && continue
            for p in $([ "$L" = spread ] && echo a || echo a b); do
                [ "$p" = "$WP_MAIN" ] || ambient wp "$L" "$COST_HI" "$p" "$WP_HI"
            done
        done ;;
    load)       # past each configuration's overload, as the one-node load curves
        for L in $LOAD_LAYOUTS; do
            # shellcheck disable=SC2086
            {
            r2n "load-$L-n0" "load/$L" "$L" N0-nosidecar "$(steps "$LOAD_FROM" "$LOAD_N0_TOP")" $STOP
            r2n "load-$L-side" "load/$L" "$L" L2-l7,I2-l7 "$(steps "$LOAD_FROM" "$LOAD_TOP")" $STOP
            ambient load "$L" "$(steps "$LOAD_FROM" "$LOAD_TOP")" "$WP_MAIN" "$WP_HI" $STOP
            cilium load "$L" "$(steps "$LOAD_FROM" "$LOAD_TOP")" $STOP
            }
        done ;;
    plan=*)     # a campaign's calls (the copy made at the start: the file may change while this runs)
        # shellcheck disable=SC1090
        . "$(ls -t "$RES/config"/plan-*-"$(basename "${ph#plan=}")" | head -1)" ;;
    layout=*)   # pod counts: one fresh deployment per line of the file
        while read -r name pods cfgs rates extra <&3; do
            [ -n "$name" ] || continue
            case $name in \#*) continue ;; esac
            if [ "$APP" = ob ]; then
                IFS=, read -r nc nu nr <<< "$pods"
                penv="OB_N_CAT=$nc OB_N_CUR=$nu OB_N_REC=$nr"
            else
                [ "$pods" = - ] && penv= || penv="HR_LAYOUT=$pods"
            fi
            # shellcheck disable=SC2086
            r2n "$name" "layout/$name" "${SEARCH_LAYOUT:-spread}" "$cfgs" "$rates" OB_APP_THREADS=1 $penv $extra
            python3 "$OV/layout2n.py" "$RES/layout" "$name" | tee -a "$CL"
        done 3< "${ph#layout=}" ;;
    *) log "unknown phase $ph"; exit 1 ;;
    esac
done
log "run_2n done"
