#!/bin/bash
# chain-dsb.sh PART...: the measurement/ campaign (Online Boutique, 26 pods: chain-p26.sh, chain-p26b.sh,
# chain-p26k.sh, 2026-11-11) on DeathStarBench hotelReservation as the choibar fork deploys it (mk.py: its helm chart,
# build.sh: its image). Every load is DeathStarBench's wrk2 with mixed-workload_type_1.lua, unchanged (LOADGEN=wrk2,
# WRK2_ALL=1: the points, the warm-ups between steps and latency1).
#
# Node settings, on jet2 AND jet1, at every load (node.sh):
#   - core clock fixed (2.3 GHz, turbo off);  - uncore clock fixed (maximum);
#   - SMT off;                                - C6 and C6P disabled (POLL, C1, C1E stay).
# Per-mesh settings as C_off: Linkerd 1 worker, Istio sidecars concurrency 1, ztunnel default, cilium-envoy
# default (access log off in the L7 base), waypoint replicas x workers per load: WP_LO up to the lowest policy
# rate, WP_MID at the figure rate, WP_HI above it, WP_TOP as the second setting of the load curve.
# Every point: wrk2's calibration (10 s) + 13 s recorded, CPU over 7.5 s after the calibration; latency1 = one wrk2
# connection at LAT1_R (20) req/s, LAT1_S (30) s recorded; a fresh deployment per configuration;
# no profiling except in part perf.
#
# PART (any of, run in the order given; all = policy load perf lowload):
#   check     prints both machines' knobs, the cluster, the meshes' control planes, the build; changes nothing
#   pilot     no mesh, Linkerd, Istio sidecar, ambient and Cilium L7 bases at R_PILOT (sum_dsb.py), each stopping
#             as the load curve does (p50 500 ms and p99 1 s reached, or 5% failed)
#   layout=F  pod layouts: each line of file F is one fresh deployment, NAME LAYOUT CFGS RATES [ENV=VALUE ...]
#             (LAYOUT as HR_LAYOUT or - for mk.py's default; CFGS - when ENV sets PHASES and its *_CFGS) into
#             P/<NAME>, with the application threads and their CPU wait recorded (OB_APP_THREADS=1; layout_dsb.py)
#   policy    every configuration (61) at R_POLICY = low (also the warm-up), figure, high, and latency1
#   load      the load curve, R_STEP req/s apart from R_POLICY's high rate: no mesh to R_N0_TOP, the L7 bases
#             and all-policies to R_TOP (ambient at the WP_HI and WP_TOP waypoint settings)
#   perf      perf at the figure rate for the proxy-CPU breakdown (L4, L7, all policies, 50 regexes); ambient's
#             all-policies on its own install
#   lowload   the 9 path configurations (no mesh; each mesh's L4 and L7) at latency1 and R_LOW, no profiler
#   lowperf   the same with perf on (only to compare latency with and without perf)
#   knee      the knee of each load curve again, K_REPS times (default 1 2), each on fresh deployments that warm
#             up at lower loads first: K_N0, K_L2, K_L2A, K_I2, K_I2A, K_AMB (both ambient bases, WP_HI), K_CIL
# Rates: R_POLICY=250,500,1000  R_LOW=100,250  R_STEP=250  R_TOP  R_N0_TOP  R_PILOT
# Results: P_OUT (default results/dsb-choibar-<date>-noc6), laid out like p26-20261111-noc6:
#   <cfg>/latency1, <cfg>/rep1/r<rate>; load/, perf/, lowload/, lowload-perf/, knee/r<rep>/, pilot/;
#   chain.log; cpuidle.jsonl.
# Also recorded: jet2's idle-state residency every second; jet1's C6/C6P entry counters at start and end;
# jihoon's CPU every 30 s.
# On any exit: C6/C6P back on and jet1's uncore restored, jet2 SMT on, the password file removed.
HERE=$(cd "$(dirname "$0")" && pwd)
OV=$(cd "$HERE/../overhead" && pwd); R=$(cd "$HERE/../results" && pwd)
export HELPERS=${HELPERS:-/tmp/claude-1002/-home-jukebox-DPUMesh/8580940e-50fd-4cae-b41e-7d5a08d1575e/scratchpad/helpers}
export LOADGEN=wrk2 WRK2_ALL=1
BUILDF=$HOME/DeathStarBench-choibar/.build-hotel/BUILD
DSB_LUA=$HOME/DeathStarBench-choibar/hotelReservation/wrk2/scripts/hotel-reservation/mixed-workload_type_1.lua
H=$HELPERS
source "$HERE/node.sh"
NOLOG=$OV/cilium-nolog.yaml; ZT=$OV/istio-ambient-ztdef.yaml
# cilium-envoy: default workers with a 4-core CPU request (the bottleneck check, 2026-11-12: BestEffort it lost the CPU to the
# application containers' 100m requests)
ENVOY=$HERE/cilium-envoy-req4.yaml
P=${P_OUT:-$R/dsb-choibar-$(date +%Y%m%d)-noc6}
CL=$P/chain.log
# a point whose CPU window had >= MI_REDO_CORES of other processes (login sessions + other namespaces' pods) is measured
# again at once (run_mi.py; user 2026-11-12); the busy attempt stays as r<rate>.busy<k>
export MI_REDO_CORES=${MI_REDO_CORES:-0.3} OTHERCPU=$P/othercpu-jet2.jsonl
R_POLICY=${R_POLICY:-250,500,1000}
R_LOW=${R_LOW:-100,250}
R_PILOT=${R_PILOT:-1000,2000,4000,6000,8000,10000,12000,14000,16000,18000,20000,22000,24000}
IFS=, read -r RA RB RC <<< "$R_POLICY"          # low (also the warm-up), figure, high
R_STEP=${R_STEP:-500}       # the load curve's step (user 2026-11-12: 500, not 250)
steps() { seq -s, "$1" "$R_STEP" "$2"; }       # steps FROM TO: the load curve's rates
R_HI=${R_HI:-$( [ -n "${R_TOP:-}" ] && steps "$RC" "$R_TOP")}
R_N0=${R_N0:-$( [ -n "${R_N0_TOP:-}" ] && steps "$RC" "$R_N0_TOP")}
read -r LO_N LO_W <<< "${WP_LO:-1 2}"; read -r MID_N MID_W <<< "${WP_MID:-1 8}"
read -r HI_N HI_W <<< "${WP_HI:-2 4}"; read -r TOP_N TOP_W <<< "${WP_TOP:-3 4}"
PARTS=${*:?usage: chain-dsb.sh check|pilot|layout=FILE|policy|load|perf|lowload|lowperf|knee|all ...}
[ "$PARTS" = all ] && PARTS="policy load perf lowload"
case " $PARTS " in *" load "*) [ -n "$R_HI" ] && [ -n "$R_N0" ] || { echo "load needs R_TOP and R_N0_TOP (or R_HI and R_N0)"; exit 1; } ;; esac
for p in $PARTS; do case $p in layout=*) [ -s "${p#layout=}" ] || { echo "no layout file ${p#layout=}"; exit 1; } ;; esac; done
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$CL"; }

check() {
    echo "== node (node.sh show)"; echo "jet2: $(jet2_show)"; echo "jet1: $(jet1_show)"
    echo "== users on jet2: $(who | awk '{print $1}' | sort | uniq -c | tr '\n' ' ')| jihoon processes: $(pgrep -u jihoon | wc -l) | load $(cut -d' ' -f1-3 /proc/loadavg)"
    echo "== other runs in progress: $(pgrep -u "$(id -un)" -fa 'run_mi\.py|run_2n\.(py|sh)|run_dsb\.py|run_dpucp\.py|run_wake\.py|run_rpc|run_baselines\.sh|chain[-_a-z0-9]*\.sh' | grep -v " $0" | grep -v pgrep | cut -c1-120 | tr '\n' ';')"
    echo "== newest results: $(ls -t "$R" | head -3 | tr '\n' ' ')"
    echo "== cluster"; kubectl get nodes -o wide | cut -c1-110; kubectl get ns | tr '\n' ' '; echo
    echo "== mesh control planes (must be on jet1)"
    kubectl get pods -A -o wide | awk '$1 ~ /^(linkerd|istio-system|otel)$/ || $2 ~ /cilium/ {print $1, $2, $4, $8}'
    echo "== pods on jet2"; kubectl get pods -A -o wide --field-selector spec.nodeName=jet2 | awk '{print $1, $2, $4}' | column -t
    echo "== routes to the pod subnets: jet2: $(ip route | grep 10.244 | tr '\n' ';') jet1: $("$H/j1" 'ip route | grep 10.244' 2>&1 | tr '\n' ';')"
    echo "== wrk2 on jet1: $("$H/j1" 'cd /home/jukebox/wrk2bin && md5sum wrk mixed-workload_type_1.lua && ulimit -n' 2>&1 | tr '\n' ' ')| the fork's script: $(md5sum "$DSB_LUA" | cut -c1-32)"
    echo "== build: $(head -2 "$BUILDF" 2>/dev/null | tr '\n' ' ' || echo 'NOT BUILT (build.sh)') | in containerd: $("$H/sudo2" ctr -n k8s.io images ls -q | grep -c "$(sed -n 's/^image \([^ ]*\) .*/\1/p' "$BUILDF" 2>/dev/null)")"
    echo "== layout: $(HR_LAYOUT=${HR_LAYOUT:-} python3 -c "import sys; sys.path.insert(0, '$HERE'); import mk; print(mk.NPODS, 'pods', mk.LAYOUT)")"
    echo "== images on jet2: $(kubectl get node jet2 -o jsonpath='{range .status.images[*]}{.names[-1]}{"\n"}{end}' | grep -E 'mongo|memcached|consul|jaeger|hotel-reservation' | tr '\n' ' ')(the chart's images are pulled by the first deployment if missing)"
    echo "== rates: policy $R_POLICY | low $R_LOW | load ${R_HI:-unset} | no mesh ${R_N0:-unset} | pilot $R_PILOT"
    echo "== waypoint: <=$RA ${LO_N}x${LO_W}, $RB ${MID_N}x${MID_W}, >=$RC ${HI_N}x${HI_W}, load curve also ${TOP_N}x${TOP_W}"
}
if [ "$PARTS" = check ]; then check; exit 0; fi
mkdir -p "$P"

fin() { kill $SPID $JPID $OPID 2>/dev/null
        "$H/j1" "kill \$(cat $OC1.pid) 2>/dev/null; cat $OC1" > "$P/othercpu-jet1.jsonl" 2>/dev/null
        log "other processes' CPU: $(python3 "$HERE/othercpu_sum.py" "$P" 2>&1 | tail -3 | tr '\n' ' ')"
        log "jet1 at end (before restore): $(jet1_show)"
        node_restore; log "jet1 restored: $(jet1_show)"
        log "jet2 restored: $(jet2_show)"
        ssh -O exit -o ControlPath=/tmp/claude-1002/j1cm-%C jukebox@10.200.0.1 2>/dev/null
        rm -f "$H/.pw"; log "password file removed"; }
[ -s "$H/.pw" ] || { echo "no $H/.pw"; exit 1; }
[ -s "$BUILDF" ] || { echo "image not built (build.sh)"; exit 1; }
# one run at a time on jet2 and jet1 (the other runners look for chain*.sh the same way)
others=$(pgrep -u "$(id -un)" -fa 'run_mi\.py|run_2n\.(py|sh)|run_dsb\.py|run_dpucp\.py|run_wake\.py|run_rpc|run_baselines\.sh|chain[-_a-z0-9]*\.sh' | grep -v " $0" | grep -v pgrep || true)
[ -z "$others" ] || { echo "another run is in progress:"; echo "$others" | cut -c1-160; exit 1; }
trap fin EXIT
trap 'exit 143' TERM INT HUP
log "chain-dsb start: parts $PARTS -> $P"
log "rates: policy $R_POLICY | low $R_LOW | load ${R_HI:-unset} | no mesh ${R_N0:-unset} | pilot $R_PILOT | layout ${HR_LAYOUT:-default}"
log "jet2 before: $(jet2_show) | users: $(who | awk '{print $1}' | sort -u | tr '\n' ' ')| jihoon processes: $(pgrep -u jihoon | wc -l)"
log "jet1 before: $(jet1_show)"
node_set
log "jet2 set: $(jet2_show)"
log "jet1 set: $(jet1_show)"
log "build: $(head -2 "$BUILDF" | tr '\n' ' ')"
# DeathStarBench's wrk2 and workload script (unchanged) on jet1; the script must be the fork's
log "wrk2 on jet1: $("$H/j1" 'cd /home/jukebox/wrk2bin && md5sum wrk mixed-workload_type_1.lua' 2>&1 | tr '\n' ' ')| the fork's script: $(md5sum "$DSB_LUA" | cut -c1-32) | -t ${WRK2_T:-12} -c ${WRK2_C:-k6} (k6: max(64, rate x 0.5) connections in all) | latency1 -t 1 -c 1 -R ${LAT1_R:-20}, ${LAT1_S:-30} s"
[ "$("$H/j1" 'md5sum < /home/jukebox/wrk2bin/mixed-workload_type_1.lua' | cut -c1-32)" = "$(md5sum < "$DSB_LUA" | cut -c1-32)" ] || { log "jet1's workload script is not the fork's"; exit 1; }
python3 "$HERE/cpuidle_log.py" "$P/cpuidle.jsonl" 1 & SPID=$!
# every process's CPU outside the measurement, every 10 s, on jet2 and on jet1 (othercpu.py)
python3 "$HERE/othercpu.py" "$P/othercpu-jet2.jsonl" 10 hotel & OPID=$!
OC1=/home/jukebox/othercpu-$(basename "$P")-$$.jsonl
export OTHERCPU_J1=$OC1      # run_mi.py: jet1's other processes per point too
"$H/j1" "cat > /home/jukebox/othercpu.py" < "$HERE/othercpu.py"
"$H/j1" "nohup python3 /home/jukebox/othercpu.py $OC1 10 hotel > /dev/null 2>&1 < /dev/null & echo \$! > $OC1.pid"
log "other-process CPU sampler: jet2 pid $OPID -> othercpu-jet2.jsonl, jet1 $OC1 -> othercpu-jet1.jsonl"
( while true; do echo "$(date +%H:%M:%S) procs $(pgrep -u jihoon | wc -l) cpu_s $(ps -u jihoon -o times= | awk '{s+=$1} END {print s+0}')"; sleep 30; done ) >> "$P/jihoon-cpu.log" 2>&1 & JPID=$!

run() {         # run NAME RES ENV...: one run_dsb_baselines.sh invocation, only while SMT is off and C6 is disabled
    node_ok || { log "$1: jet2 is not in the measurement state ($(jet2_show)), stop"; exit 1; }
    log "$1 start: ${*:3}"
    mkdir -p "$2"
    ( env NO_PROFILE=1 RES="$2" "${@:3}" bash "$HERE/run_dsb_baselines.sh" ) >> "$2/driver-$1.out" 2>&1 < /dev/null 3<&-
    log "$1 rc=$?"
}
amb() {         # amb NAME RES REPLICAS WORKERS RATES CFGS [ENV...]: an ambient phase at one waypoint setting, on its own install
    local n=$1 res=$2 wn=$3 ww=$4 rates=$5 cfgs=$6; shift 6
    run "$n" "$res" PHASES=ambient RATES="$rates" AMB_IOP="$ZT" OB_WAYPOINT_REPLICAS="$wn" OB_WAYPOINT_WORKERS="$ww" AMB_CFGS="$cfgs" "$@"
}
cil() {         # cil NAME RES RATES [CIL_CFGS=... ...]: the Cilium phase (access log off overlay, cilium-envoy default)
    local n=$1 res=$2 rates=$3; shift 3
    run "$n" "$res" PHASES=cilium RATES="$rates" CILIUM_OVERLAY="$NOLOG" CILIUM_EXTRA="$ENVOY" "$@"
}
merge() { python3 "$HERE/merge_parts.py" "$@" | tee -a "$CL"; }
L5D=N0-nosidecar,N0t-nosidecar-trace,L1-opaque,L1a-l4authz,L2-l7,L3-authz,L2r-retry,L2l-log,L2t-trace,L2x-regex,L2x50-regex50,L2s-split,L2h-header,L2c-cb,L2q-ratelimit,L2all-all
ISTIO=I1n-l4-notls,I1-l4,I1a-l4authz,I1m-nometrics,I1l-log,I2n-l7-notls,I2-l7,I3-authz,I2r-retry,I2l-log,I2t-trace,I2m-nometrics,I2x-regex,I2x50-regex50,I2s-split,I2h-header,I2c-cb,I2q-ratelimit,I2all-all
AMBWP=A2-l7,A3-authz,A2r-retry,A2l-log,A2t-trace,A2m-nometrics,A2x-regex,A2x50-regex50,A2s-split,A2h-header,A2c-cb,A2all-all

for part in $PARTS; do
    case $part in
    pilot)
        PP=$P/pilot
        ST="MI_STOP_P50_MS=${STOP_P50:-500} MI_STOP_P99_MS=${STOP_P99:-1000} MI_STOP_LOW=${STOP_LOW:-0.9}"
        run pilot-side "$PP" PHASES=sidecar RATES="$R_PILOT" SIDE_CFGS=N0-nosidecar,L2-l7,I2-l7 $ST
        amb pilot-amb "$PP" "$HI_N" "$HI_W" "$R_PILOT" A2-l7 $ST
        cil pilot-cilium "$PP" "$R_PILOT" CIL_CFGS=C2-l7 $ST
        python3 "$HERE/sum_dsb.py" "$PP" | tee "$PP/SUMMARY.txt" ;;
    layout=*)
        while read -r name lay cfgs rates extra <&3; do
            [ -n "$name" ] || continue
            case $name in \#*) continue ;; esac
            [ "$lay" = - ] && lay=
            [ "$cfgs" = - ] && side= || side="PHASES=sidecar SIDE_CFGS=$cfgs"
            # shellcheck disable=SC2086
            run "$name" "$P/$name" OB_APP_THREADS=1 HR_LAYOUT="$lay" RATES="$rates" $side $extra
            python3 "$HERE/layout_dsb.py" "$P" "$name" | tee -a "$CL"
        done 3< "${part#layout=}" ;;
    lowload|lowperf)        # A2 on its own ambient install: the waypoint check counts ztunnel's connections since its start
        [ $part = lowload ] && { PL=$P/lowload; PRF=1; } || { PL=$P/lowload-perf; PRF=0; }
        run lo-side "$PL" PHASES=sidecar RATES="$R_LOW" NO_PROFILE=$PRF SIDE_CFGS=N0-nosidecar,L1-opaque,L2-l7,I1-l4,I2-l7
        amb lo-amb-l4 "$PL/amb-l4" "$LO_N" "$LO_W" "$R_LOW" A1-l4 NO_PROFILE=$PRF
        amb lo-amb-wp "$PL/amb-wp-lo" "$LO_N" "$LO_W" "$R_LOW" A2-l7 NO_PROFILE=$PRF
        merge "$PL" amb-l4 amb-wp-lo
        cil lo-cilium "$PL" "$R_LOW" NO_PROFILE=$PRF CIL_CFGS=C0-base,C2-l7 ;;
    policy)
        run p1-l5d "$P" PHASES=sidecar RATES="$R_POLICY" SIDE_CFGS=$L5D
        run p1-istio "$P" PHASES=sidecar RATES="$R_POLICY" SIDE_CFGS=$ISTIO
        amb p1-amb-l4 "$P/amb-l4" "$LO_N" "$LO_W" "$R_POLICY" A1-l4,A1a-l4authz,A1n-nolog
        amb p1-amb-mid "$P/amb-wp-mid" "$MID_N" "$MID_W" "$RA,$RB" $AMBWP
        amb p1-amb-hi "$P/amb-wp-hi" "$HI_N" "$HI_W" "$RB,$RC" A2-l7,A2all-all
        merge "$P" amb-l4 "amb-wp-mid:$RB" "amb-wp-hi:$RC"
        cil p1-cilium "$P" "$R_POLICY" CIL_CFGS=C0-base,C0a-l4policy,C2-l7,C3-authz,C3x50-regex50,C2h-header CIL_LOG_CFGS=C2l-log \
            CIL_MET_CFGS=C0m-metrics,C2m-metrics,C2all-all CIL_NOHUB_CFGS=C0n-nohubble ;;
    cilredo=*)      # Cilium policy configurations again after a failed deployment (cilredo=CFG[,CFG]; same rates)
        cil p1-cilium-redo "$P" "$R_POLICY" CIL_CFGS="${part#cilredo=}" ;;
    sideload=*)     # sidecar load curves again after a failed deployment (sideload=CFG[,CFG]; same rates and stops as load)
        ST="MI_STOP_P50_MS=${STOP_P50:-500} MI_STOP_P99_MS=${STOP_P99:-1000} MI_STOP_LOW=${STOP_LOW:-0.9}"
        run p2-side-redo "$P/load" PHASES=sidecar RATES="$R_HI" SIDE_CFGS="${part#sideload=}" $ST ;;
    ambload=*)      # the load curve's waypoint ladder again from after setting PREV (ambload=PREV, e.g. 2x4: 4x4, then 6x4
                    # if wp_hot.py asks for it); into $P/load like the load part
        PH=$P/load
        ST="MI_STOP_P50_MS=${STOP_P50:-500} MI_STOP_P99_MS=${STOP_P99:-1000} MI_STOP_LOW=${STOP_LOW:-0.9}"
        prev=${part#ambload=}; go=
        for wp in ${WP_LADDER:-2x4 4x4 6x4}; do
            [ "$wp" = "${part#ambload=}" ] && { go=1; continue; }
            [ -n "$go" ] || continue
            wn=${wp%x*}; ww=${wp#*x}
            hot=$(python3 "$HERE/wp_hot.py" "$PH/amb-wp-$prev" 0.8); rc=$?; log "$hot"
            [ $rc = 0 ] || { log "waypoint $wp skipped: no A2-l7 waypoint thread at 0.8 core and the host full at $prev"; break; }
            amb "p2-amb-$wp" "$PH/amb-wp-$wp" "$wn" "$ww" "$R_HI" A2-l7,A2all-all $ST
            prev=$wp
        done ;;
    load)       # past each configuration's overload: a curve stops once its p50 and its p99 have reached STOP_P50 and
                # STOP_P99 (500 and 1,000 ms, where the figure's curves end) or 5% of its requests failed; the first rate
                # is R_POLICY's high rate again (the deployment's warm-up, and a second point there)
        PH=$P/load
        ST="MI_STOP_P50_MS=${STOP_P50:-500} MI_STOP_P99_MS=${STOP_P99:-1000} MI_STOP_LOW=${STOP_LOW:-0.9}"
        run p2-n0 "$PH" PHASES=sidecar RATES="$R_N0" SIDE_CFGS=N0-nosidecar $ST
        run p2-side "$PH" PHASES=sidecar RATES="$R_HI" SIDE_CFGS=L2-l7,L2all-all,I2-l7,I2all-all $ST
        # the waypoint ladder (WP_LADDER, replicas x workers; dsb-choibar: the loads reach several times the earlier
        # app's): the next setting only when the previous one had an A2-l7 waypoint thread at 0.8 core or more (the
        # figure's rule takes, per load, the cheapest setting whose busiest thread stays below 0.8 core)
        prev=
        for wp in ${WP_LADDER:-2x4 4x4 6x4}; do
            wn=${wp%x*}; ww=${wp#*x}
            if [ -n "$prev" ]; then
                hot=$(python3 "$HERE/wp_hot.py" "$PH/amb-wp-$prev" 0.8); rc=$?; log "$hot"
                [ $rc = 0 ] || { log "waypoint $wp skipped: no A2-l7 waypoint thread at 0.8 core and the host full at $prev"; break; }
            fi
            amb "p2-amb-$wp" "$PH/amb-wp-$wp" "$wn" "$ww" "$R_HI" A2-l7,A2all-all $ST
            prev=$wp
        done
        cil p2-cilium "$PH" "$R_HI" CIL_CFGS=C2-l7 CIL_MET_CFGS=C2all-all $ST ;;
    perf)       # with perf record, bpftrace and perf script (NO_PROFILE=0); the low rate first as warm-up
        PF=$P/perf
        run p4-side "$PF" PHASES=sidecar RATES="$RA,$RB" NO_PROFILE=0 SIDE_CFGS=L1-opaque,L2-l7,L2all-all,L2x50-regex50,I1-l4,I2-l7,I2all-all,I2x50-regex50
        amb p4-amb-l4 "$PF/amb-l4" "$LO_N" "$LO_W" "$RA,$RB" A1-l4 NO_PROFILE=0
        amb p4-amb-mid "$PF/amb-wp-mid" "$MID_N" "$MID_W" "$RA,$RB" A2-l7 NO_PROFILE=0
        amb p4-amb-mid2 "$PF/amb-wp-mid2" "$MID_N" "$MID_W" "$RA,$RB" A2all-all NO_PROFILE=0
        merge "$PF" amb-l4 "amb-wp-mid:$RB" "amb-wp-mid2:$RB" ;;
    knee)       # from about p99 200 ms to the first load past 1 s, after a warm-up at lower loads
        for rep in ${K_REPS:-1 2}; do
            D=$P/knee/r$rep
            for kv in "n0 N0-nosidecar ${K_N0:?}" "l2 L2-l7 ${K_L2:?}" "l2all L2all-all ${K_L2A:?}" "i2 I2-l7 ${K_I2:?}" "i2all I2all-all ${K_I2A:?}"; do
                read -r n c r <<< "$kv"
                run "k$rep-$n" "$D" PHASES=sidecar RATES="$r" SIDE_CFGS="$c"
            done
            amb "k$rep-amb" "$D/amb-wp-hi" "$HI_N" "$HI_W" "${K_AMB:?}" A2-l7,A2all-all
            cil "k$rep-cil" "$D" "${K_CIL:?}" CIL_CFGS=C2-l7 CIL_MET_CFGS=C2all-all
            log "knee repetition $rep done"
        done ;;
    *) log "unknown part $part"; exit 1 ;;
    esac
    log "part $part done"
done
log "chain-dsb done"
