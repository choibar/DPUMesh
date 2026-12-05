# run_2n.sh plan= (APP=dsbp): the two-node hotelReservation (choibar fork) campaign on the split layout, as
# DPUMesh/measurement/dsb-patch was measured on one node (dsb-choibar/chain-dsb.sh: policy, load, lowload, knee), without
# the per-policy configurations. Every load is DeathStarBench's wrk2 (WRK2_ALL=1: latency1 too).
# Set by the caller: L (split), PODS ("HR_LAYOUT=..."), TOP / N0_TOP (each curve ends earlier by $STOP), WP_ABOVE (the
# larger waypoint above 1,000 req/s), WP_LO / WP_LO_TOP (the smaller one, measured up to WP_LO_TOP; export_2n.py picks per
# load the cheapest of WP_LADDER whose threads stay below 0.8 core), STEP (the load curve's step; dsb-patch: 500);
# optionally WP_TOP / WP_TOP_FROM (a still larger waypoint from WP_TOP_FROM, after a ramp by 2,000 from 1,000: which of
# WP_ABOVE's workers gets the heaviest connections is drawn per deployment, and one drew 0.82 core near the knee) and
# KNEE_PAST, KNEE_WARM_LINKERD (knee2n_plan.py), and CIL_MAIN (cilium-envoy's values for every Cilium run here, e.g.
# $DSBC/cilium-envoy-req4-c32.yaml: 32 workers; default the harness's, 16).
#   part 0   the 1-replica waypoint's node at low loads (OB: its pilot): A2-l7 with 1 x 2 at 100, 250 and 1 x 8 at
#            250, 500 req/s, on jet2 (a) and on jet1 (b); WPL1 = the node with the lower host CPU summed over the points
#   part 1   every figure configuration at latency1, 100, 250, 500 and 1,000 req/s
#   part 2   the load curves from 1,000 req/s at STEP: no mesh, each mesh's L7 base and every policy on
#   part 3   the knees again, twice (knee2n_plan.py)
: "${L:?}" "${PODS:?}" "${TOP:?}" "${N0_TOP:?}" "${WP_ABOVE:?}" "${WP_LO:?}" "${WP_LO_TOP:?}" "${STEP:?}"
LOW=100,250,500,1000
UPS=$(seq -s, 1000 "$STEP" "$TOP")
CIL_EXTRA=${CIL_MAIN:-$CIL_EXTRA}
log "cilium-envoy values: $CIL_EXTRA"
# shellcheck disable=SC2086
{
# part 0
for P in a b; do
    ambient pilot $L 100,250 $P 1x2 $PODS
    ambient pilot $L 250,500 $P 1x8 $PODS
done
WPL1=$(python3 - "$RES/pilot/$L" 2>> "$RES/config/wpl1.txt" <<'PY'
import glob, json, sys
host = {}
for P in 'ab':
    s = [json.load(open(f)) for w, rs in (('1x2', (100, 250)), ('1x8', (250, 500))) for r in rs
         for f in glob.glob(f'{sys.argv[1]}/amb-{P}-{w}/A2-l7/rep1/r{r}/summary.json')]
    host[P] = (sum(x['host'] for x in s), len(s), ' '.join(f"{x['rate']}:{x['host']:.2f}/{x['p50_ms']:.2f}ms" for x in s))
ok = all(h[1] == 4 for h in host.values())
print(min(host, key=lambda p: host[p][0]) if ok else 'missing', file=sys.stdout)
print(' | '.join(f"{p}: host sum {h[0]:.2f} ({h[2]})" for p, h in host.items()), file=sys.stderr)
PY
)
log "part 0: the 1-replica waypoint on ${WPL1} ($(tail -1 "$RES/config/wpl1.txt"))"
[ "$WPL1" = a ] || [ "$WPL1" = b ] || { log "part 0: no choice, stop"; exit 1; }
# part 1
side p1-side part1 $L N0-nosidecar,L1-opaque,L2-l7,L2all-all,I1-l4,I2-l7,I2all-all $LOW $PODS
amb p1-amb-l4 part1/amb-l4 $L A1-l4 $LOW $WPL1 1x2 $PODS
step p1-amb-install bash "$OV/mesh2n.sh" ambient-install
r2n p1-amb-lo part1/amb-lo $L A2-l7,A2all-all 100,250 WP_PLACE=$WPL1 OB_WAYPOINT_REPLICAS=1 OB_WAYPOINT_WORKERS=2 $PODS
r2n p1-amb-mid part1/amb-mid $L A2-l7,A2all-all 250,500 WP_PLACE=$WPL1 OB_WAYPOINT_REPLICAS=1 OB_WAYPOINT_WORKERS=8 $PODS
r2n p1-amb-hi part1/amb-hi $L A2-l7,A2all-all 250,500,1000 WP_PLACE=ab OB_WAYPOINT_REPLICAS=2 OB_WAYPOINT_WORKERS=4 $PODS
drop_ns
step p1-amb-restore bash "$OV/mesh2n.sh" ambient-restore
cil p1-cil part1 $L C0-base,C2-l7 $LOW nolog $PODS
cil p1-cil-met part1 $L C2all-all $LOW met $PODS
# part 2 (Linkerd ramps from 1,000: a jump to a high load made the services exit, dsb-patch)
side p2-n0 load $L N0-nosidecar "$(seq -s, 1000 "$STEP" "$N0_TOP")" $STOP MI_STOP_LOW=0.9 $PODS
side p2-side load $L L2-l7,L2all-all,I2-l7,I2all-all "$UPS" $STOP MI_STOP_LOW=0.9 $PODS
amb p2-amb-lo load/amb-$WP_LO $L A2-l7,A2all-all "$(seq -s, 1000 "$STEP" "$WP_LO_TOP")" ab $WP_LO $STOP MI_STOP_LOW=0.9 $PODS
amb p2-amb load/amb-hi $L A2-l7,A2all-all "$UPS" ab $WP_ABOVE $STOP MI_STOP_LOW=0.9 $PODS
[ -z "$WP_TOP" ] || amb p2-amb-top load/amb-$WP_TOP $L A2-l7,A2all-all \
    "$(seq -s, 1000 2000 $((WP_TOP_FROM - 1000))),$(seq -s, "$WP_TOP_FROM" "$STEP" "$TOP")" ab $WP_TOP $STOP MI_STOP_LOW=0.9 $PODS
cil p2-cil load $L C2-l7 "$UPS" nolog $STOP MI_STOP_LOW=0.9 $PODS
cil p2-cil-met load $L C2all-all "$UPS" met $STOP MI_STOP_LOW=0.9 $PODS
# part 3: the knee of every load curve twice more (knee2n_plan.py: from p99 ~200 ms to past 1 s, fresh deployments that
# warm up at lower loads first), into knee/r1, knee/r2
python3 "$OV/knee2n_plan.py" dsbp "$RES" 2 > "$RES/config/plan-knee.sh"
log "knee plan: $(grep -c '^[a-z]' "$RES/config/plan-knee.sh") runs ($RES/config/plan-knee.sh)"
. "$RES/config/plan-knee.sh"
}
