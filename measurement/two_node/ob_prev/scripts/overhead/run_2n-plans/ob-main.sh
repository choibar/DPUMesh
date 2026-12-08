# run_2n.sh plan=: the two-node OB campaign on one node layout, as DPUMesh/measurement/ob was measured on one node
# (chain-p26.sh, chain-p26b.sh), without the per-policy configurations (the two-node figures need no per-policy cost).
# Set by the caller (run_2n.sh's environment): L (node layout), PODS (the layout's replica counts, e.g.
# "OB_N_FE=10 OB_N_CAT=4 OB_N_CUR=3 OB_N_REC=8"), TOP / N0_TOP (the highest load of the mesh / no-mesh curves; each curve
# ends earlier by the load-curve rule, $STOP), WP_ABOVE (the waypoint above 1,000 req/s, e.g. 4x4).
#   part 1   every figure configuration at latency1, 100, 250, 500 and 1,000 req/s (Fig. A and D at 500, the
#            low-load latency table, the curves' points up to 1,000)
#   part 2   the load curves from 1,000 req/s at 250 req/s steps: no mesh, each mesh's L7 base and every policy on
#   part 3   the knees again, twice (knee2n_plan.py)
# Ambient's waypoint (replicas x workers, placement), chosen on the 26- and 29-pod pilots (results pilot/, layout/s1):
#   1 x 2 at 100-250 and 1 x 8 at 500 on jet1 (with the frontends: 0.1-0.5 core and 0.2-0.6 ms below jet2);
#   2 x 4 at 1,000 one replica on each node; above 1,000 WP_ABOVE, half on each node (2 x 4 capped from 2,000 req/s:
#   every worker at 0.8-0.99 core; 4 x 4 split ends with jet2 full like the other meshes).
: "${L:?}" "${PODS:?}" "${TOP:?}" "${N0_TOP:?}" "${WP_ABOVE:?}"
LOW=100,250,500,1000
# shellcheck disable=SC2086
{
# part 1
side p1-side part1 $L N0-nosidecar,L1-opaque,L2-l7,L2all-all,I1-l4,I2-l7,I2all-all $LOW $PODS
amb p1-amb-l4 part1/amb-l4 $L A1-l4 $LOW b 1x2 $PODS
step p1-amb-install bash "$OV/mesh2n.sh" ambient-install
r2n p1-amb-lo part1/amb-lo $L A2-l7,A2all-all 100,250 WP_PLACE=b OB_WAYPOINT_REPLICAS=1 OB_WAYPOINT_WORKERS=2 $PODS
r2n p1-amb-mid part1/amb-mid $L A2-l7,A2all-all 250,500 WP_PLACE=b OB_WAYPOINT_REPLICAS=1 OB_WAYPOINT_WORKERS=8 $PODS
r2n p1-amb-hi part1/amb-hi $L A2-l7,A2all-all 250,500,1000 WP_PLACE=ab OB_WAYPOINT_REPLICAS=2 OB_WAYPOINT_WORKERS=4 $PODS
drop_ns
step p1-amb-restore bash "$OV/mesh2n.sh" ambient-restore
cil p1-cil part1 $L C0-base,C2-l7 $LOW nolog $PODS
cil p1-cil-met part1 $L C2all-all $LOW met $PODS
# part 2
side p2-n0 load $L N0-nosidecar "$(steps 1000 "$N0_TOP")" $STOP $PODS
side p2-side load $L L2-l7,L2all-all,I2-l7,I2all-all "$(steps 1000 "$TOP")" $STOP $PODS
amb p2-amb load/amb-hi $L A2-l7,A2all-all "$(steps 1000 "$TOP")" ab $WP_ABOVE $STOP $PODS
cil p2-cil load $L C2-l7 "$(steps 1000 "$TOP")" nolog $STOP $PODS
cil p2-cil-met load $L C2all-all "$(steps 1000 "$TOP")" met $STOP $PODS
# part 3: the knee of every load curve twice more (knee2n_plan.py: from p99 ~200 ms to past 1 s, fresh deployments that
# warm up at lower loads first), into knee/r1, knee/r2
python3 "$OV/knee2n_plan.py" ob "$RES" 2 > "$RES/config/plan-knee.sh"
log "knee plan: $(grep -c '^[a-z]' "$RES/config/plan-knee.sh") runs ($RES/config/plan-knee.sh)"
. "$RES/config/plan-knee.sh"
}
