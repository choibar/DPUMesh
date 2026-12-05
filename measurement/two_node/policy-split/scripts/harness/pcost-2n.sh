# run_2n.sh plan= (APP=ob or dsbp): the two-node policy split (the user's goal 2026-11-23). The configurations of
# DPUMesh/measurement/two_node/{ob,dsb-patch} fig_policy_all (no mesh; per mesh the L7 base and every supported policy),
# on the same layouts and mesh settings as those campaigns (ob-main.sh / dsbp-main.sh part 1), at 500, 1,000 and 2,000
# req/s, with perf on both nodes at every point (run_2n.py PERF2N=1), as DPUMesh/measurement/policy-split did on one node
# (goal-20261120/chain-t1.sh): every configuration on a fresh deployment, 250 req/s first (the deployment's warm-up).
# Ambient's waypoint follows the two-node rule (DESIGN.md 4): 1 x 8 at 250-500 on WPL1 (OB jet1 = b, DSB jet2 = a,
# the campaigns' part 0), 2 x 4 one per node at 1,000, 4 x 4 half on each node at 2,000 (OB 1,250-3,500, DSB
# 1,500-5,500 req/s); each deployment warms up one load lower. One ambient install for the three settings, as part 1.
# Set by the caller: L (split), PODS (the layout's replica counts), WPL1 (a or b).
: "${L:?}" "${PODS:?}" "${WPL1:?}"
R4=250,500,1000,2000
# shellcheck disable=SC2086
{
side ps-side pcost $L N0-nosidecar,L2-l7,L2all-all,I2-l7,I2all-all $R4 PERF2N=1 $PODS
step ps-amb-install bash "$OV/mesh2n.sh" ambient-install
r2n ps-amb-mid pcost/amb-mid $L A2-l7,A2all-all 250,500 WP_PLACE=$WPL1 OB_WAYPOINT_REPLICAS=1 OB_WAYPOINT_WORKERS=8 PERF2N=1 $PODS
r2n ps-amb-hi pcost/amb-hi $L A2-l7,A2all-all 500,1000 WP_PLACE=ab OB_WAYPOINT_REPLICAS=2 OB_WAYPOINT_WORKERS=4 PERF2N=1 $PODS
r2n ps-amb-top pcost/amb-top $L A2-l7,A2all-all 1000,2000 WP_PLACE=ab OB_WAYPOINT_REPLICAS=4 OB_WAYPOINT_WORKERS=4 PERF2N=1 $PODS
drop_ns
step ps-amb-restore bash "$OV/mesh2n.sh" ambient-restore
cil ps-cil pcost $L C2-l7 $R4 nolog PERF2N=1 $PODS
cil ps-cil-met pcost $L C2all-all $R4 met PERF2N=1 $PODS
}
