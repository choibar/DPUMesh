# run_2n.sh plan=: one OB pod layout on the split layout (frontends on jet1, every other pod on jet2), the rule of
# DPUMesh/measurement/dsb-patch: one layout for every mesh, grown by the service whose thread capped first, until every
# mesh's load curve ends with the node that fills first full. Each L7 base and no mesh at 1,000 req/s steps from 1,000,
# ended by the load-curve rule ($STOP); application threads and their CPU wait recorded (OB_APP_THREADS=1). Ambient's
# waypoint at WPR (6) x 4 (dsb-patch's layout search: so that the waypoint does not cap first; 2 x 4 capped from 2,000
# req/s in the pilot, 4 x 4 from 5,000 on k2 and k3), at each placement of WPLS (a: jet2, b: jet1, ab: half on each).
# Set by the caller: NAME (results under layout/NAME), PODS (OB_N_FE=.. OB_N_CAT=.. OB_N_CUR=.. OB_N_REC=..), WPLS.
: "${NAME:?}" "${PODS:?}" "${WPLS:?}"
L=split
UP=$(seq -s, 1000 1000 10000)
# shellcheck disable=SC2086
{
side $NAME-n0 layout/$NAME $L N0-nosidecar "$(seq -s, 1000 1000 16000)" $STOP OB_APP_THREADS=1 $PODS
side $NAME-side layout/$NAME $L L2-l7,I2-l7 "$UP" $STOP OB_APP_THREADS=1 $PODS
step $NAME-amb-install bash "$OV/mesh2n.sh" ambient-install
for p in $WPLS; do
    r2n $NAME-amb-$p layout/$NAME/amb-$p $L A2-l7 "$UP" WP_PLACE=$p OB_WAYPOINT_REPLICAS=${WPR:-6} OB_WAYPOINT_WORKERS=4 $STOP OB_APP_THREADS=1 $PODS
done
drop_ns
step $NAME-amb-restore bash "$OV/mesh2n.sh" ambient-restore
cil $NAME-cil layout/$NAME $L C2-l7 "$UP" nolog $STOP OB_APP_THREADS=1 $PODS
}
