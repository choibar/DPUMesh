# run_2n.sh plan= (APP=dsbp): one hotelReservation (choibar fork) pod layout on the split layout (the frontend
# Deployment on jet1, every other pod on jet2), searched as DPUMesh/measurement/dsb-patch's was (dsb-choibar/layout/sel3-6):
# one layout for every mesh, grown from k4 (frontend 4, search 2, profile 2, reservation 1, the rest 1) by the service
# whose thread capped first, until every mesh's load curve ends with the node that fills first full. no mesh and each
# mesh's L7 base, ended by the load-curve rule ($STOP and MI_STOP_LOW=0.9: p99 1 s with < 90% of the load served);
# Linkerd ramps from 2,000 (a jump to a high load right after the warm-up made the services exit, dsb-patch); ambient's
# waypoint WPR x 4, sized so that the waypoint does not cap first (d1's 4 x 4: a worker at 0.88 core from 5,000 req/s,
# so 8 x 4 from d2). Application threads and their CPU wait recorded. Cilium's busiest envoy worker depends on which
# connections land on it, drawn per deployment (d5 0.89, d6 0.77, the d6 campaign 0.93, 0.82, 0.77): CIL2=1 deploys it a
# second time (layout/NAME/cil2).
# Set by the caller: NAME (results under layout/NAME), HR (HR_LAYOUT), WPL (the waypoint's placement: a, b or ab), WPR, CIL2.
: "${NAME:?}" "${HR:?}" "${WPL:?}"
L=split
UP=$(seq -s, 2000 1000 24000)
# shellcheck disable=SC2086
{
side $NAME-n0 layout/$NAME $L N0-nosidecar "$(seq -s, 4000 2000 44000)" $STOP MI_STOP_LOW=0.9 OB_APP_THREADS=1 HR_LAYOUT=$HR
side $NAME-side layout/$NAME $L L2-l7,I2-l7 "$UP" $STOP MI_STOP_LOW=0.9 OB_APP_THREADS=1 HR_LAYOUT=$HR
amb $NAME-amb layout/$NAME/amb $L A2-l7 "$UP" $WPL ${WPR:-4}x4 $STOP MI_STOP_LOW=0.9 OB_APP_THREADS=1 HR_LAYOUT=$HR
cil $NAME-cil layout/$NAME $L C2-l7 "$UP" nolog $STOP MI_STOP_LOW=0.9 OB_APP_THREADS=1 HR_LAYOUT=$HR
[ -z "$CIL2" ] || cil $NAME-cil2 layout/$NAME/cil2 $L C2-l7 "$UP" nolog $STOP MI_STOP_LOW=0.9 OB_APP_THREADS=1 HR_LAYOUT=$HR
}
