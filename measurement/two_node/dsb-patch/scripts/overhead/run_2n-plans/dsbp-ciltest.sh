# run_2n.sh plan= (APP=dsbp): cilium-envoy's worker count on one hotelReservation layout (split). With Envoy's default 16
# workers on jet2, the busiest worker reached 0.82-0.93 core before jet2 was full in 4 of 7 deployments (layouts d5, d6, d7
# and the d6 campaign): which worker gets the heaviest of the few long-lived gRPC connections is drawn per deployment.
# Here 32 workers (cilium-envoy-req4-c32.yaml): C2-l7 on three deployments and C2all-all on one, the loads of the layout
# runs, to see whether the busiest worker stays below 0.8 core and what the extra workers cost against the 16-worker
# curves at the same loads.
# Set by the caller: NAME (results under layout/NAME), HR (HR_LAYOUT).
: "${NAME:?}" "${HR:?}"
L=split
UP=$(seq -s, 2000 1000 24000)
C32=$DSBC/cilium-envoy-req4-c32.yaml
# shellcheck disable=SC2086
{
for k in 1 2 3; do
    CIL_EXTRA=$C32 cil $NAME-c32-$k layout/$NAME/c32-$k $L C2-l7 "$UP" nolog $STOP MI_STOP_LOW=0.9 OB_APP_THREADS=1 HR_LAYOUT=$HR
done
CIL_EXTRA=$C32 cil $NAME-c32all layout/$NAME/c32all $L C2all-all "$UP" met $STOP MI_STOP_LOW=0.9 OB_APP_THREADS=1 HR_LAYOUT=$HR
}
