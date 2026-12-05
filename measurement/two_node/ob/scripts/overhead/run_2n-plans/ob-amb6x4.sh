# run_2n.sh plan=: ambient's two curves (L7 base, every policy) with a 6 x 4 waypoint (three replicas on each server) from
# 3,500 req/s, three runs each (load/amb-6x4, knee/r1/amb-6x4, knee/r2/amb-6x4). In the campaign the 4 x 4 waypoint of
# A2all-all reached 0.81-0.87 core on one worker at 3,750-5,000 req/s in one of its three runs (knee/r2), before its
# curve's end; the waypoint per load is the cheapest setting whose busiest thread stays below 0.8 core in every
# configuration and run at that load (export_2n.py). Each run on its own ambient install and fresh deployments that
# ramp up first (1,000, 2,000, 3,000 req/s). Set by the caller: L, PODS, TOP.
: "${L:?}" "${PODS:?}" "${TOP:?}"
R6="1000,2000,3000,$(seq -s, 3500 250 "$TOP")"
# shellcheck disable=SC2086
{
for part in load knee/r1 knee/r2; do
    tag=$(echo "$part" | tr / -)
    step amb6-$tag-install bash "$OV/mesh2n.sh" ambient-install
    r2n amb6-$tag $part/amb-6x4 $L A2-l7,A2all-all "$R6" WP_PLACE=ab OB_WAYPOINT_REPLICAS=6 OB_WAYPOINT_WORKERS=4 $STOP $PODS
    drop_ns
    step amb6-$tag-restore bash "$OV/mesh2n.sh" ambient-restore
done
}
