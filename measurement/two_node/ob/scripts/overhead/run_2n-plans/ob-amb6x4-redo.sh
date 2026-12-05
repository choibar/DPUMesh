# run_2n.sh plan=: the third run of ambient's L7 base with the 6 x 4 waypoint (knee/r2/amb-6x4): in ob-amb6x4.sh its
# deployment stopped at the load generator's smoke check (rapids4 could not reach frontend-1 once; the check now retries
# for 60 s). Same loads and settings as ob-amb6x4.sh.
: "${L:?}" "${PODS:?}" "${TOP:?}"
R6="1000,2000,3000,$(seq -s, 3500 250 "$TOP")"
# shellcheck disable=SC2086
{
step amb6r-install bash "$OV/mesh2n.sh" ambient-install
r2n amb6r-knee-r2 knee/r2/amb-6x4 $L A2-l7 "$R6" WP_PLACE=ab OB_WAYPOINT_REPLICAS=6 OB_WAYPOINT_WORKERS=4 $STOP $PODS
drop_ns
step amb6r-restore bash "$OV/mesh2n.sh" ambient-restore
}
