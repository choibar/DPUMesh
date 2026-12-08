# run_2n.sh plan=: ambient with every policy on (A2all-all) again, its load curve and its two knee repetitions: in the
# campaign (ob-main.sh) its deployment failed at the waypoint step (run_2n.py waited on the old ReplicaSet's terminating
# waypoint pod; the wait now skips terminating pods). Same settings as ob-main.sh (the caller sets L, PODS, TOP, WP_ABOVE).
: "${L:?}" "${PODS:?}" "${TOP:?}" "${WP_ABOVE:?}"
# shellcheck disable=SC2086
{
amb p2r-amb load/amb-hi $L A2all-all "$(steps 1000 "$TOP")" ab $WP_ABOVE $STOP $PODS
python3 "$OV/knee2n_plan.py" ob "$RES" 2 | grep -E '^#|A2all-all' > "$RES/config/plan-knee-amball.sh"
log "knee plan (A2all-all): $(grep -c '^[a-z]' "$RES/config/plan-knee-amball.sh") runs"
. "$RES/config/plan-knee-amball.sh"
}
