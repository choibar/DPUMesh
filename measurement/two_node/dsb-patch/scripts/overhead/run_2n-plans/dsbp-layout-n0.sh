# run_2n.sh plan= (APP=dsbp): a layout candidate's no-mesh curve alone (dsbp-layout.sh's first line), for a candidate whose
# no-mesh curve ran with rapids4's TIME_WAIT ports not reused (connect errors above 20,000 req/s).
: "${NAME:?}" "${HR:?}"
# shellcheck disable=SC2086
side $NAME-n0 layout/$NAME split N0-nosidecar "$(seq -s, 4000 2000 44000)" $STOP MI_STOP_LOW=0.9 OB_APP_THREADS=1 HR_LAYOUT=$HR
