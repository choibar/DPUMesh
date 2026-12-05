# run_2n.sh plan= (APP=dsbp): Linkerd's L7 base (L2-l7) to its knee, three times. In the campaign (dsbp-main.sh) its load
# curve ended at 10,000 req/s, where the profile services exited (a memcached error, p99 30 ms at 9,500), and its knee
# repetitions ended 2,000 above that (p99 58 ms at 12,000). Each run is a fresh deployment that ramps from 1,000 req/s by
# 500 until the stop rule (STOP), into load-ext/r<k> (export_2n.py takes load* and knee* points alike).
# Set by the caller: L (split), PODS ("HR_LAYOUT=...").
: "${L:?}" "${PODS:?}"
UP=$(seq -s, 1000 500 24000)
# shellcheck disable=SC2086
{
for k in 1 2 3; do
    side lext-$k load-ext/r$k $L L2-l7 "$UP" $STOP $PODS
done
}
