# run_2n.sh plan= (APP=dsbp): ambient's waypoint 12 x 4 where the campaign (dsbp-main.sh) left it out. With 8 x 4 one
# worker reached 0.81-0.85 core from 9,000 req/s in one deployment, so the rule (the cheapest waypoint whose busiest thread
# stays below 0.8 core in every run at that load) takes 12 x 4 from 9,000; the campaign measured 12 x 4 at 9,000 and
# 11,000 (its warm-up) and from 12,000. Here both ambient configurations with 12 x 4 at 9,000-11,500 req/s in 500 steps,
# after a warm-up by 2,000 from 1,000, on three fresh deployments, into load-ext/r<k>/amb-12x4.
# Set by the caller: L (split), PODS ("HR_LAYOUT=...").
: "${L:?}" "${PODS:?}"
UP=1000,3000,5000,7000,9000,9500,10000,10500,11000,11500
# shellcheck disable=SC2086
{
for k in 1 2 3; do
    amb aext-$k load-ext/r$k/amb-12x4 $L A2-l7,A2all-all "$UP" ab 12x4 $STOP $PODS
done
}
