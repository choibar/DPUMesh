# 32 pairs of echo client and server, one connection each with 256 calls outstanding, on
# all 16 Arm cores. Each request has a trace id and a JWT of 687 B, not indexed.
PAIRS=${PAIRS:-32}
source "$(dirname "$0")/../common/lib.sh"
# What each step switches on, off: one task per request on tokio's queues, as Linkerd's own proxy does.
UNMERGED="DMESH_INLINE_STREAMS=0 DMESH_H2_CLIENT_DIRECT=0 DMESH_QUEUE_DIRECT=0 DMESH_POOL_DIRECT=0"
# Linkerd's queues fail their requests and close the connection after 3 s without room,
# which the closed loop reaches in the steps before task merging.
QUEUES=LINKERD2_PROXY_OUTBOUND_HTTP_FAILFAST_TIMEOUT=60s
measure_pairs() {
    local n clients=()
    for n in $(seq "$PAIRS"); do start_server "$n"; done
    for n in $(seq "$PAIRS"); do
        CLIENT=header-load client "pair-$n" "$n" -conns 1 -m 256 -index=false \
            -headers traceparent:55,authorization:694 -warm 8s -dur "${SECONDS_MEASURED:-8}s" &
        clients+=($!)
    done
    for n in "${clients[@]}"; do wait "$n"; done
    python3 "$BENCH/common/merge.py" "$logs"/pair-*.json | tee "$logs/result.txt"
}
