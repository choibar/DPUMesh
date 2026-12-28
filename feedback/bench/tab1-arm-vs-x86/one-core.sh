#!/bin/bash
# On either machine, as root: one program on one core; prints its operations per second,
# instructions per cycle and the share of cycles stalled in the front end.
#   one-core.sh <prefix-match|hpack|http2|l7-proxy> <directory of the binaries> <linkerd2-proxy checkout, for l7-proxy>
set -euo pipefail
program=$1 bin=$2 CORE=${CORE:-1}
counters() { # <perf arguments...>: "IPC 1.23, front end stalled 45%"
    local file events=instructions,cycles
    file=$(mktemp)
    ! perf list 2>/dev/null | grep -q stalled-cycles-frontend || events+=,stalled-cycles-frontend
    perf stat -x, -o "$file" -e "$events" "$@"
    awk -F, '$3 ~ /^instructions/ { i = $1 } $3 ~ /^cycles/ { c = $1 } $3 ~ /^stalled/ { f = $1 }
        END { printf "IPC %.2f", i / c; if (f > 0) printf ", front end stalled %.0f%%", 100 * f / c; print "" }' "$file"
    rm "$file"
}
case $program in
prefix-match) counters taskset -c "$CORE" "$bin/prefix-match" 20 ;;
hpack) counters taskset -c "$CORE" "$bin/hpack-h2-bench" 2000000 ;;
http2) counters taskset -c "$CORE" "$bin/hyper_bench" 500000 64 ;;
l7-proxy) # client -> proxy -> server over loopback, in a network namespace of their own
    proxy=$(cd "$3" && pwd) space=tab1 pids=()
    user=$(stat -c %u "$proxy") # reads the test certificates; the redirect leaves its connections alone
    in_ns() { ip netns exec "$space" "$@"; }
    cleanup() { kill "${pids[@]}" 2>/dev/null || true; wait 2>/dev/null || true; ip netns del "$space"; grep -m3 -iE "warn|error" "$log" || true; rm "$log"; }
    log=$(mktemp) && chmod 666 "$log"
    ip netns add "$space"
    trap cleanup EXIT
    in_ns ip link set lo up
    in_ns ip addr add 10.99.1.1/32 dev lo
    in_ns iptables -t nat -A OUTPUT -p tcp -d 10.99.1.1 --dport 9000 -m owner ! --uid-owner "$user" -j REDIRECT --to-ports 4140
    export LINKERD2_PROXY_LOG=warn
    source "$proxy/scripts/dev-proxy-env.sh" >/dev/null
    export MOCK_POLICY_ADDR=127.0.0.1:8087 MOCK_IDENTITY_ADDR=127.0.0.1:8088 MOCK_DESTINATION_ADDR=127.0.0.1:8089
    export MOCK_IDENTITY_DATA_DIR=$proxy/linkerd/app/integration/src/data MOCK_POLICY_ECHO_TARGET=1
    export LINKERD2_PROXY_OUTBOUND_LISTEN_ADDR=127.0.0.1:4140 LINKERD2_PROXY_POLICY_WORKLOAD=bench LINKERD2_PROXY_CORES=1
    start() { # <cores> <user> <program...>
        ip netns exec "$space" taskset -c "$1" setpriv --reuid "$2" --clear-groups "${@:3}" >>"$log" 2>&1 &
        pids+=($!)
    }
    for name in identity policy destination; do start 0 "$user" "$bin/mock-$name"; done
    sleep 1
    start "$CORE" "$user" "$bin/linkerd2-proxy"
    proxy_pid=$!
    start 4-9 65534 "$bin/echo-load" server 10.99.1.1:9000
    sleep 3
    in_ns taskset -c 10-15 setpriv --reuid 65534 --clear-groups "$bin/echo-load" client 10.99.1.1:9000 4 64 8 &
    client=$!
    sleep 5
    counters -p "$proxy_pid" -- sleep 4
    wait "$client" || { tail -5 "$log"; exit 1; } ;;
esac
