#!/bin/bash
# start.sh mocks | proxy <tag>: starts the mock control plane (on MOCK_CPUS) or
# the proxy (on PROXY_CPUS) in the background. `proxy` logs to run/proxy-<tag>.log
# and returns once the proxy is ready, or fails after 30 s.
set -eu
source "$(dirname "$0")/env.sh"
trap '' HUP # what is started here outlives the SSH session

case "${1:-}" in
    mocks)
        MOCK_CPUS=${MOCK_CPUS:-7,8} start_mocks "$run" ;;
    proxy)
        taskset -c "${PROXY_CPUS:-11}" "$LINKERD2_PROXY_ROOT/target/release/linkerd2-proxy" \
            >"$run/proxy-$2.log" 2>&1 &
        pid=$!
        echo $pid >"$run/proxy.pid"
        for _ in $(seq 1 300); do
            kill -0 $pid 2>/dev/null || { echo "proxy exited" >&2; exit 1; }
            curl -sf --max-time 1 "http://$LINKERD2_PROXY_ADMIN_LISTEN_ADDR/ready" >/dev/null && exit 0
            sleep 0.1
        done
        echo "proxy not ready after 30 s" >&2
        exit 1 ;;
    *)
        echo "usage: $0 mocks | proxy <tag>" >&2
        exit 2 ;;
esac
