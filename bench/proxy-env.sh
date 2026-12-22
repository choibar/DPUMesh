# The proxy on the DPU with the mock Linkerd control plane, as the fixtures of
# this directory run it. To be sourced, by Bash.
#
#   proxy_env <port base> <policy workload>   exports what the proxy and the mocks read
#   start_mocks <log directory>               starts the three mock servers in the background
#
# Every fixture has a port base of its own, so two of them can run on one DPU.
# The mocks are those of linkerd2-proxy/linkerd/app/integration.

proxy_env() {
    local base=$1 workload=$2
    LINKERD2_PROXY_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../linkerd2-proxy" && pwd)
    export LINKERD2_PROXY_ROOT
    # The default of dev-proxy-env.sh, linkerd=debug, writes a line per request.
    export LINKERD2_PROXY_LOG=${LINKERD2_PROXY_LOG:-warn,linkerd=info,hickory=error}
    source "$LINKERD2_PROXY_ROOT/scripts/dev-proxy-env.sh" >/dev/null

    export MOCK_POLICY_ADDR=127.0.0.1:$((base + 87))
    export MOCK_IDENTITY_ADDR=127.0.0.1:$((base + 88))
    export MOCK_DESTINATION_ADDR=127.0.0.1:$((base + 89))
    export MOCK_IDENTITY_DATA_DIR="$LINKERD2_PROXY_ROOT/linkerd/app/integration/src/data"
    # Every flow goes to its original destination.
    export MOCK_POLICY_ECHO_TARGET=1

    export LINKERD2_PROXY_POLICY_SVC_ADDR=$MOCK_POLICY_ADDR
    export LINKERD2_PROXY_IDENTITY_SVC_ADDR=$MOCK_IDENTITY_ADDR
    export LINKERD2_PROXY_DESTINATION_SVC_ADDR=$MOCK_DESTINATION_ADDR
    export LINKERD2_PROXY_OUTBOUND_LISTEN_ADDR=127.0.0.1:$((base + 140))
    export LINKERD2_PROXY_INBOUND_LISTEN_ADDR=127.0.0.1:$((base + 143))
    export LINKERD2_PROXY_CONTROL_LISTEN_ADDR=127.0.0.1:$((base + 190))
    export LINKERD2_PROXY_ADMIN_LISTEN_ADDR=127.0.0.1:$((base + 191))
    export LINKERD2_PROXY_POLICY_WORKLOAD=$workload
    export LINKERD2_PROXY_INBOUND_DEFAULT_POLICY=all-unauthenticated

    # Each DMA worker runs a proxy runtime of its own.
    export DMESH_SHARDED=1 DMESH_NUM_WORKERS=${DMESH_NUM_WORKERS:-1}
    export LINKERD2_PROXY_CORES=1
}

start_mocks() {
    local logs=$1 name
    for name in mock-identity mock-policy mock-destination; do
        taskset -c "${MOCK_CPUS:-0-1}" "$LINKERD2_PROXY_ROOT/target/release/$name" \
            >"$logs/$name.log" 2>&1 &
        echo $! >"$logs/$name.pid"
    done
}
