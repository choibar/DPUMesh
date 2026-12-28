#!/bin/bash
# Joins a proxy on the DPU to the cluster's Linkerd control plane. On the host.
#
#   linkerd-cp.sh up <namespace> <pod> [dpu|peer-dpu]
#                         as which Pod the proxy asks for its policies. Writes what the proxy needs to
#                         <DPU_DIR>/linkerd-cp/env on that DPU (dpu.sh: ENV=linkerd-cp/env)
#   linkerd-cp.sh down    ends the forwarding, to both DPUs
#
# The proxy has an identity of its own, the ServiceAccount dpu-proxy of that namespace. It reaches the
# control plane through ports of the DPU's loopback that ssh forwards from the DPU's host.
set -euo pipefail
source "$(dirname "$0")/rig.sh"
pid_file() { echo "/tmp/dpumesh-bench-cp-$(id -u)-$1.pid"; }

down() { # [machine...]
    local machine
    for machine in "${@:-dpu}"; do
        [ ! -f "$(pid_file "$machine")" ] || kill "$(cat "$(pid_file "$machine")")" 2>/dev/null || true
        rm -f "$(pid_file "$machine")"
    done
}

up() {
    local machine=${3:-dpu} name=dpu-proxy.$1.serviceaccount.identity.linkerd.cluster.local
    local dir identity destination policy forward
    kubectl -n "$1" get serviceaccount dpu-proxy >/dev/null 2>&1 || kubectl -n "$1" create serviceaccount dpu-proxy >/dev/null
    dir=$(mktemp -d)
    trap 'rm -rf "$dir"' RETURN
    openssl ecparam -name prime256v1 -genkey -noout -out "$dir/key.pem"
    openssl pkcs8 -topk8 -nocrypt -in "$dir/key.pem" -outform DER -out "$dir/key.p8"
    openssl req -new -key "$dir/key.pem" -subj / -addext "subjectAltName=DNS:$name" -outform DER -out "$dir/csr.der"
    rm "$dir/key.pem"
    kubectl -n "$1" create token dpu-proxy --audience identity.l5d.io --duration 24h >"$dir/token"
    kubectl -n linkerd get configmap linkerd-identity-trust-roots -o jsonpath='{.data.ca-bundle\.crt}' >"$dir/ca.crt"
    cat >"$dir/env" <<ENV
here=\$PWD/linkerd-cp services=linkerd.serviceaccount.identity.linkerd.cluster.local
unset MOCK_POLICY_ECHO_TARGET
export LINKERD2_PROXY_IDENTITY_DIR=\$here LINKERD2_PROXY_IDENTITY_TOKEN_FILE=\$here/token LINKERD2_PROXY_IDENTITY_LOCAL_NAME=$name
export LINKERD2_PROXY_IDENTITY_TRUST_ANCHORS="\$(cat \$here/ca.crt)"
export LINKERD2_PROXY_IDENTITY_SVC_ADDR=127.0.0.1:28080 LINKERD2_PROXY_IDENTITY_SVC_NAME=linkerd-identity.\$services
export LINKERD2_PROXY_DESTINATION_SVC_ADDR=127.0.0.1:28086 LINKERD2_PROXY_DESTINATION_SVC_NAME=linkerd-destination.\$services
export LINKERD2_PROXY_POLICY_SVC_ADDR=127.0.0.1:28090 LINKERD2_PROXY_POLICY_SVC_NAME=linkerd-destination.\$services
export LINKERD2_PROXY_POLICY_WORKLOAD='{"ns":"$1","pod":"$2"}' LINKERD2_PROXY_DESTINATION_CONTEXT='{"ns":"$1","pod":"$2"}'
# As Linkerd's injector sets them for a sidecar:
export LINKERD2_PROXY_DESTINATION_PROFILE_NETWORKS=10.0.0.0/8,100.64.0.0/10,172.16.0.0/12,192.168.0.0/16,fd00::/8
export LINKERD2_PROXY_POLICY_CLUSTER_NETWORKS=\$LINKERD2_PROXY_DESTINATION_PROFILE_NETWORKS
export LINKERD2_PROXY_DESTINATION_PROFILE_SUFFIXES=svc.cluster.local.
export LINKERD2_PROXY_CONTROL_STREAM_INITIAL_TIMEOUT=3s LINKERD2_PROXY_CONTROL_STREAM_IDLE_TIMEOUT=5m LINKERD2_PROXY_CONTROL_STREAM_LIFETIME=1h
export LINKERD2_PROXY_OUTBOUND_CONNECT_TIMEOUT=1000ms LINKERD2_PROXY_OUTBOUND_DISCOVERY_IDLE_TIMEOUT=5s LINKERD2_PROXY_INBOUND_DISCOVERY_IDLE_TIMEOUT=90s
export LINKERD2_PROXY_OUTBOUND_SERVER_HTTP2_KEEP_ALIVE_INTERVAL=10s LINKERD2_PROXY_OUTBOUND_SERVER_HTTP2_KEEP_ALIVE_TIMEOUT=3s
ENV
    tar -C "$dir" -cf - key.p8 csr.der token ca.crt env |
        on "$machine" "umask 077; mkdir -p $DPU_DIR/linkerd-cp && tar -C $DPU_DIR/linkerd-cp --no-same-permissions -xmf -"

    down "$machine"
    address() { kubectl -n linkerd get service "$1" -o jsonpath='{.spec.clusterIP}'; }
    identity=$(address linkerd-identity) destination=$(address linkerd-dst)
    policy=$(kubectl -n linkerd get endpointslices -l kubernetes.io/service-name=linkerd-policy -o jsonpath='{.items[0].endpoints[0].addresses[0]}')
    forward="ssh -N -o BatchMode=yes -o ExitOnForwardFailure=yes -o ServerAliveInterval=15 -R 127.0.0.1:28080:$identity:8080 \
        -R 127.0.0.1:28086:$destination:8086 -R 127.0.0.1:28090:$policy:8090 $DPU"
    mkfifo "$dir/open" # nothing writes to it: the forwarding from the peer ends with its standard input, that is with us
    if [ "$machine" = dpu ]; then $forward </dev/null >/dev/null 2>&1 &
    else ssh -o BatchMode=yes "$PEER" "$forward & cat >/dev/null; kill \$!" <>"$dir/open" >/dev/null 2>&1 & fi
    echo $! >"$(pid_file "$machine")"
    for _ in $(seq 20); do
        ! on "$machine" "exec 3<>/dev/tcp/127.0.0.1/28090" 2>/dev/null || return 0
        sleep 0.5
    done
    echo "could not forward the control plane's ports to $machine" >&2
    exit 1
}

case ${1:-} in
up) up "$2" "$3" "${4:-dpu}" ;;
down) down dpu peer-dpu ;;
*) echo "usage: $0 up <namespace> <pod> [dpu|peer-dpu] | down" >&2; exit 2 ;;
esac
