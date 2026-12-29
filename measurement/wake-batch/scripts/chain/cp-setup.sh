#!/bin/bash
# cp-setup.sh up | down | status   (on jet2, as jukebox; ssh key access to the DPU)
# Connects jet2's DPU proxy (ob-bench-cp, CP=l5d) to the cluster's Linkerd control plane.
#   up    1. namespace dpumesh-cp-bench + ServiceAccount dpu-proxy (the proxy's own identity; a namespace of its
#            own, so the token outlives the boutique namespace that every deployment recreates)
#         2. a key and CSR for <sa>.<ns>.serviceaccount.identity.linkerd.cluster.local, a 24 h token for
#            linkerd-identity's audience and the trust anchors, copied to the DPU's ob-bench-cp/identity
#         3. ssh -R from jet2: DPU loopback 28080 / 28086 / 28090 / 24317 -> linkerd-identity, linkerd-dst,
#            linkerd-policy (the destination pod) and the trace collector
#   down  stops the forwarding (the namespace and the DPU files stay; `down --purge` removes them)
set -euo pipefail
DPU=${DPU:-jukebox@192.168.100.2}
OB=${DPU_OB:-DPUMesh-bench/ob-bench-cp}
NS=${CP_NS:-dpumesh-cp-bench} SA=dpu-proxy   # CP_NS (12-07): our own namespace in the shared cluster
NAME=$SA.$NS.serviceaccount.identity.linkerd.cluster.local
RUN=${CP_RUN:-/tmp/dpumesh-cp-$USER}
mkdir -p "$RUN"; chmod 700 "$RUN"
case "${1:-}" in
up)
    kubectl get ns $NS >/dev/null 2>&1 || kubectl create ns $NS
    kubectl -n $NS get sa $SA >/dev/null 2>&1 || kubectl -n $NS create sa $SA
    T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
    openssl ecparam -name prime256v1 -genkey -noout -out "$T/key.pem" 2>/dev/null
    openssl pkcs8 -topk8 -nocrypt -in "$T/key.pem" -outform DER -out "$T/key.p8"
    # an empty subject, the name only as a DNS SAN (as the proxy's own CSR; a CN holds at most 64 characters)
    openssl req -new -key "$T/key.pem" -subj "/" -addext "subjectAltName=DNS:$NAME" -outform DER -out "$T/csr.der"
    kubectl -n $NS create token $SA --audience identity.l5d.io --duration 24h > "$T/token"
    kubectl -n linkerd get cm linkerd-identity-trust-roots -o jsonpath='{.data.ca-bundle\.crt}' > "$T/ca.crt"
    printf '%s' "$NAME" > "$T/name"
    rm -f "$T/key.pem"
    ssh -o BatchMode=yes "$DPU" "mkdir -p $OB/identity $OB/run && chmod 700 $OB/identity"
    scp -q "$T"/{key.p8,csr.der,token,ca.crt,name} "$DPU:$OB/identity/"
    bash "$(readlink -f "${BASH_SOURCE[0]}")" down >/dev/null 2>&1 || true
    ID=$(kubectl -n linkerd get svc linkerd-identity -o jsonpath='{.spec.clusterIP}')
    DST=$(kubectl -n linkerd get svc linkerd-dst -o jsonpath='{.spec.clusterIP}')
    POL=$(kubectl -n linkerd get pod -l linkerd.io/control-plane-component=destination -o jsonpath='{.items[0].status.podIP}')
    # no trace collector in the cluster (12-07 shared cluster): its port is not forwarded
    OTEL=$(kubectl -n ${OTEL_NS:-otel} get svc otel-collector -o jsonpath='{.spec.clusterIP}' 2>/dev/null || true)
    # the DPU's sshd frees an earlier forwarding's ports a moment after that client exits: try a few times
    for try in 1 2 3 4 5 6; do
        nohup ssh -N -o BatchMode=yes -o ExitOnForwardFailure=yes -o ServerAliveInterval=15 \
            -R 127.0.0.1:28080:$ID:8080 -R 127.0.0.1:28086:$DST:8086 -R 127.0.0.1:28090:$POL:8090 ${OTEL:+-R 127.0.0.1:24317:$OTEL:4317} \
            "$DPU" > "$RUN/tunnel.log" 2>&1 < /dev/null &
        echo $! > "$RUN/tunnel.pid"
        sleep 2
        kill -0 "$(cat "$RUN/tunnel.pid")" 2>/dev/null && break
        sleep 1
    done
    kill -0 "$(cat "$RUN/tunnel.pid")" 2>/dev/null || { echo "forwarding failed: $(cat "$RUN/tunnel.log")"; exit 1; }
    echo "identity $NAME; forwarding pid $(cat "$RUN/tunnel.pid"): identity $ID:8080 dst $DST:8086 policy $POL:8090 otel $OTEL:4317" ;;
down)
    p=$(cat "$RUN/tunnel.pid" 2>/dev/null || true)
    if [ -n "$p" ] && tr '\0' ' ' < "/proc/$p/cmdline" 2>/dev/null | grep -q 'ssh .*28080'; then
        kill "$p"; for _ in 1 2 3 4 5 6 7 8 9 10; do kill -0 "$p" 2>/dev/null || break; sleep 0.3; done
        echo "forwarding $p stopped"
    fi
    rm -f "$RUN/tunnel.pid"
    if [ "${2:-}" = --purge ]; then
        ssh -o BatchMode=yes "$DPU" "rm -rf $OB/identity"
        kubectl delete ns $NS --ignore-not-found
    fi ;;
status)
    p=$(cat "$RUN/tunnel.pid" 2>/dev/null || true)
    [ -n "$p" ] && kill -0 "$p" 2>/dev/null && echo "forwarding up (pid $p)" || { echo "forwarding down"; exit 1; }
    # the collector's port only when it is forwarded (no collector in the 12-07 shared cluster)
    ports="28080 28086 28090"; tr '\0' ' ' < "/proc/$p/cmdline" | grep -q 24317 && ports="$ports 24317"
    ssh -o BatchMode=yes "$DPU" "for p in $ports; do (exec 3<>/dev/tcp/127.0.0.1/\$p) 2>/dev/null && echo \"  DPU 127.0.0.1:\$p open\" || echo \"  DPU 127.0.0.1:\$p CLOSED\"; done" ;;
*) echo "usage: $0 up | down [--purge] | status" >&2; exit 2 ;;
esac
