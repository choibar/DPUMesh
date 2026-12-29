#!/bin/bash
# The controller, one per cluster, in the foreground: signs the topology and the
# service targets and serves them to the DPUs. Runs as a user with kubectl access.
# Arguments are passed on to dpumesh_controller.py.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
KIT=${KIT:-$HOME/dpumesh-kit}       # create-keys.sh
LISTEN=${LISTEN:-192.168.100.1}     # an address every DPU reaches, in the certificate

server=$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}')
kubectl config view --raw --minify -o jsonpath='{.clusters[0].cluster.certificate-authority-data}' |
    base64 -d >"$KIT/k8s-ca.crt"
(umask 077; kubectl -n dpumesh-sf create token sf-controller --duration=24h >"$KIT/controller.token")

exec python3 "$root/control/controller/dpumesh_controller.py" --functions --interval 1 \
    --key-dir "$KIT/controller-keys" --feed-key-dir "$KIT/feed-keys" --nodes-file "$KIT/nodes" \
    --output "$KIT/topology.v1" --listen "$LISTEN" --listen-port 18443 \
    --tls-cert "$KIT/pki/controller.crt" --tls-key "$KIT/pki/controller.key" --client-ca "$KIT/pki/ca.crt" \
    --api-server "$server" --api-token-file "$KIT/controller.token" --api-ca-file "$KIT/k8s-ca.crt" "$@"
