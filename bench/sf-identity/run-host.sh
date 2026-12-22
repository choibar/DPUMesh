#!/bin/bash
# Host side of the SF identity fixture: the cluster controller (as this user)
# and the node DRA driver (as root, it registers with the kubelet), each with
# a ServiceAccount token from cluster.yaml. Run from the repo root after
# `make lib examples`, setup-pki.sh and `kubectl apply -f cluster.yaml`.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
KIT=${KIT:-$HOME/sf-identity-kit}
NODE=${NODE:-jet2}
LISTEN=${LISTEN:-192.168.100.1}
DPU=${DPU:-192.168.100.2:4795}
PARENT=${PARENT:-0000:0b:00.1}
SUDO=${SUDO:-sudo}
LOG=${LOG:-$KIT/logs}
mkdir -p "$LOG"

server=$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}')
kubectl config view --raw --minify -o jsonpath='{.clusters[0].cluster.certificate-authority-data}' |
    base64 -d > "$KIT/k8s-ca.crt"
(umask 077
 kubectl -n dpumesh-sf create token sf-controller --duration=24h > "$KIT/controller.token"
 kubectl -n dpumesh-sf create token sf-dra --duration=24h > "$KIT/dra.token"
 cat > "$KIT/dra.kubeconfig" <<EOF
apiVersion: v1
kind: Config
clusters: [{name: c, cluster: {server: "$server", certificate-authority: "$KIT/k8s-ca.crt"}}]
users: [{name: dra, user: {tokenFile: "$KIT/dra.token"}}]
contexts: [{name: c, context: {cluster: c, user: dra}}]
current-context: c
EOF
)

python3 "$root/control/controller/dpumesh_controller.py" --functions --interval 1 \
    --key-dir "$KIT/controller-keys" --feed-key-dir "$KIT/feed-keys" --nodes-file "$KIT/nodes" \
    --output "$KIT/topology.v1" --listen "$LISTEN" --listen-port 18443 \
    --tls-cert "$KIT/pki/controller.crt" --tls-key "$KIT/pki/controller.key" --client-ca "$KIT/pki/ca.crt" \
    --api-server "$server" --api-token-file "$KIT/controller.token" --api-ca-file "$KIT/k8s-ca.crt" \
    >"$LOG/controller.log" 2>&1 &
echo "controller pid $!"

$SUDO "$KIT/dpumesh-dra" --node-name "$NODE" --kubeconfig "$KIT/dra.kubeconfig" \
    --functions-bin "$root/build/bin/dpumesh-functions" --parent-pci "$PARENT" \
    --mounts "/opt/mellanox/doca,$root/build:/opt/dpumesh" \
    --dpu-address "$DPU" --dpu-server-name "dpu.$NODE.dpumesh" \
    --ca "$KIT/pki/ca.crt" --cert "$KIT/pki/node.crt" --key "$KIT/pki/node.key" \
    --state-file /var/lib/dpumesh-dra/claims.json >"$LOG/dra.log" 2>&1 &
echo "DRA driver started (log $LOG/dra.log)"
