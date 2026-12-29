#!/bin/bash
# The DRA driver, one per host, in the foreground: gives each Pod a host SF of its
# own. Runs as a user with kubectl access; the driver itself runs as root, because
# it registers with the kubelet.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
: "${NODE:?the Kubernetes name of this host}"
: "${PARENT:?the PF whose SFs the Pods get, for example 0000:0b:00.1}"
KIT=${KIT:-$HOME/dpumesh-kit}       # create-keys.sh
DPU=${DPU:-192.168.100.2:4791}      # DPUMESH_LOCAL_ADDRESS:DPUMESH_LOCAL_PORT of run-proxy.sh
DRIVER=${DRIVER:-$root/build/bin/dpumesh-dra}

server=$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}')
ca=$(kubectl config view --raw --minify -o jsonpath='{.clusters[0].cluster.certificate-authority-data}')
(umask 077; kubectl -n dpumesh-sf create token sf-dra --duration=24h >"$KIT/dra.token")
cat >"$KIT/dra.kubeconfig" <<END
apiVersion: v1
kind: Config
clusters: [{name: c, cluster: {server: "$server", certificate-authority-data: "$ca"}}]
users: [{name: dra, user: {tokenFile: "$KIT/dra.token"}}]
contexts: [{name: c, context: {cluster: c, user: dra}}]
current-context: c
END

"$root/deploy/scripts/images/gather.sh" pod "$root/build"
exec ${SUDO-sudo} "$DRIVER" --node-name "$NODE" --kubeconfig "$KIT/dra.kubeconfig" \
    --functions-bin "$root/build/bin/dpumesh-functions" --parent-pci "$PARENT" \
    --mounts "/opt/mellanox/doca,$root/build:/opt/dpumesh,$root/build/libibverbs.d:/etc/libibverbs.d" \
    --dpu-address "$DPU" --dpu-server-name "${DPU_NAME:-dpu.$NODE.dpumesh}" \
    --ca "$KIT/pki/ca.crt" --cert "$KIT/pki/node.crt" --key "$KIT/pki/node.key" \
    --state-file /var/lib/dpumesh-dra/claims.json
