#!/bin/bash
# Keys and certificates, written under $KIT (default ~/dpumesh-kit). install.sh
# takes the cluster's from here into Kubernetes, where the controller issues the
# certificates of the nodes. With NODE it also makes those of one node, for the
# programs run by hand; nothing renews them.
#   pki/ca.{crt,key}            the CA. It and what it signs here last $DAYS (30) days
#   controller-keys/            Ed25519 topology signing key (raw 32 B) + active
#   controller-pub/             its public half, the DPU's DPUMESH_CONTROLLER_KEY_DIR
#   feed-keys/                  HMAC key for node-scoped feeds + active
# and with NODE
#   pki/node.{crt,key}          the node: URI SAN spiffe://dpumesh.io/node/$NODE.
#                               The DRA driver presents it to the DPU's local
#                               control; the DPU's feed fetcher to the controller.
#   pki/dpu-server.{crt,key}    the DPU's local control, DNS SAN $DPU_NAME
#   pki/controller.{crt,key}    the controller's listener, IP SAN $CONTROLLER_IP
#   node-static.pub             placeholder DPU static key (hex), reported to the controller
#   nodes                       the controller's operator node file
set -euo pipefail
KIT=${KIT:-$HOME/dpumesh-kit}
DAYS=${DAYS:-30}
NODE=${NODE:-} # the Kubernetes name of the host
DPU_NAME=${DPU_NAME:-dpu.$NODE.dpumesh}
CONTROLLER_IP=${CONTROLLER_IP:-192.168.100.1}
DPU_RDMA=${DPU_RDMA:-192.168.100.2:4790}
mkdir -p "$KIT"/{pki,controller-keys,controller-pub,feed-keys}
chmod 700 "$KIT" "$KIT"/controller-keys "$KIT"/controller-pub "$KIT"/feed-keys
cd "$KIT/pki"

openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days "$DAYS" \
    -subj "/CN=dpumesh CA" -addext keyUsage=critical,keyCertSign,cRLSign \
    -keyout ca.key -out ca.crt 2>/dev/null
chmod 600 ca.key

python3 - "$KIT" <<'EOF'
import os, sys
from pathlib import Path
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
kit = Path(sys.argv[1])
def private(path, data):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    os.write(fd, data); os.close(fd)
key = Ed25519PrivateKey.generate()
raw = key.private_bytes(serialization.Encoding.Raw, serialization.PrivateFormat.Raw,
                        serialization.NoEncryption())
pub = key.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
private(kit / "controller-keys/sf1.key", raw)
(kit / "controller-keys/active").write_text("sf1\n")
private(kit / "controller-pub/sf1.key", pub)
private(kit / "feed-keys/feed1.key", os.urandom(32))
(kit / "feed-keys/active").write_text("feed1\n")
EOF
echo "credentials in $KIT"
[ -n "$NODE" ] || exit 0

leaf() {   # name san
    openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/CN=$1" \
        -keyout "$1.key" -out "$1.csr" 2>/dev/null
    openssl x509 -req -in "$1.csr" -CA ca.crt -CAkey ca.key -CAcreateserial -days "$DAYS" \
        -extfile <(printf 'subjectAltName=%s\nextendedKeyUsage=serverAuth,clientAuth\n' "$2") \
        -out "$1.crt" 2>/dev/null
    rm -f "$1.csr"
    chmod 600 "$1.key"
}
leaf node "URI:spiffe://dpumesh.io/node/$NODE"
leaf dpu-server "DNS:$DPU_NAME"
leaf controller "IP:$CONTROLLER_IP,DNS:dpumesh-controller"
openssl rand -hex 32 >"$KIT/node-static.pub"
printf '%s %s %s\n' "$NODE" "$DPU_RDMA" "$(cat "$KIT/node-static.pub")" > "$KIT/nodes"
