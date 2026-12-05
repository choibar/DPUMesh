#!/bin/bash
# pod-identity.sh <pods file>   (on jet2, as jukebox; ssh key access to the DPU): the per-pod Linkerd proxies' identities
# (pods.sh). For each line "<pod> <pod ip> <ns> <service account> <index>": a key and CSR for
# <sa>.<ns>.serviceaccount.identity.linkerd.cluster.local, a 24 h token of that service account for linkerd-identity's
# audience, and the trust anchors, as cp-setup.sh makes the per-node proxy's, copied to the DPU's $IDBASE/id/<pod>/
# (outside jukebox's home: each proxy runs as its own uid, pods.sh chowns the directory to it).
set -euo pipefail
DPU=${DPU:-jukebox@192.168.100.2}
IDBASE=${IDBASE:-/tmp/l5dpods}
pods=${1:?pods file}
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
kubectl -n linkerd get cm linkerd-identity-trust-roots -o jsonpath='{.data.ca-bundle\.crt}' > "$T/ca.crt"
ssh -o BatchMode=yes "$DPU" "mkdir -p $IDBASE/id && chmod 755 $IDBASE $IDBASE/id"
n=0
while read -r pod pip ns sa i; do
    [ -n "$pod" ] || continue
    d=$T/$pod; mkdir -p "$d"
    name=$sa.$ns.serviceaccount.identity.linkerd.cluster.local
    openssl ecparam -name prime256v1 -genkey -noout -out "$d/key.pem" 2>/dev/null
    openssl pkcs8 -topk8 -nocrypt -in "$d/key.pem" -outform DER -out "$d/key.p8"
    openssl req -new -key "$d/key.pem" -subj "/" -addext "subjectAltName=DNS:$name" -outform DER -out "$d/csr.der"
    kubectl -n "$ns" create token "$sa" --audience identity.l5d.io --duration 24h > "$d/token"
    cp "$T/ca.crt" "$d/ca.crt"; printf '%s' "$name" > "$d/name"; rm -f "$d/key.pem"
    n=$((n + 1))
done < "$pods"
# the DPU directories may belong to an earlier run's uids: replaced through sudo by pods.sh's chown; here we only
# need write access, so the copy goes to a fresh directory and replaces the old one
A=$(mktemp); trap 'rm -rf "$T" "$A"' EXIT
tar -C "$T" -czf "$A" --exclude=ca.crt .
cat "$A" | ssh -o BatchMode=yes "$DPU" "rm -rf $IDBASE/id.new && mkdir -p $IDBASE/id.new && tar -C $IDBASE/id.new -xzf - && echo staged"
echo "$n identities staged on the DPU in $IDBASE/id.new (pods.sh start moves them into place)"
