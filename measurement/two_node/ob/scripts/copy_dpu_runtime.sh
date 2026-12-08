#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 1 || ! $1 =~ ^/[a-zA-Z0-9_./-]+$ ]]; then
  printf 'Usage: %s /absolute/build/path/on/jet2-dpu\n' "$0" >&2
  exit 2
fi

dpu_src=${1%/}
old_runtime=/opt/dpumesh-ob-sf-stage-1205-0541
dpu_runtime="/opt/dpumesh-ob-current-$(date +%Y%m%d-%H%M%S)"
proxy=linkerd2-proxy/target/release/linkerd2-proxy
crypto=src/transport/build/peer/dpumesh_crypto_owner
nodes=(jet1-dpu jet2-dpu)
declare -A stages=()
artifacts=$(mktemp -d /tmp/ob-dpu-artifacts.XXXXXX)

cleanup() {
  for node in "${nodes[@]}"; do
    if [[ -n ${stages[$node]:-} ]]; then
      ssh "root@$node" "rm -rf -- '${stages[$node]}'" ||
        printf 'Could not remove staging directory %s:%s\n' "$node" "${stages[$node]}" >&2
    fi
  done
  rm -rf -- "$artifacts"
}
trap cleanup EXIT

scp "root@jet2-dpu:$dpu_src/$proxy" "$artifacts/"
scp "root@jet2-dpu:$dpu_src/$crypto" "$artifacts/"
if [[ ! -s "$artifacts/linkerd2-proxy" || ! -s "$artifacts/dpumesh_crypto_owner" ]]; then
  printf 'Empty build artifact from %s on jet2-dpu\n' "$dpu_src" >&2
  exit 1
fi
proxy_hash=$(sha256sum "$artifacts/linkerd2-proxy" | cut -d ' ' -f1)
crypto_hash=$(sha256sum "$artifacts/dpumesh_crypto_owner" | cut -d ' ' -f1)

# Fully stage and verify both nodes before either runtime is published.
for node in "${nodes[@]}"; do
  stages[$node]=$(ssh "root@$node" "test ! -e '$dpu_runtime' && mktemp -d /opt/.ob-dpu-runtime.XXXXXX")
  stage=${stages[$node]}
  ssh "root@$node" "cp -a '$old_runtime' '$stage/runtime'"
  scp "$artifacts/linkerd2-proxy" "$artifacts/dpumesh_crypto_owner" "root@$node:$stage/"
  ssh "root@$node" bash -s -- "$stage" "$proxy_hash" "$crypto_hash" <<'REMOTE'
set -euo pipefail
stage=$1
proxy=linkerd2-proxy/target/release/linkerd2-proxy
install -m 755 "$stage/linkerd2-proxy" "$stage/runtime/$proxy"
install -m 755 "$stage/dpumesh_crypto_owner" "$stage/runtime/dpumesh_crypto_owner"
cd "$stage/runtime"
printf '%s  %s\n' "$2" "$proxy" "$3" dpumesh_crypto_owner | sha256sum --check >&2
REMOTE
done

for node in "${nodes[@]}"; do
  ssh "root@$node" "mv -T -n -- '${stages[$node]}/runtime' '$dpu_runtime' && test ! -e '${stages[$node]}/runtime'"
  printf '%s: %s\n' "$node" "$dpu_runtime" >&2
done

printf '%s\n' "$dpu_runtime"
