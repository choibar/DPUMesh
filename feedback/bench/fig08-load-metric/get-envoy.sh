#!/bin/bash
# On the host: takes Envoy's released arm64 binary out of its image and copies it to the DPU.
set -euo pipefail
source "$(dirname "$0")/../common/rig.sh"
image=docker.io/envoyproxy/envoy tag=${ENVOY_TAG:-v1.36.2}
digest=$(docker manifest inspect "$image:$tag" | python3 -c 'import json, sys
print(next(m["digest"] for m in json.load(sys.stdin)["manifests"] if m["platform"]["architecture"] == "arm64"))')
container=$(docker create --platform linux/arm64 "$image@$digest")
trap 'docker rm "$container" >/dev/null; rm -f "$ROOT/build/envoy.arm64"' EXIT
docker cp -q "$container:/usr/local/bin/envoy" "$ROOT/build/envoy.arm64"
ssh "$DPU" mkdir -p "$DPU_DIR/envoy"
rsync -a "$ROOT/build/envoy.arm64" "$DPU:$DPU_DIR/envoy/envoy"
ssh "$DPU" "$DPU_DIR/envoy/envoy --version"
