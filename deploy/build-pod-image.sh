#!/bin/bash
# A base image for Pods that use DPUMesh: Ubuntu 24.04 plus this host's rdma-core
# user libraries (the DOCA runtime links against them; Ubuntu's own rdma-core is
# older than the one DOCA ships with). DOCA and the DPUMesh build are not in
# the image: the DRA driver mounts them read-only through CDI. Imported into
# containerd's k8s.io namespace on this node.
set -euo pipefail
IMAGE=${IMAGE:-dpumesh-sf-app:1}
ctx=$(mktemp -d)
trap 'rm -rf "$ctx"' EXIT
mkdir -p "$ctx/lib" "$ctx/providers" "$ctx/etc"
for l in libibverbs.so.1 libmlx5.so.1 libnl-3.so.200 libnl-route-3.so.200; do
    cp -L "/lib/x86_64-linux-gnu/$l" "$ctx/lib/"
done
cp -L /usr/lib/x86_64-linux-gnu/libibverbs/libmlx5-rdmav*.so "$ctx/providers/"
cp /etc/libibverbs.d/mlx5.driver "$ctx/etc/"
cat > "$ctx/Dockerfile" <<'EOF'
FROM ubuntu:24.04
COPY lib/ /usr/lib/x86_64-linux-gnu/
COPY providers/ /usr/lib/x86_64-linux-gnu/libibverbs/
COPY etc/ /etc/libibverbs.d/
RUN ldconfig
EOF
docker build -q -t "$IMAGE" "$ctx"
docker save -o "$ctx/image.tar" "$IMAGE"
chmod 644 "$ctx/image.tar"
${SUDO:-sudo} ctr -n k8s.io images import "$ctx/image.tar" >/dev/null
echo "$IMAGE imported into containerd (k8s.io)"
