#!/bin/bash
# build.sh (nodpa-20261206): on the DPU, in ~/DPUMesh-nodpa (the jet2 tree /home/jukebox/DPUMesh-armdma at
# test/arm-dma-pr, copied by push.sh): the transport archives, then linkerd2-proxy with the settings of every earlier
# DPU proxy of measurement/ (mesh-bench/dpumesh/dpu-jet2/build.sh: release, default features doca, RUSTFLAGS
# tokio_unstable + target-cpu=native, thin LTO, 16 codegen units), copied to target/release/linkerd2-proxy.nodpa.
# One binary serves every configuration of the set (DMESH_ARM_DMA / DMESH_HOST_FWD select the path at run time).
set -eux
export CARGO_NET_OFFLINE=true
D=$HOME/DPUMesh-nodpa
cd "$D/src/transport"
[ -d build ] || meson setup build
ninja -C build
cd "$D/linkerd2-proxy"
export PATH=$HOME/.cargo/bin:$PATH RUSTFLAGS="--cfg tokio_unstable -C target-cpu=native"
nice -n 19 cargo rustc -j 8 -p linkerd2-proxy --release --bin linkerd2-proxy -- \
    -C lto=thin -C codegen-units=16 \
    -C link-arg=-L/opt/mellanox/doca/lib/aarch64-linux-gnu -C link-arg=-L/opt/mellanox/flexio/lib \
    -C link-arg=-ldoca_common -C link-arg=-ldoca_dpa -C link-arg=-lflexio
cp target/release/linkerd2-proxy target/release/linkerd2-proxy.nodpa
md5sum target/release/linkerd2-proxy.nodpa
# the mock control plane (the transport A/B of the PR fix uses it)
nice -n 19 cargo build -j 8 --release -p linkerd-app-integration --bin mock-identity --bin mock-destination --bin mock-policy
