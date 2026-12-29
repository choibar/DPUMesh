#!/bin/bash
# build.sh (wake-20261207, from dparead-20261206's): on the DPU, in ~/DPUMesh-nodpa (the jet2 tree /home/jukebox/DPUMesh-wake at
# test/wake-pr = main 069f16b + PR feature/sf-and-policy-order + DPUMESH_WAKE_EACH / DMESH_WAKE_EACH, copied by push.sh): the transport archives, then linkerd2-proxy with the settings of every earlier
# DPU proxy of measurement/ (mesh-bench/dpumesh/dpu-jet2/build.sh: release, default features doca, RUSTFLAGS
# tokio_unstable + target-cpu=native, thin LTO, 16 codegen units), copied to target/release/linkerd2-proxy.nodpa.
# One binary serves every configuration of the set (DMESH_WAKE_EACH selects the worker's wake at run time).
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
# the no-dpa set's binary stays as linkerd2-proxy.nodpa-b93c1ca60f62; this set's goes under the name the run scripts use
[ -f target/release/linkerd2-proxy.nodpa-b93c1ca60f62 ] || cp target/release/linkerd2-proxy.nodpa target/release/linkerd2-proxy.nodpa-b93c1ca60f62
m=$(md5sum target/release/linkerd2-proxy.nodpa | cut -c1-12)   # the binary it replaces stays under its md5
[ -f target/release/linkerd2-proxy.nodpa-$m ] || cp target/release/linkerd2-proxy.nodpa target/release/linkerd2-proxy.nodpa-$m
cp target/release/linkerd2-proxy target/release/linkerd2-proxy.nodpa
md5sum target/release/linkerd2-proxy.nodpa*
# the DMA benchmark's DPU side (dpumesh_dpu) over the same archives
cd "$D/apps/dma_bench"
[ -d build ] || meson setup build
[ -f build/dpumesh_dpu ] && { m=$(md5sum build/dpumesh_dpu | cut -c1-12); [ -f build/dpumesh_dpu-$m ] || cp build/dpumesh_dpu build/dpumesh_dpu-$m; }
ninja -C build
md5sum build/dpumesh_dpu build/dpumesh_dpu-*
