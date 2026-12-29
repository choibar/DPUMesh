#!/bin/bash
# build-dpu.sh (descev-20261208): on jet2's DPU, in ~/descev (pushed by push.sh: the test/desc-event tree, its
# linkerd2-proxy 385aa3d6 copied from ~/DPUMesh-nodpa): the transport archives, then linkerd2-proxy with the settings of
# the measurement/no-dpa DPU proxy (linkerd2-proxy.nodpainter-fat = the perf profile: fat LTO, one codegen unit, debug 1;
# default features (doca); RUSTFLAGS tokio_unstable + target-cpu=native), copied to ~/descev/linkerd2-proxy.descev-fat.
# One binary for both modes: DMESH_DESC_EVENT selects the path at run time.
# TARGET: the cargo target dir (the DPU's disk has ~3 GB free; the build goes where TARGET says).
set -eux
export CARGO_NET_OFFLINE=true
D=$HOME/descev
TARGET=${TARGET:?cargo target dir}
cd "$D/src/transport"
export PKG_CONFIG_PATH=/opt/mellanox/dpdk/lib/aarch64-linux-gnu/pkgconfig:${PKG_CONFIG_PATH:-}
[ -d build ] || meson setup build
meson setup --reconfigure build > /dev/null
ninja -C build
cd "$D/linkerd2-proxy"
# build-inter.sh's command (the thin binaries) with the perf profile in place of --release and its -C lto / codegen-units
export PATH=$HOME/.cargo/bin:$PATH RUSTFLAGS="--cfg tokio_unstable -C target-cpu=native"
nice -n 19 cargo rustc -j 8 -p linkerd2-proxy --profile perf --bin linkerd2-proxy --target-dir "$TARGET" -- \
    -C link-arg=-L/opt/mellanox/doca/lib/aarch64-linux-gnu -C link-arg=-L/opt/mellanox/flexio/lib \
    -C link-arg=-ldoca_common -C link-arg=-ldoca_dpa -C link-arg=-lflexio
cp "$TARGET/perf/linkerd2-proxy" "$D/linkerd2-proxy.descev-fat"
md5sum "$D/linkerd2-proxy.descev-fat"
