#!/bin/bash
# build-dpu.sh (tcprtt-20261208): on jet2's DPU, in ~/tcprtt (push.sh): the transport archives, then linkerd2-proxy with
# the perf profile (fat LTO, one codegen unit, debug 1; default features (doca); RUSTFLAGS tokio_unstable +
# target-cpu=native) = the settings of measurement/no-dpa's and desc-event's DPU proxies (user 12-08: fat, codegen-units 1),
# copied to ~/tcprtt/linkerd2-proxy.tcprtt-fat. One binary for both configurations: DMESH_TCP_LISTEN selects the TCP
# entrance (no DOCA device) at run time; without it the proxy serves DMA as main does.
# TARGET: the cargo target dir (the DPU's disk has ~2 GB free; the build goes to tmpfs).
set -eux
export CARGO_NET_OFFLINE=true
D=$HOME/tcprtt
TARGET=${TARGET:?cargo target dir}
cd "$D/src/transport"
export PKG_CONFIG_PATH=/opt/mellanox/dpdk/lib/aarch64-linux-gnu/pkgconfig:${PKG_CONFIG_PATH:-}
[ -d build ] || meson setup build
meson setup --reconfigure build > /dev/null
ninja -C build
cd "$D/linkerd2-proxy"
export PATH=$HOME/.cargo/bin:$PATH RUSTFLAGS="--cfg tokio_unstable -C target-cpu=native"
nice -n 19 cargo rustc -j 8 -p linkerd2-proxy --profile perf --bin linkerd2-proxy --target-dir "$TARGET" -- \
    -C link-arg=-L/opt/mellanox/doca/lib/aarch64-linux-gnu -C link-arg=-L/opt/mellanox/flexio/lib \
    -C link-arg=-ldoca_common -C link-arg=-ldoca_dpa -C link-arg=-lflexio
cp "$TARGET/perf/linkerd2-proxy" "$D/linkerd2-proxy.tcprtt-fat"
md5sum "$D/linkerd2-proxy.tcprtt-fat"
