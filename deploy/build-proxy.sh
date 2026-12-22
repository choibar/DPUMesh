#!/bin/bash
# On the DPU: builds the transport and linkerd2-proxy of this checkout. Installs
# and starts nothing.
set -euo pipefail
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
jobs=${BUILD_JOBS:-2}

# The crypto owner is built only where DPDK is found; a login shell has this path already.
export PKG_CONFIG_PATH="${PKG_CONFIG_PATH:-}:/opt/mellanox/dpdk/lib/aarch64-linux-gnu/pkgconfig"
transport="$root/src/transport"
[ -f "$transport/build/build.ninja" ] ||
    meson setup "$transport/build" "$transport" --buildtype=release
ninja -C "$transport/build" -j "$jobs"

export PATH="$HOME/.cargo/bin:$PATH"
export RUSTFLAGS='--cfg tokio_unstable -C target-cpu=native'
export CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_LTO=thin CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
export JEMALLOC_SYS_WITH_LG_PAGE=16
cd "$root/linkerd2-proxy"
cargo +1.90.0 build --locked --release -j "$jobs" -p linkerd2-proxy
