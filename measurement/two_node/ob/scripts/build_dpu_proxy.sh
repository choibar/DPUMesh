#!/usr/bin/env bash
set -euo pipefail

dpu_src=$(ssh root@jet2-dpu 'mktemp -d /home/jihoon/ob-current.XXXXXX')

rsync -a \
  --exclude='.git' --exclude='build/' --exclude='target/' \
  --exclude='bench-results/' --exclude='__pycache__/' \
  src include linkerd2-proxy "root@jet2-dpu:$dpu_src/"

ssh root@jet2-dpu bash -s -- "$dpu_src" <<'SH'
set -euo pipefail
cd "$1"

export PATH=/home/jukebox/.cargo/bin:$PATH
export CARGO_HOME=/home/jukebox/.cargo
export CARGO_INCREMENTAL=0
export RUSTFLAGS='--cfg tokio_unstable -C target-cpu=native'
export JEMALLOC_SYS_WITH_LG_PAGE=16
export PKG_CONFIG_PATH=/opt/mellanox/doca/lib/aarch64-linux-gnu/pkgconfig:/opt/mellanox/flexio/lib/pkgconfig:/opt/mellanox/dpdk/lib/aarch64-linux-gnu/pkgconfig

meson setup src/transport/build src/transport
ninja -C src/transport/build -j 8
cd linkerd2-proxy
cargo build --offline --locked --release -j 8 -p linkerd2-proxy --features doca
SH

printf "Build source on jet2-dpu: %s\n" "$dpu_src"
printf "Deploy with: %q %q\n" "$(dirname "${BASH_SOURCE[0]}")/copy_dpu_runtime.sh" "$dpu_src"
