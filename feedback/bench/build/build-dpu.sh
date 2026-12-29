#!/bin/bash
# On the host. Copies a checkout to the DPU and builds there what the benchmarks run.
#
#   build-dpu.sh              the build to measure with, as deploy/scripts/build-proxy.sh: fat LTO, one codegen unit
#   build-dpu.sh thin         thin LTO, 16 codegen units, as cargo --release alone builds it
#   build-dpu.sh linkerd      unmodified Linkerd (release/v2.366.0) as Linkerd builds its releases
#
# TREE, PROXY   another checkout of DPUMesh, and its linkerd2-proxy if that is somewhere else
# DPU_DIR       where it goes on the DPU, under the home; dpumesh-linkerd for linkerd
# PARTS         some of: crates transport proxy mocks dma. crates fetches the proxy's dependencies
#               through the host, since the DPU has no internet; once per PROXY is enough
# JOBS          16
set -euo pipefail
[ "${1:-}" != linkerd ] || DPU_DIR=${DPU_DIR:-dpumesh-linkerd}
source "$(dirname "$0")/../common/rig.sh"
parts="crates transport proxy mocks dma" flags='--cfg tokio_unstable -C target-cpu=native'
case ${1:-fat} in
    fat) lto=fat units=1 ;;
    thin) lto=thin units=16 ;;
    linkerd) lto=fat units= parts="crates proxy" flags='--cfg tokio_unstable -A deprecated' ;;
    *) echo "usage: $0 [fat|thin|linkerd]" >&2; exit 2 ;;
esac
parts=${PARTS:-$parts}
TREE=$(cd "${TREE:-$ROOT}" && pwd)
version=
if [ "${1:-}" = linkerd ] && [ -z "${PROXY:-}" ]; then
    tag=release/v2.366.0 fork=$ROOT/linkerd2-proxy PROXY=$ROOT/build/linkerd-v2.366.0
    git -C "$fork" rev-parse -q --verify "refs/tags/$tag" >/dev/null ||
        git -C "$fork" fetch https://github.com/linkerd/linkerd2-proxy "refs/tags/$tag:refs/tags/$tag"
    mkdir -p "$PROXY"
    git -C "$fork" archive "$tag" | tar -C "$PROXY" -xf -
    version=$(git -C "$fork" rev-parse --short=8 "$tag^{commit}")
fi
PROXY=$(cd "${PROXY:-$TREE/linkerd2-proxy}" && pwd)

ssh "$DPU" "mkdir -p $DPU_DIR/build-info $DPU_DIR/bench"
if [ "${1:-fat}" != linkerd ]; then
    (cd "$TREE" && rsync -aR --delete --exclude=build/ --exclude=__pycache__/ --exclude=bench/grpc/dpu/run \
        $(ls -d src bench apps/dma_bench deploy control 2>/dev/null) "$DPU:$DPU_DIR/")
    rsync -a "$ROOT/bench/proxy-env.sh" "$DPU:$DPU_DIR/bench/" # what dpu.sh starts the proxy with
fi
rsync -a --delete --exclude=.git --exclude=target/ "$PROXY/" "$DPU:$DPU_DIR/linkerd2-proxy/"
source="$(git -C "$TREE" rev-parse --short HEAD) proxy ${version:-$(git -C "$PROXY" rev-parse --short=8 HEAD)}"

tunnel=
[[ " $parts " != *" crates "* ]] || tunnel="-R 127.0.0.1:18080" # a SOCKS proxy on the DPU that leaves from here

ssh $tunnel "$DPU" "cd $DPU_DIR && lto=$lto units=$units jobs=${JOBS:-16} source='$source' parts='$parts' RUSTFLAGS='$flags' \
    bash -s" <<'REMOTE'
set -euo pipefail
root=$PWD info=$PWD/build-info
# DPDK, for the crypto owner of the node-to-node path; a login shell has it already.
export PKG_CONFIG_PATH=${PKG_CONFIG_PATH:-}:/opt/mellanox/dpdk/lib/aarch64-linux-gnu/pkgconfig
export PATH=$HOME/.cargo/bin:$PATH RUSTFLAGS
export CARGO_INCREMENTAL=0 JEMALLOC_SYS_WITH_LG_PAGE=16
export CARGO_PROFILE_RELEASE_LTO=$lto
[ -z "$units" ] || export CARGO_PROFILE_RELEASE_CODEGEN_UNITS=$units

meson_build() { # <source directory> [options]: -O3 even where a build directory of -O2 exists
    local dir=$1; shift
    if [ -f "$dir/build/build.ninja" ]; then meson configure "$dir/build" -Dbuildtype=release "$@"
    else meson setup "$dir/build" "$dir" --buildtype=release "$@"; fi
    ninja -C "$dir/build" -j "$jobs"
}

for part in $parts; do
    echo "== $part"
    cargo=(cargo)
    [ ! -s cargo.toml ] || cargo+=(--config "$root/cargo.toml" --config net.offline=true)
    case $part in
    crates) # from outside the home, and with a home of its own: ~/.cargo may name other vendored crates
        (cd /var/tmp && CARGO_HOME=$HOME/.cargo-fetch cargo --config 'http.proxy="socks5h://127.0.0.1:18080"' vendor --locked \
            --versioned-dirs --manifest-path "$root/linkerd2-proxy/Cargo.toml" "$root/vendor") >"$info/cargo.toml" 2>"$info/crates.log" ||
            { tail "$info/crates.log"; exit 1; }
        mv "$info/cargo.toml" cargo.toml ;;
    transport) meson_build src/transport ;;
    dma) if [ -d bench/dma ]; then meson_build bench/dma -Dside=dpu; else meson_build apps/dma_bench; fi ;; # older branches
    proxy) # apart from the mocks: one cargo command for both would give the proxy their features too
        (cd linkerd2-proxy && "${cargo[@]}" build -v --locked --release -j "$jobs" -p linkerd2-proxy) >"$info/proxy.log" 2>&1 ||
            { grep -vE '^ +(Fresh|Dirty|Running|Compiling)' "$info/proxy.log" | tail -30; exit 1; } ;;
    mocks) # not on the measured path: no LTO, which takes minutes per program
        (cd linkerd2-proxy && CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 "${cargo[@]}" build \
            --locked --release -j "$jobs" -p linkerd-app-integration --bin mock-identity --bin mock-destination --bin mock-policy) ;;
    esac
done
[[ " $parts " == *" proxy "* ]] || exit 0

# What the compiler was really given for the proxy itself; if cargo had nothing to do, the record stays.
if flags=$(grep -E 'Running .*--crate-name linkerd2_proxy .*--crate-type bin' "$info/proxy.log"); then
    {
        echo "source $source"
        echo "built $(date -Is) $(rustc --version)"
        echo "proxy flags: $(grep -oE -- "-C (lto|codegen-units|opt-level|target-cpu|debuginfo)(=[a-z0-9]+)?|--cfg tokio_unstable" <<<"$flags" | sort -u | paste -sd' ')"
        [ ! -d src/transport/build ] || echo "transport: $(meson introspect src/transport/build --buildoptions | python3 -c 'import json,sys; print(" ".join(o["name"]+"="+str(o["value"]) for o in json.load(sys.stdin) if o["name"] in ("buildtype","optimization")))')"
        echo "proxy md5 $(md5sum < linkerd2-proxy/target/release/linkerd2-proxy | cut -c1-12)"
    } >"$info/BUILD"
fi
cat "$info/BUILD"
grep -qE -- "-C lto(=$lto| )" "$info/BUILD" && { [ -z "$units" ] || grep -q -- "-C codegen-units=$units" "$info/BUILD"; } ||
    { echo "the proxy on the DPU is not the build that was asked for" >&2; exit 1; }
REMOTE
