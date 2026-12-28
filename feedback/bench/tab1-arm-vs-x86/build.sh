#!/bin/bash
# On the host. Builds the four programs of Table 1 for x86 here and for Arm on the DPU, into build/tab1.
# Needs Rust 1.78 and Go 1.26 or newer in PATH.
set -euo pipefail
source "$(dirname "$0")/../common/rig.sh"
here=$BENCH/tab1-arm-vs-x86 out=$ROOT/build/tab1
hpack=$ROOT/legacy/hpack-h2-bench                          # HPACK and in-memory HTTP/2
release=edge-26.8.4                                        # the Linkerd release of the L7 proxy
mkdir -p "$out/x86" "$out/arm"

for arch in amd64:x86 arm64:arm; do
    (cd "$here/programs/echo-load" && CGO_ENABLED=0 GOARCH=${arch%:*} go build -o "$out/${arch#*:}/echo-load" .)
    digest=$(docker manifest inspect "cr.l5d.io/linkerd/proxy:$release" | python3 -c 'import json, sys
print(next(m["digest"] for m in json.load(sys.stdin)["manifests"] if m["platform"]["architecture"] == sys.argv[1]))' "${arch%:*}")
    container=$(docker create --platform "linux/${arch%:*}" "cr.l5d.io/linkerd/proxy@$digest")
    docker cp -q "$container:/usr/lib/linkerd/linkerd2-proxy" "$out/${arch#*:}/"
    docker rm "$container" >/dev/null
done

compile='gcc -O3 -o "$out/prefix-match" "$programs/prefix-match.c"
cd /var/tmp && cargo $fetch build -q --release --locked --manifest-path "$hpack/Cargo.toml" --target-dir "$out/hpack"
cp "$out/hpack/release/hpack-h2-bench" "$out/hpack/release/hyper_bench" "$out/"'
out=$out/x86 programs=$here/programs hpack=$hpack fetch= bash -euc "$compile"
(cd "$ROOT/linkerd2-proxy" && RUSTFLAGS='--cfg tokio_unstable' CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 \
    cargo build -q --release --locked --target-dir "$ROOT/build/mocks" -p linkerd-app-integration \
    --bin mock-identity --bin mock-destination --bin mock-policy)
cp "$ROOT"/build/mocks/release/mock-{identity,destination,policy} "$out/x86/"

# The DPU has no internet: its cargo fetches through a SOCKS proxy that leaves from here.
ssh "$DPU" mkdir -p "$DPU_DIR/tab1/out"
rsync -a --exclude=target/ "$here/programs" "$hpack" "$DPU:$DPU_DIR/tab1/"
ssh -R 127.0.0.1:18081 "$DPU" "cd $DPU_DIR/tab1 && out=\$PWD/out programs=\$PWD/programs hpack=\$PWD/hpack-h2-bench CARGO_HOME=\$HOME/.cargo-fetch PATH=\$HOME/.cargo/bin:\$PATH \
    fetch='--config http.proxy=\"socks5h://127.0.0.1:18081\"' bash -euc '$compile'"
rsync -a "$out/arm/" "$DPU:$DPU_DIR/tab1/out/"
ssh "$DPU" "cd $DPU_DIR/tab1/out && ln -sf ../../linkerd2-proxy/target/release/mock-{identity,destination,policy} ." # of build-dpu.sh
