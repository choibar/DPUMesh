#!/bin/bash
# On the host: the host library, the Go programs of the benchmarks, bench/dma.
# Go 1.26 or newer has to be in PATH.
#
# PARTS   some of: library go dma
# TREE    another checkout of DPUMesh, for the cases of older branches: its library, rpc-size and DMA bench,
#         in the places that checkout has for them
set -euo pipefail
source "$(dirname "$0")/../common/rig.sh"
if [ -n "${TREE:-}" ]; then
    cd "$TREE"
    make lib
    (cd integrations/grpc/go && go build -a -o bin/ ./cmd/rpc-size)
    if [ -f apps/dma_bench/build/build.ninja ]; then meson configure apps/dma_bench/build -Dbuildtype=release
    else meson setup apps/dma_bench/build apps/dma_bench --buildtype=release; fi
    ninja -C apps/dma_bench/build
    exec md5sum build/lib/libdpumesh.so.6 integrations/grpc/go/bin/rpc-size apps/dma_bench/build/dpumesh_host
fi
cd "$ROOT"
for part in ${PARTS:-library go dma}; do
    echo "== $part"
    case $part in
    library) make lib ;; # -O2 -fno-plt -fno-semantic-interposition: the Makefile's own
    go) # -a: Go does not see that the C library behind cgo changed
        mkdir -p build/bin
        (cd integrations/grpc/go && go build -a -o "$ROOT/build/bin/" ./cmd/rpc-size ./cmd/channel-bench)
        (cd feedback/bench/common/header-load && go build -o "$ROOT/build/bin/" .) ;;
    dma)
        if [ -f bench/dma/build/build.ninja ]; then meson configure bench/dma/build -Dbuildtype=release
        else meson setup bench/dma/build bench/dma --buildtype=release -Dside=host; fi
        ninja -C bench/dma/build ;;
    esac
done
md5sum build/lib/libdpumesh.so.6 build/bin/{rpc-size,channel-bench,header-load} bench/dma/build/host/dpumesh_host
