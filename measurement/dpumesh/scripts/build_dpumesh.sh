#!/bin/bash
# build_dpumesh.sh: the hotelReservation services on DPUMesh, host binaries for mk.py's dpumesh group.
#   source  build.sh's patched copy of the choibar fork (~/DeathStarBench-choibar/.build-hotel/src, patch_hotel.py applied)
#   out     ~/DeathStarBench-choibar/.build-hotel-dpumesh/{src,bin}
# The copy gets the DPUMesh Go adapter (DPUMESH_GO, dmeshgo/dmeshgrpc) as OB's Go services have it: the shared dialer adds
# dmeshgrpc.DialOptions() and every service's listener is dmeshgrpc.Listen; with DPUMESH_ENABLE=1 the gRPC calls go over
# DMA to the DPU proxy, otherwise over TCP as before. go.mod: the adapter by a replace, gRPC raised to the adapter's
# version (v1.71.0; the fork has v1.56.3), modules instead of the vendor directory. cgo against libdpumesh.so.6.
set -euo pipefail
DSB=${DSB:-$HOME/DeathStarBench-choibar}
SRC=$DSB/.build-hotel/src
OUT=$DSB/.build-hotel-dpumesh
DPUMESH_GO=${DPUMESH_GO:-$HOME/DPUMesh-allpr/integrations/grpc/go}
source "$HOME/toolchains/env.sh"
export PATH=$GOROOT/bin:$PATH
[ -f "$SRC/go.mod" ] || { echo "no $SRC (run build.sh first)"; exit 1; }
rm -rf "$OUT/src" "$OUT/bin"
mkdir -p "$OUT/src" "$OUT/bin"
cp -a "$SRC/." "$OUT/src/"
cd "$OUT/src"
rm -rf vendor
python3 - <<'EOF'
import glob, re
p = 'dialer/dialer.go'
s = open(p).read()
s = s.replace('\t"google.golang.org/grpc/keepalive"\n', '\t"google.golang.org/grpc/keepalive"\n\n\t"dmeshgo/dmeshgrpc"\n', 1)
old = '\tconn, err := grpc.Dial(name, dialopts...)\n'
assert s.count(old) == 1
s = s.replace(old, '\t// DPUMesh (DPUMESH_ENABLE=1): every connection over DMA to the DPU proxy\n'
                   '\tdialopts = append(dialopts, dmeshgrpc.DialOptions()...)\n' + old)
open(p, 'w').write(s)
n = 0
for p in sorted(glob.glob('services/*/server.go')):
    s = open(p).read()
    old = 'net.Listen("tcp", fmt.Sprintf(":%d", s.Port))'
    if old not in s:
        continue
    s = s.replace(old, 'dmeshgrpc.Listen(fmt.Sprintf(":%d", s.Port))')
    if not re.search(r'\bnet\.', s):
        s = re.sub(r'\n\t"net"\n', '\n', s, count=1)
    s = s.replace('import (\n', 'import (\n\t"dmeshgo/dmeshgrpc"\n', 1)
    open(p, 'w').write(s)
    n += 1
print('listeners patched:', n)
EOF
go mod edit -go=1.26 -require=dmeshgo@v0.0.0 -replace=dmeshgo=$DPUMESH_GO
go get google.golang.org/grpc@v1.71.0
go mod tidy
CGO_ENABLED=1 go build -o "$OUT/bin/" ./cmd/...
ls -la "$OUT/bin"
for b in "$OUT"/bin/*; do echo "$(basename "$b") $(readelf -d "$b" | grep -o 'RUNPATH.*' || echo no-runpath)"; done
{ echo "from $SRC ($(cat "$DSB/.build-hotel/BUILD" | head -1)); adapter $DPUMESH_GO ($(git -C "$DPUMESH_GO" log -1 --format=%h))"; md5sum "$OUT"/bin/*; } > "$OUT/BUILD"
