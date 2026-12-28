#!/bin/bash
# On the host: the Go services of the two applications with this checkout's gRPC adapter. Go 1.26 or newer has to be in PATH.
#
#   build-apps.sh [hr] [ob]      both by default, into build/apps/<hr|ob>/
#
# hr   Hotel Reservation (HR_ROOT, github.com/choibar/DeathStarBench), patched by patch_hotel.py of measurement/dsb-patch
#      and hr-geo-lock.patch: the image, which goes into this node's containerd, and the services with the adapter
# ob   Online Boutique (OB_ROOT, branch with the tag dpumesh). Its services in other languages come from its own
#      dpumesh/setup.sh; they load the adapters of build/grpc and the host library when they start
set -euo pipefail
source "$(dirname "$0")/../common/rig.sh"
adapter=$ROOT/integrations/grpc/go hr_commit=0c51ca2ae917518222b470503d8492a22d6f0dcd
export CGO_ENABLED=1 CGO_LDFLAGS="-L$ROOT/build/lib"

build_hr() {
    local scripts=$ROOT/measurement work=$ROOT/build/apps/hr-build
    local source=$work/.build-hotel/src # where build_dpumesh.sh looks for it
    rm -rf "$work"
    mkdir -p "$source" "$work/home/toolchains"
    git -C "$HR_ROOT" archive "$hr_commit:hotelReservation" | tar -x -C "$source"
    python3 "$scripts/dsb-patch/scripts/dsb-choibar/patch_hotel.py" "$source"
    patch -s -d "$source" -p1 <"$BENCH/build/hr-geo-lock.patch"
    echo "commit $hr_commit" >"$work/.build-hotel/BUILD"
    docker build -q -t "$HR_IMAGE" "$source"
    docker save "$HR_IMAGE" | as_root host "ctr -n k8s.io images import -"
    # The services as programs of the host. This script takes Go from a file under HOME.
    echo "export GOROOT=$(go env GOROOT)" >"$work/home/toolchains/env.sh"
    env HOME="$work/home" GOPATH="$(go env GOPATH)" GOMODCACHE="$(go env GOMODCACHE)" GOCACHE="$(go env GOCACHE)" \
        DSB="$work" DPUMESH_GO="$adapter" bash "$scripts/dpumesh/scripts/build_dpumesh.sh" >"$work/log" 2>&1 || { tail "$work/log" >&2; exit 1; }
    rm -rf "$ROOT/build/apps/hr"
    mv "$work/.build-hotel-dpumesh/bin" "$ROOT/build/apps/hr"
}
build_ob() {
    local service out=$ROOT/build/apps/ob
    mkdir -p "$out"
    {
        printf 'go %s\nuse (\n' "$(go env GOVERSION | sed 's/^go//')"
        for service in frontend checkoutservice productcatalogservice shippingservice; do echo "$OB_ROOT/src/$service"; done
        printf '%s\n)\n' "$adapter"
    } >"$out/go.work"
    for service in frontend checkoutservice productcatalogservice shippingservice; do
        (cd "$OB_ROOT/src/$service" && GOWORK=$out/go.work go build -a -tags dpumesh -o "$out/$service" .)
    done
}
[ $# -gt 0 ] || set -- hr ob
mkdir -p "$ROOT/build/apps"
for app in "$@"; do
    "build_$app"
    md5sum $(find "$ROOT/build/apps/$app" -type f -perm -u+x)
done
