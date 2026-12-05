#!/bin/bash
# build.sh: the hotelReservation image the pods run, from the choibar DeathStarBench fork (youngmin's
# hotelres-bench-patches, master $COMMIT) with patch_hotel.py (B3 tracing, off unless HR_TRACE_B3=1) applied to a copy.
#   ~/DeathStarBench-choibar                    the fork checkout (untouched)
#   ~/DeathStarBench-choibar/.build-hotel/src   the patched copy of hotelReservation/
#   image $IMAGE                                built with the fork's own Dockerfile (docker), imported into jet2's
#                                               containerd (k8s.io) so the pods find it (imagePullPolicy IfNotPresent)
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
DSB=${DSB:-$HOME/DeathStarBench-choibar}
COMMIT=0c51ca2ae917518222b470503d8492a22d6f0dcd
IMAGE=${HR_IMAGE:-docker.io/library/hotel-reservation:choibar-0c51ca2}
SUDO=${SUDO:-${HELPERS:?HELPERS (sudo2)}/sudo2}
B=$DSB/.build-hotel

[ "$(git -C "$DSB" rev-parse HEAD)" = "$COMMIT" ] || { echo "$DSB is not at $COMMIT"; exit 1; }
[ -z "$(git -C "$DSB" status --porcelain -- hotelReservation)" ] || { echo "$DSB/hotelReservation has local changes"; exit 1; }
rm -rf "$B/src"
mkdir -p "$B/src"
cp -a "$DSB/hotelReservation/." "$B/src/"
python3 "$HERE/patch_hotel.py" "$B/src"
docker build -q -t "$IMAGE" "$B/src"
docker save "$IMAGE" | "$SUDO" ctr -n k8s.io images import -
{ echo "commit $COMMIT"; echo "image $IMAGE $(docker image inspect -f '{{.Id}}' "$IMAGE")";
  md5sum "$HERE/patch_hotel.py" "$HERE"/hotel-src/*.go; } | tee "$B/BUILD"
