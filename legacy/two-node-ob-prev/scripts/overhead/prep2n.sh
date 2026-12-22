#!/bin/bash
# prep2n.sh check | sync: NODE_B must be able to run the same application processes as NODE_A.
# A pod chroots into its node's root and runs the service from the node's disk (k8sob/gen.py, dsb/mk.py), so a pod
# placed on NODE_B runs NODE_B's copy of the build. The trees below must therefore be the same on both nodes, at
# the same paths (APP=ob, default):
#   /home/jukebox/opt                              env.sh and the runtimes it names
#   /home/jukebox/microservices-demo/src           the services' working directories (Node, Python, Java output)
#   /home/jukebox/microservices-demo/dpumesh/.build   Go and .NET binaries, toolchains, Python venvs
#   (the four Go services are swapped per run on both nodes by run_2n.sh, from GO_BIN)
# APP=dsb:
#   /home/jukebox/DeathStarBench/.build-hotel      the hotelReservation service binaries (dsb/build.sh)
#   (memcached and MongoDB run their images, which each node pulls)
#
#   check   prints, per node, each tree's file count, size and a digest of its file names and sizes, the service
#           binaries' md5, the uid of jukebox and the load generators; then the lines that differ. Reads only.
#           Exit 1 when a line other than the load generators' differs.
#   sync    copies the trees from NODE_A to NODE_B (tar over ssh; files are added or replaced, nothing on NODE_B
#           is deleted). Only with YES=1.
# HELPERS: j1 (lib2n.sh).
set -euo pipefail
OV=$(cd "$(dirname "$0")" && pwd)
. "$OV/lib2n.sh"
APP=${APP:-ob}
case $APP in
ob)  TREES="opt microservices-demo/src microservices-demo/dpumesh/.build"
     # the Go services load libdpumesh.so.6 from their RUNPATH (DPUMesh/build/lib), outside the trees
     BINS="microservices-demo/dpumesh/.build/bin/frontend microservices-demo/dpumesh/.build/bin/checkoutservice microservices-demo/dpumesh/.build/bin/productcatalogservice microservices-demo/dpumesh/.build/bin/shippingservice DPUMesh/build/lib/libdpumesh.so.6" ;;
dsb) TREES="DeathStarBench/.build-hotel"
     BINS=$(cd /home/jukebox && ls DeathStarBench/.build-hotel/bin/* | tr '\n' ' ') ;;
*) echo "APP=$APP (ob or dsb)" >&2; exit 2 ;;
esac
SIG='cd /home/jukebox
for t in '"$TREES"'; do
    echo "$t: $(find $t -type f -not -path "*/__pycache__/*" 2>/dev/null | wc -l) files, $(du -sm $t 2>/dev/null | cut -f1) MB, names+sizes $(find $t -type f -not -path "*/__pycache__/*" -printf "%P %s\n" 2>/dev/null | LC_ALL=C sort | md5sum | cut -c1-12)"
done
for b in '"$BINS"'; do
    echo "binary $b: $(md5sum < $b 2>/dev/null | cut -c1-12)"
done
echo "uid jukebox: $(id -u jukebox)"
echo "python3: $(python3 -V 2>&1)"
echo "loadgen k6: $(cd k6bin 2>/dev/null && ls k6 boutique.js latency1.js hotel.js hotel_latency1.js 2>&1 | tr "\n" " ")"
echo "loadgen wrk2: $(cd wrk2bin 2>/dev/null && md5sum wrk mixed-workload_type_1.lua 2>&1 | cut -c1-12,33- | tr "\n" " ")"'

case ${1:-check} in
check)
    a=$(bash -c "$SIG"); b=$("$NB" "$SIG")
    echo "== $NODE_A"; echo "$a"; echo "== $NODE_B"; echo "$b"
    echo "== lines that differ ($NODE_A <, $NODE_B >; the loadgen lines only matter on the load generator's node)"
    diff <(echo "$a") <(echo "$b") && echo "none"
    diff <(echo "$a" | grep -v '^loadgen') <(echo "$b" | grep -v '^loadgen') > /dev/null ;;
sync)
    [ "${YES:-}" = 1 ] || { echo "sync replaces files under /home/jukebox on $NODE_B ($TREES): run it with YES=1"; exit 1; }
    for t in $TREES; do
        echo "$t -> $NODE_B"
        tar -C /home/jukebox -cf - "$t" | "$NB" 'tar -C /home/jukebox -xf -'
    done
    bash "$0" check ;;
*) echo "prep2n.sh check | sync" >&2; exit 2 ;;
esac
