#!/bin/bash
# mock-intra-fine250.sh CHAIN_PID (user 2026-12-08 17:3x: the limits closer than 500): waits for the intra mock sweep chain
# (nodpainter-mock-intra.sh's) to end, then measures each configuration's limit at 250 steps: the sweep's last valid L
# -> L-750, L-500, L-250, L+250, L+500, L+750 (with the sweep's L-1000, L, L+1000 the knee is at 250 spacing).
N=$(cd "$(dirname "$0")" && pwd)
R=/home/jukebox/microservices-demo/mesh-bench/results
D=20261208
CH=${1:?chain pid}
export NODPA_CONNS=1 NODPA_CP=mock
eval "$(sed -n '/^limit250() {/,/^}/p' "$N/nodpainter-mock-inter.sh")"
while kill -0 "$CH" 2>/dev/null; do sleep 10; done
SW=$R/nodpa-intra1-mock-$D-noc6
runs=""
for rc in m:Mbp b:Bbp a:A; do
    IFS=: read -r b m <<< "$rc"
    l=$(limit250 D3-l7 "$SW/$b-1/run.log")
    echo "intra $m: limit points ${l:-none}"
    [ -n "$l" ] && runs="$runs $b-f:$m:$l"
done
[ -n "$runs" ] && P_OUT=$R/nodpa-intra1-mock-fine-$D-noc6 RUNS="${runs# }" bash "$N/intra1/chain-nodpa-fat.sh"
echo "mock-intra-fine250 done"
