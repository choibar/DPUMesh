#!/bin/bash
# nodpainter-mock-intra.sh (user 2026-12-08 17:0x): intra with the mock control plane as youngmin's repro-23k (CP=mock,
# MOCK_POLICY_ECHO_TARGET=1, the proxy in the DPU's root namespace), the rest as our runs: k8s pods, fat-LTO DPU proxy,
# one connection, busy-poll on (Mbp, Bbp, A), one rate sweep (500, then 1,000..40,000 by 1,000), then each limit at
# 500 steps (the sweep's last valid L -> L-500, L+500). No repeats, no instruction pass.
N=$(cd "$(dirname "$0")" && pwd)
R=/home/jukebox/microservices-demo/mesh-bench/results
D=20261208
RATES=500,$(seq -s, 1000 1000 40000)
export NODPA_CONNS=1 NODPA_CP=mock
eval "$(sed -n '/^limit() {/,/^}/p' "$N/nodpainter-fat.sh")"
SW=$R/nodpa-intra1-mock-$D-noc6
P_OUT=$SW NODPA_RATES=$RATES RUNS="m-1:Mbp b-1:Bbp a-1:A" bash "$N/intra1/chain-nodpa-fat.sh"
runs=""
for rc in m:Mbp b:Bbp a:A; do
    IFS=: read -r b m <<< "$rc"
    l=$(limit D3-l7 "$SW/$b-1/run.log")
    echo "intra $m: limit points ${l:-none}"
    [ -n "$l" ] && runs="$runs $b-f:$m:$l"
done
[ -n "$runs" ] && P_OUT=$R/nodpa-intra1-mock-fine-$D-noc6 RUNS="${runs# }" bash "$N/intra1/chain-nodpa-fat.sh"
echo "nodpainter-mock-intra done"
