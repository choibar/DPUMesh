#!/bin/bash
# nodpainter-mock-inter-few.sh (user 2026-12-08 19:1x): inter (client jet1, server jet2) with each DPU's mock control plane
# (RPC1_CP=mock), busy-poll on (Mbp, Bbp, A, Rbp), fat-LTO DPU proxies, one connection, k8s pods; a few loads only, as the
# paper's p50 curves (user: evenly spaced as the paper's figure: 500, then every 2,000), each run up to its curve's end.
N=$(cd "$(dirname "$0")" && pwd)
R=/home/jukebox/microservices-demo/mesh-bench/results
D=20261208
RATES=500,$(seq -s, 2000 2000 24000)
export RPC1_CONNS=1 RPC1_CP=mock
P_OUT=$R/nodpainter-mock-few-$D-noc6 RPC1_RATES=0 RUNS="m-1:Mbp:$RATES b-1:Bbp:$RATES a-1:A:$RATES r-1:Rbp:$RATES" bash "$N/inter-chain-fine.sh"
echo "nodpainter-mock-inter-few done"
