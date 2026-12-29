#!/bin/bash
# descev.sh <smoke|main> (descev-20261208, user 12-08 /goal): DPUMesh (DPA) as is (Mbp) against descriptor events (E) on
# the intra microbench of measurement/no-dpa (mock control plane, busy-poll, one connection, one DPU core), as
# nodpainter-mock-intra.sh + mock-intra-fine250.sh ran it: a rate sweep (500, then 1,000..40,000 by 1,000, the runner ends
# the curve at the first invalid point), then each configuration's limit at 250 steps (the sweep's last valid L ->
# L-750 .. L+750). main = two rounds in alternating order (round 1 Mbp then E, round 2 E then Mbp), each round's sweeps
# followed by its limit points. smoke = both modes at 500, 4,000, 10,000 calls/s.
N=$(cd "$(dirname "$0")" && pwd)
R=/home/jukebox/microservices-demo/mesh-bench/results
D=20261208
RATES=500,$(seq -s, 1000 1000 40000)
export NODPA_CONNS=1 NODPA_CP=mock
limit250() {
    local pre=$1; shift
    local end last
    end=$(cat "$@" 2>/dev/null | grep -oE 'r[0-9]+ ends the curve' | tail -1 | grep -oE '[0-9]+')
    [ -n "$end" ] || return 0
    last=$(cat "$@" 2>/dev/null | grep -oE "  $pre r[0-9]+:" | grep -oE 'r[0-9]+' | tr -d r | awk -v e="$end" '$1 < e' | sort -n | tail -1)
    [ -n "$last" ] && [ "$last" -gt 1000 ] && echo "$((last-750)),$((last-500)),$((last-250)),$((last+250)),$((last+500)),$((last+750))"
}
round() {   # round <n> <mode order>
    local n=$1 runs="" fine="" l
    shift
    for m in "$@"; do runs="$runs ${m,,}-$n:$m"; done
    P_OUT=$R/descev-intra-$D-noc6 NODPA_RATES=$RATES RUNS="${runs# }" bash "$N/chain-descev.sh"
    for m in "$@"; do
        l=$(limit250 D3-l7 "$R/descev-intra-$D-noc6/${m,,}-$n/run.log")
        echo "round $n $m: limit points ${l:-none}"
        [ -n "$l" ] && fine="$fine ${m,,}-f$n:$m:$l"
    done
    [ -n "$fine" ] && P_OUT=$R/descev-intra-fine-$D-noc6 RUNS="${fine# }" bash "$N/chain-descev.sh"
}
case ${1:?smoke or main} in
smoke) P_OUT=$R/descev-intra-smoke-$D-noc6 RUNS="mbp-s:Mbp:500,4000,10000 e-s:E:500,4000,10000" bash "$N/chain-descev.sh" ;;
main)  round 1 Mbp E; round 2 E Mbp ;;
# quick (user 12-08 20:5x: "2000RPS 간격으로 반복 없이 빠르게"): one sweep per mode, 500 then every 2,000 calls/s up to the
# curve's end, no limit points, no second round; E first, so a broken event path shows at its first point.
quick) P_OUT=$R/descev-intra-quick-$D-noc6 NODPA_RATES=500,$(seq -s, 2000 2000 40000) RUNS="e-1:E mbp-1:Mbp" \
           bash "$N/chain-descev.sh" ;;
*) echo "smoke, main or quick"; exit 1 ;;
esac
echo "descev $1 done"
