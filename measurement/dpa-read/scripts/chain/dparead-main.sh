#!/bin/bash
# dparead-main.sh: dparead-20261206, after the DPU build. 1. experiment 1 (run_dma.sh: the DMA benchmark pair, T and E,
# N = 1, 4, 16, 32, windows 64 B and 4096 B, three repeats) into results/dparead-dma-20261206; 2. experiment 2 (the
# one-DPU-core gRPC microbench of measurement/no-dpa, T and E, two sweeps each in the order T E E T) into
# results/dparead-20261206-noc6, then the instruction pass (T, E) into results/dparead-inst-20261206-noc6. A sweep that
# ended before its max (the DPU proxy died, or rpc-size left no result, with the point before it under 50 ms p99) goes
# on from its next rate in <run>x<k> (a new proxy start; the same run). The runtime password file goes at the end.
N=/home/jukebox/microservices-demo/mesh-bench/dparead-20261206
R=/home/jukebox/microservices-demo/mesh-bench/results
log() { echo "[$(date +%H:%M:%S)] $*"; }
trap 'rm -f $N/helpers/.pw; log "password file removed"' EXIT
[ -s $N/helpers/.pw ] || { log "no password file"; exit 1; }
state() {   # state <results dir> <base> <run> <rate list>: "next <rates>" or "end <last valid> <first overload>"
    python3 - "$@" <<'PY'
import glob, json, os, re, sys
P, base, n, lst = sys.argv[1], sys.argv[2], sys.argv[3], [int(x) for x in sys.argv[4].split(',')]
dirs = [f'{P}/{base}-{n}'] + sorted(glob.glob(f'{P}/{base}x*-{n}'), key=lambda d: int(re.search(r'x(\d+)-', d).group(1)))
valid, over = set(), None
for d in dirs:
    log = open(f'{d}/run.log').read() if os.path.exists(f'{d}/run.log') else ''
    for r in sorted(int(os.path.basename(p)[1:]) for p in glob.glob(f'{d}/D3-l7/r*') if os.path.basename(p)[1:].isdigit()):
        p = f'{d}/D3-l7/r{r}/summary.json'
        crashed = f'died during or after r{r}' in log or f'r{r}: no result' in log
        if not os.path.exists(p):
            break
        s = json.load(open(p))
        if s['errors'] or s['achieved'] < 0.9 * r or s['p99_ms'] >= 1000:
            if not crashed:
                over = r if over is None else min(over, r)
            break
        valid.add(r)
last = max(valid) if valid else 0
if over is not None:
    print('end', max([v for v in valid if v < over] or [0]), over)
else:
    rest = [r for r in lst if r > last]
    print(('next ' + ','.join(map(str, rest))) if rest else f'end {last} 0')
PY
}
free() {
    while :; do
        o=$(timeout 30 ssh -o BatchMode=yes jukebox@192.168.100.2 'who | awk "{print \$1}" | grep -v jukebox | sort -u | tr "\n" " "; pgrep -f "[l]inkerd2-proxy|[d]pumesh_dpu|[d]mesh-router" | head -1')
        [ -z "$(echo $o | tr -d ' ')" ] && return
        log "DPU in use ($o), waiting"; sleep 120
    done
}
chain() {   # chain <results dir> <run dir> <mode> <rates> [inst]
    local P=$1 d=$2 m=$3 rates=$4 inst=${5:-}
    free; cp $N/chain-nodpa.sh $P/chain-nodpa.$d.sh
    log "$m: $d from $(echo $rates | cut -d, -f1)"
    ( cd $P && env ${inst:+DPU_INST=1} NODPA_RATES=$rates P_OUT=$P RUNS="$d:$m" bash $P/chain-nodpa.$d.sh > $P/chain-$d.out 2>&1 )
    log "$d end: $(tail -1 $P/chain-$d.out)"
}
measure() {   # measure <results dir> <base> <run> <mode> <rate list> [inst]: on until the list ends or the first overload
    local P=$1 base=$2 n=$3 m=$4 lst=$5 inst=${6:-} st k
    for t in $(seq 1 80); do
        st=$(state $P $base $n $lst)
        case $st in end*) log "$m $base-$n: $st"; return ;; esac
        k=$(( $(ls -d $P/${base}x*-$n 2>/dev/null | sed -E "s|.*/${base}x([0-9]+)-$n|\1|" | sort -n | tail -1) + 1 ))
        chain $P ${base}x$k-$n $m ${st#next } $inst
    done
    log "$m $base-$n: gave up after 80 continuations"
}
ALL=$(seq -s, 500 500 18000) INST=500,1000,2000,4000,8000,12000
free
log "experiment 1 -> $R/dparead-dma-20261206"
bash $N/run_dma.sh $R/dparead-dma-20261206 > $R/dparead-dma-20261206.out 2>&1
log "experiment 1 end: $(tail -1 $R/dparead-dma-20261206.out)"
M=$R/dparead-20261206-noc6 I=$R/dparead-inst-20261206-noc6
mkdir -p $M $I
for s in t-1:T e-1:E e-2:E t-2:T; do
    d=${s%:*}; chain $M $d ${s#*:} $ALL
    measure $M ${d%-*} ${d##*-} ${s#*:} $ALL
done
for s in t-i:T e-i:E; do
    d=${s%:*}; chain $I $d ${s#*:} $INST inst
    measure $I ${d%-*} ${d##*-} ${s#*:} $INST inst
done
log "dparead-main end"
