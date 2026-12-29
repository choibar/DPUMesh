#!/bin/bash
# dparead-next.sh: dparead-20261206 after dparead-main.sh. 1. the tree with DMESH_EC_CURSOR (b85208a) to the DPU and its
# build (the binaries it replaces stay under their md5); 2. experiment 3 (run_dma.sh VARS="T C": the reverse DPA thread's
# cached host cursor against reading it before every batch, the same N, windows and repeats as experiment 1) into
# results/dparead-cursor-20261206; 3. experiment 4 (the gRPC microbench with 16 and 32 connections, T and E, one sweep
# each in the order T16 E16 E32 T32) into results/dparead-conns-20261206-noc6. A sweep that ended before its max goes on
# from its next rate (<run>x<k>). The runtime password files go at the end.
N=/home/jukebox/microservices-demo/mesh-bench/dparead-20261206
R=/home/jukebox/microservices-demo/mesh-bench/results
O=/tmp/claude-1002/-home-jukebox-DPUMesh/799c8832-8d88-474e-9767-4e97d2888ac2/tasks/b6sxjhyw5.output
PW=/tmp/claude-1002/s/652902970745/scratchpad/dparead-pw
log() { echo "[$(date +%H:%M:%S)] $*"; }
trap 'rm -f $N/helpers/.pw $PW; log "password files removed"' EXIT
until grep -q "dparead-main end\|password file removed" $O 2>/dev/null; do sleep 30; done
log "dparead-main: $(tail -2 $O | tr '\n' ' ')"
(umask 077; cp $PW $N/helpers/.pw)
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
free
log "push and build: $(bash $N/push.sh 2>&1 | tail -1)"
ssh -o BatchMode=yes jukebox@192.168.100.2 'bash ~/DPUMesh-nodpa/build.sh > ~/DPUMesh-nodpa/build-dparead-cursor.log 2>&1; echo "rc=$?"; grep -E "^[0-9a-f]{32}  " ~/DPUMesh-nodpa/build-dparead-cursor.log' > $R/dparead-build-cursor.out 2>&1
log "build: $(tr '\n' ' ' < $R/dparead-build-cursor.out)"
grep -q "rc=0" $R/dparead-build-cursor.out || { log "build failed, stop"; exit 1; }
log "experiment 3 -> $R/dparead-cursor-20261206"
VARS="T C" bash $N/run_dma.sh $R/dparead-cursor-20261206 > $R/dparead-cursor-20261206.out 2>&1
log "experiment 3 end: $(tail -1 $R/dparead-cursor-20261206.out)"
ALL=$(seq -s, 500 500 18000)
M=$R/dparead-conns-20261206-noc6
mkdir -p $M
for s in t16-1:T16 e16-1:E16 e32-1:E32 t32-1:T32; do
    d=${s%:*}; chain $M $d ${s#*:} $ALL
    measure $M ${d%-*} ${d##*-} ${s#*:} $ALL
done
log "dparead-next end"
