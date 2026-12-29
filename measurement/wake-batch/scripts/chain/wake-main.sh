#!/bin/bash
# wake-main.sh (wake-20261207, from dparead-20261206's runner): after the DPU build, on the shared cluster (12-07 user).
# 1. smoke: W, WH, WD at 500, 4,000 and 10,000 calls/s into results/wake-smoke-20261207; every point must be valid.
# 2. the one-DPU-core gRPC microbench of measurement/no-dpa, W (DPUMesh), WH (both pods' library: one event per wake), WD
# (the DPU worker: one completion per wake), two sweeps each in the order W WH WD WD WH W, into results/wake-20261207-noc6;
# 3. the instruction pass (W, WH, WD) into results/wake-inst-20261207-noc6. Before every chain it waits until nobody else
# uses the hardware (free). A sweep that ended before its max (the DPU proxy died, or rpc-size left no result) goes on
# from its next rate in <run>x<k>. The runtime password file goes at the end.
N=/home/jukebox/microservices-demo/mesh-bench/wake-20261207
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
free() {   # wait until nobody else uses the hardware: on the DPU no other user's process over 5% CPU and no proxy or
           # benchmark of anyone; on jet2 no other user's process over 5% CPU and no pod outside kube-system, linkerd
           # and ours (12-07 user: run while nobody else uses the hardware)
    while :; do
        o=$(timeout 30 ssh -o BatchMode=yes jukebox@192.168.100.2 'ps -eo user,pcpu,comm --no-headers | awk "\$1!=\"jukebox\" && \$1!=\"root\" && \$2>5 {print \$1\":\"\$3}" | head -2 | tr "\n" " "; pgrep -fa "[l]inkerd2-proxy|[d]pumesh_dpu|[d]mesh-router" | head -1 | cut -c1-60')
        h=$(ps -eo user,pcpu,comm --no-headers | awk '$1!="jukebox" && $1!="root" && $1!="gdm" && $2>5 {print $1":"$3}' | head -2 | tr '\n' ' ')
        k=$(kubectl get pods -A -o wide --no-headers --field-selector spec.nodeName=jet2 2>/dev/null | awk '$1!="kube-system" && $1!="linkerd" && $1!~/^jukebox-/ {print $1"/"$2}' | head -2 | tr '\n' ' ')
        [ -z "$(echo $o $h $k | tr -d ' ')" ] && return
        log "hardware in use (dpu: $o | jet2: $h | jet2 pods: $k), waiting"; sleep 120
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
smoke_ok() {   # smoke_ok <dir>: every point valid (no failed call, >= 90% done, p99 < 1 s)
    python3 - "$1" <<'PY'
import glob, json, sys
bad = []
for p in sorted(glob.glob(f'{sys.argv[1]}/D3-l7/r*/summary.json')):
    s = json.load(open(p)); r = int(p.split('/')[-2][1:])
    if s['errors'] or s['achieved'] < 0.9 * r or s['p99_ms'] >= 1000: bad.append(r)
n = len(glob.glob(f'{sys.argv[1]}/D3-l7/r*/summary.json'))
print('ok' if n == 3 and not bad else f'bad: {n} points, invalid {bad}')
PY
}
S=$R/wake-smoke-20261207 M=$R/wake-20261207-noc6 I=$R/wake-inst-20261207-noc6
mkdir -p $S $M $I
# SKIP_SMOKE=1: the smoke already ran (12-07 11:40-11:47: W and WH valid at all three loads; WD valid at 500 and past
# its max at 4,000 with no failed call, which the all-valid rule above read as a failure)
[ "${SKIP_SMOKE:-0}" = 1 ] || for s in w:W wh:WH wd:WD; do
    d=${s%:*}; chain $S $d ${s#*:} 500,4000,10000
    r=$(smoke_ok $S/$d); log "smoke $d: $r"
    [ "$r" = ok ] || { log "smoke failed, stop"; exit 1; }
done
for s in w-1:W wh-1:WH wd-1:WD wd-2:WD wh-2:WH w-2:W; do
    d=${s%:*}; chain $M $d ${s#*:} $ALL
    measure $M ${d%-*} ${d##*-} ${s#*:} $ALL
done
for s in w-i:W wh-i:WH wd-i:WD; do
    d=${s%:*}; chain $I $d ${s#*:} $INST inst
    measure $I ${d%-*} ${d##*-} ${s#*:} $INST inst
done
log "wake-main end"
