#!/usr/bin/env python3
"""cap2n.py DIR...: one line per configuration of a layout candidate (run_2n.sh layout plan: DIR/<cfg>/rep1/r<rate>,
DIR/amb-*/<cfg>/...): the layout rule's inputs (DPUMesh/measurement/dsb-patch: grow the service whose thread capped first,
until every curve ends with the node that fills first full).
  clean    the highest load without drops or failures, and its p99 (ms)
  next     the next load's successful req/s
  idle     jet2 / jet1 idle cores at the last two loads (online CPUs - busy; full at <= 0.3)
  first    the first load at which a thread reached 0.8 core (application threads, proxy threads) and which, or the
           busiest thread at the last load
  rec      the recommendation pods' CPU per pod at the last clean load (Python: no single thread caps it)"""
import glob, json, os, re, sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from wrk2rps import wrk2_rps

HZ = os.sysconf('SC_CLK_TCK')


def threads(d):
    """[(cores, pod/comm@node)] of every application and proxy thread over the point's CPU window"""
    meta = json.load(open(f'{d}/meta.json'))
    out = []
    for n, ctrs in meta['containers'].items():
        sn = json.load(open(f'{d}/snap-{n}.json'))
        a, b = sn['a'], sn['b']
        dt = b['t'] - a['t']
        for cid, c in ctrs.items():
            ta, tb = a.get('thr', {}).get(cid, {}), b.get('thr', {}).get(cid, {})
            for k, t in tb.items():
                if k in ta:
                    out.append(((t[1] - ta[k][1]) / HZ / dt, f"{c['pod']}/{t[0]}@{n}"))
    return out


def rec(d):
    meta = json.load(open(f'{d}/meta.json'))
    v = []
    for n, ctrs in meta['containers'].items():
        sn = json.load(open(f'{d}/snap-{n}.json'))
        a, b = sn['a'], sn['b']
        dt = b['t'] - a['t']
        for cid, c in ctrs.items():
            if c['pod'].startswith('recommendation') and c['role'] == 'app' and cid in a['cg'] and cid in b['cg']:
                v.append((b['cg'][cid]['usage_usec'] - a['cg'][cid]['usage_usec']) / 1e6 / dt)
    return sum(v) / len(v) if v else None


for res in sys.argv[1:]:
    for cdir in sorted(glob.glob(f'{res}/*/rep1') + glob.glob(f'{res}/amb-*/*/rep1')):
        cfg = os.path.relpath(os.path.dirname(cdir), res)
        pts = sorted((d for d in glob.glob(f'{cdir}/r*') if re.search(r'/r\d+$', d) and os.path.exists(f'{d}/summary.json')),
                     key=lambda p: int(p.rsplit('/r', 1)[1]))
        if not pts:
            continue
        S = [(int(d.rsplit('/r', 1)[1]), d, json.load(open(f'{d}/summary.json'))) for d in pts]
        clean = [x for x in S if not x[2]['dropped'] and not (x[2]['fail_rate'] or 0)]
        last = clean[-1] if clean else None
        nxt = next((x for x in S if last and x[0] > last[0]), None)
        first = None
        for r, d, s in S:
            hot = [t for t in threads(d) if t[0] >= 0.8]
            if hot:
                first = (r, max(hot))
                break
        idle = ' '.join(f"{'/'.join(f'{x['online_cpus'] - x['host_busy']:.2f}' for x in (s['nodes']['jet2'], s['nodes']['jet1']))}"
                        for _, _, s in S[-2:])
        top = max(threads(S[-1][1]))
        rc = rec(last[1]) if last else None
        print(f"{cfg:22s} clean {last[0] if last else '-':>5} (p99 {last[2]['p99_ms'] if last else 0:6.0f}) next "
              f"{((wrk2_rps(nxt[1]) or (0, nxt[2]['rps']))[1] * (1 - (nxt[2]['fail_rate'] or 0))) if nxt else 0:6.0f} | idle j2/j1 {idle} | "
              + (f"first >=0.8 at {first[0]}: {first[1][0]:.2f} {first[1][1]}" if first else f"none >=0.8 (top {top[0]:.2f} {top[1]})")
              + (f" | rec {rc:.2f}/pod" if rc is not None else ''))
