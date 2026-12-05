#!/usr/bin/env python3
"""othercpu_sum.py P [P ...]: the other processes' CPU (othercpu.py's othercpu-jet2.jsonl, othercpu-jet1.jsonl in each
chain directory P), per machine:
  other     cores outside the measurement (busy - ours): mean, 95th percentile and maximum over the 10 s samples
  top       the groups outside the measurement with the largest mean cores (a pod, or slice/user/command)
With -p, also one line per measured point (P/**/r<rate>/snap.json): jet2's other-process cores averaged over the
samples that overlap the point's CPU window, and the largest group outside the measurement in them."""
import glob, json, os, sys

OURS = ('pod hotel/', 'pod istio-system/', 'pod kube-system/cilium', 'pod kube-system/ztunnel')


def ours(g):
    return g.startswith(OURS) or (not g.startswith('pod ') and g.rsplit(' ', 1)[-1] in ('wrk', 'k6'))


def load(f):
    return [json.loads(l) for l in open(f)] if os.path.exists(f) else []


def pct(v, q):
    v = sorted(v)
    return v[min(len(v) - 1, int(q * len(v)))] if v else float('nan')


def summary(rows, name):
    if not rows:
        print(f'{name}: no samples')
        return
    o = [r['other'] for r in rows]
    tot = {}
    for r in rows:
        for g, v in r['groups'].items():
            if not ours(g):
                tot[g] = tot.get(g, 0) + v
    top = sorted(tot.items(), key=lambda x: -x[1])[:6]
    print(f"{name}: {len(rows)} samples, other cores mean {sum(o) / len(o):.2f} p95 {pct(o, 0.95):.2f} max {max(o):.2f}; "
          f"top: " + ', '.join(f'{g} {v / len(rows):.2f}' for g, v in top))


def points(p, rows):
    for sn in sorted(glob.glob(f'{p}/**/r*/snap.json', recursive=True)):
        s = json.load(open(sn))
        a, b = s['a']['t'], s['b']['t']
        w = [r for r in rows if r['t'] - 10 < b and r['t'] > a]
        if not w:
            continue
        o = sum(r['other'] for r in w) / len(w)
        tot = {}
        for r in w:
            for g, v in r['groups'].items():
                if not ours(g):
                    tot[g] = tot.get(g, 0) + v / len(w)
        g, v = max(tot.items(), key=lambda x: x[1]) if tot else ('-', 0)
        print(f'{os.path.relpath(os.path.dirname(sn), p)}: other {o:.2f} cores; largest {g} {v:.2f}')


args = [a for a in sys.argv[1:] if a != '-p']
for p in args:
    j2, j1 = load(f'{p}/othercpu-jet2.jsonl'), load(f'{p}/othercpu-jet1.jsonl')
    summary(j2, f'{p} jet2')
    summary(j1, f'{p} jet1')
    if '-p' in sys.argv:
        points(p, j2)
