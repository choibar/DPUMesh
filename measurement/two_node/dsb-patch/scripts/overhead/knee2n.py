#!/usr/bin/env python3
"""knee2n.py DIR [DIR ...] [-n N] [-s]: where each configuration's load curve ends on two nodes (run_2n.py results:
DIR/<cfg>/rep1/r<rate>). For the pod-layout choice (the rule of DPUMesh/measurement/dsb-patch: every mesh's curve must
end with the node that fills first full, nothing capped before).

Per configuration, its last N (4) loads:
  load, ok      offered load; successful req/s (completed x (1 - failed)); drops; failed share; p50 / p99 (ms)
  idle          per node: online CPUs - busy cores (all of /proc/stat, the login sessions included). A node is full
                at <= 0.3 idle core
  login/other   per node: the login sessions (user.slice) and other users' pods, cores
  proxy thr     the busiest proxy thread (core) and where
  app thr       the busiest application thread (core) and its service (OB_APP_THREADS=1)
With -s also per service and node at the last clean load (no drop, < 5% failed): pods, core per pod, the busiest
thread, wait for a CPU per pod (s/s) and per wake-up (us)."""
import glob, json, os, re, sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from wrk2rps import wrk2_rps

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import layout2n as L

args = [a for a in sys.argv[1:] if not a.startswith('-')]
N = int(sys.argv[sys.argv.index('-n') + 1]) if '-n' in sys.argv else 4
if '-n' in sys.argv:
    args.remove(sys.argv[sys.argv.index('-n') + 1])
SVC = '-s' in sys.argv
hz = os.sysconf('SC_CLK_TCK')


def app_thr(d, node, ctrs):
    sn = json.load(open(f'{d}/snap-{node}.json'))
    a, b = sn['a'], sn['b']
    dt = b['t'] - a['t']
    best = (0.0, '-')
    for cid, c in ctrs.items():
        if c['role'] not in ('app', 'redis'):
            continue
        ta, tb = a.get('thr', {}).get(cid, {}), b.get('thr', {}).get(cid, {})
        for k, t in tb.items():
            if k in ta:
                v = (t[1] - ta[k][1]) / hz / dt
                if v > best[0]:
                    best = (v, f"{c['pod']}/{t[0]}")
    return best


for res in args:
    for cdir in sorted(glob.glob(f'{res}/*/rep1')):
        cfg = cdir.split('/')[-2]
        pts = sorted((d for d in glob.glob(f'{cdir}/r*') if re.search(r'/r\d+$', d) and os.path.exists(f'{d}/summary.json')),
                     key=lambda p: int(p.rsplit('/r', 1)[1]))
        if not pts:
            continue
        print(f'== {res.rstrip("/").split("/")[-1]}/{cfg}')
        clean = None
        for d in pts[-N:] if N else pts:
            s = json.load(open(f'{d}/summary.json'))
            meta = json.load(open(f'{d}/meta.json'))
            w = wrk2_rps(d)
            ok = (w[1] if w else s['rps']) * (1 - (s['fail_rate'] or 0))
            nodes = list(s['nodes'])
            per = []
            for n in nodes:
                x = s['nodes'][n]
                at = app_thr(d, n, meta['containers'][n]) if L else (0, '-')
                per.append(f"{n} idle {x['online_cpus'] - x['host_busy']:5.2f} login {x['user_slice']:.2f} other {x.get('other_pods_cores', 0):.2f} "
                           f"app thr {at[0]:.2f} {at[1].split('/')[0]}")
            thr = max((v + [n] for n in nodes for v in s['nodes'][n]['proxy_max_thread'].values()), key=lambda v: v[0], default=None)
            print(f"  {s['rate']:6d} ok {ok:7.0f} drop {s['dropped']:6d} fail {100 * (s['fail_rate'] or 0):4.1f}% p50 {s['p50_ms']:7.1f} "
                  f"p99 {s['p99_ms'] or 0:7.0f} | " + ' | '.join(per) + (f" | proxy thr {thr[0]:.2f} {thr[1]}@{thr[2]}" if thr else ''))
        for d in pts:
            s = json.load(open(f'{d}/summary.json'))
            if not s['dropped'] and (s['fail_rate'] or 0) < 0.05:
                clean = d
        if SVC and clean:
            sm, nodes, rows = L.point(clean)
            rps = sm['rps'] or 1
            print(f"  services at {sm['rate']} (last clean load):")
            for n in nodes:
                for sv, x in sorted(rows[n].items(), key=lambda kv: -kv[1]['app']):
                    if not x['n'] or x['app'] < 0.05:
                        continue
                    wake = x['wait'] / x['vol'] * 1e6 if x['vol'] else 0
                    print(f"    {n} {sv:16s} pods {x['n']:2d} core/pod {x['app'] / x['n']:.2f} thr {x['thr']:.2f} wait/pod {x['wait'] / x['n']:5.2f} "
                          f"us/wake {wake:4.0f}" + (f" side thr {x['sthr']:.2f}" if x['side'] else ''))
