#!/usr/bin/env python3
"""diag_sum.py RES [NAME ...]: the bottleneck check of chain-dsb.sh layout runs with OB_APP_THREADS=1 and diag_hook.sh.
Per point (RES/<name>/<cfg>/rep1/r<rate>):
  host, rps, p50/p99        as layout_dsb.py
  wait                      cores' worth of run-queue delay (sum of the threads' schedstat delay / window): how much
                            runnable work waited for a CPU, by container kind (app, sidecar, ztunnel, waypoint, cilium-envoy)
  psi some/full             jet2's /proc/pressure/cpu over the point (diag-before .. diag-after): share of time some / every
                            runnable task waited
  top threads               the five busiest threads of all containers (cores)
  envoy                     per waypoint / sidecar / cilium-envoy: requests per second and the gauges at the end
                            (downstream_rq_active, upstream_rq_pending_active) from the Envoy stats around the point"""
import glob, json, os, re, sys

HZ = os.sysconf('SC_CLK_TCK')
res = sys.argv[1]
names = sys.argv[2:] or sorted(os.listdir(res))


def psi(d):
    def tot(f):
        out = {}
        for l in open(f):
            k = l.split()[0]
            out[k] = int(l.rsplit('total=', 1)[1])
        return out
    a, b = f'{d}/diag-before/psi.txt', f'{d}/diag-after/psi.txt'
    if not (os.path.exists(a) and os.path.exists(b)):
        return None
    ta, tb = tot(a), tot(b)
    dt = os.path.getmtime(b) - os.path.getmtime(a)
    return {k: (tb[k] - ta[k]) / 1e6 / dt for k in ta}


def envoy(d):
    out = {}
    for fb in sorted(glob.glob(f'{d}/diag-before/*.txt')):
        n = os.path.basename(fb)
        if not n.startswith(('wp-', 'sc-', 'cil-')):
            continue
        fa = f'{d}/diag-after/{n}'
        if not os.path.exists(fa):
            continue
        def stats(f):
            s = {}
            for l in open(f):
                m = re.match(r'^([^:]+): (\d+)$', l.strip())
                if m:
                    s[m.group(1)] = int(m.group(2))
            return s
        a, b = stats(fb), stats(fa)
        dt = os.path.getmtime(fa) - os.path.getmtime(fb)
        rq = sum(b[k] - a.get(k, 0) for k in b if k.endswith('.downstream_rq_total') and k.startswith('http.'))
        act = sum(v for k, v in b.items() if k.endswith('.downstream_rq_active') and k.startswith('http.'))
        pend = sum(v for k, v in b.items() if k.endswith('.upstream_rq_pending_active'))
        cx = sum(v for k, v in b.items() if k.endswith('.downstream_cx_active') and k.startswith('listener.'))
        ucx = sum(v for k, v in b.items() if k.endswith('.upstream_cx_active') and k.startswith('cluster.'))
        ovf = sum(b[k] - a.get(k, 0) for k in b if k.endswith(('.upstream_rq_pending_overflow', '.upstream_cx_overflow')))
        out[n[:-4][:34]] = f'{rq / dt:.0f} rq/s, active {act}, pending {pend}, dcx {cx}, ucx {ucx}, overflow {ovf}'
    return out


for name in names:
    for d in sorted(glob.glob(f'{res}/{name}/*/rep1/r*'), key=lambda p: (p.split('/')[-3], int(re.sub(r'\D', '', p.rsplit('/r', 1)[1]) or 0))):
        if not re.search(r'/r[0-9]+$', d) or not os.path.exists(f'{d}/summary.json'):
            continue
        s, sn, meta = (json.load(open(f'{d}/{f}.json')) for f in ('summary', 'snap', 'meta'))
        a, b = sn['a'], sn['b']
        dt = b['t'] - a['t']
        user = (b['user']['usage_usec'] - a['user']['usage_usec']) / 1e6 / dt
        wait, thr = {}, []
        for cid, c in meta['containers'].items():
            kind = 'app' if c['role'] != 'sidecar' else c['kind']
            wa, wb = a.get('wait', {}).get(cid), b.get('wait', {}).get(cid)
            if wa and wb:
                wait[kind] = wait.get(kind, 0) + (wb['run_delay_ns'] - wa['run_delay_ns']) / 1e9 / dt
            ta, tb = a.get('thr', {}).get(cid, {}), b.get('thr', {}).get(cid, {})
            for tid, (comm, ticks) in tb.items():
                if tid in ta:
                    thr.append(((ticks - ta[tid][1]) / HZ / dt, f"{c['pod'][:22]}/{comm}"))
        thr.sort(reverse=True)
        p = psi(d)
        print(f"{name:8s} {s['cfg']:14s} {s['rate']:6d} | rps {s['rps']:6.0f} p50 {s['p50_ms']:7.1f} p99 {s['p99_ms'] or 0:8.1f} "
              f"| host {s['host_busy'] - user:5.2f} | wait " + ' '.join(f'{k} {v:.2f}' for k, v in sorted(wait.items()))
              + (f" | psi some {p['some']:.2f} full {p.get('full', 0):.2f}" if p else ''))
        print('           top: ' + ', '.join(f'{v:.2f} {n}' for v, n in thr[:5]))
        for k, v in envoy(d).items():
            print(f'           {k}: {v}')
