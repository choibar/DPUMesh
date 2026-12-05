#!/usr/bin/env python3
"""layout2n.py RES [-q] [NAME ...]: the pod-count runs of run_2n.sh layout=FILE (RES/<NAME>/<cfg>/rep1/r<rate>).

One line per point:
  rps, p50, p99, drop, fail   the load generator (achieved req/s, failures included; wrk2 never drops: a late send
                              counts as latency)
  both                        the two nodes' host CPU (busy cores minus the login sessions) of their online CPUs
  per node                    host (busy cores minus the login sessions), busy (all busy cores, of the node's online
                              CPUs: a node is full when busy reaches them), app and proxy containers, and on the
                              load generator's node its own cores (lg; they are in busy, not in host)
  proxy thr                   the busiest proxy thread (core) and its pod
Then, unless -q, one line per service and node (OB_APP_THREADS=1 recorded them):
  pods                        the service's pods on that node
  core/pod, pod max           application CPU per pod, and the busiest pod
  thr max                     the busiest application thread (a single-threaded service stops near 1)
  wait/pod                    seconds per second the pod's threads waited for a CPU (run-queue delay)
  wakes/req, wait us/wake     voluntary sleeps of its threads per request, and the wait per wake-up
  side thr                    the busiest sidecar thread among its pods (with a sidecar mesh)"""
import collections, glob, json, os, re, sys


def svc(pod):
    return re.sub(r'(service)?(-\d+)?$', '', pod)


def node_rows(d, node, ctrs, hz):
    sn = json.load(open(f'{d}/snap-{node}.json'))
    a, b = sn['a'], sn['b']
    dt = b['t'] - a['t']
    r = collections.defaultdict(lambda: dict(n=0, app=0.0, pod=0.0, thr=0.0, side=0.0, sthr=0.0, wait=0.0, vol=0.0))
    for cid, c in ctrs.items():
        if c['role'] not in ('app', 'redis', 'sidecar') or c.get('kind') in ('ztunnel', 'waypoint', 'cilium-envoy'):
            continue
        if 'usage_usec' not in a['cg'].get(cid, {}) or 'usage_usec' not in b['cg'].get(cid, {}):
            continue
        x = r[svc(c['pod'])]
        cores = (b['cg'][cid]['usage_usec'] - a['cg'][cid]['usage_usec']) / 1e6 / dt
        ta, tb = a.get('thr', {}).get(cid, {}), b.get('thr', {}).get(cid, {})
        top = max([(t[1] - ta[k][1]) / hz / dt for k, t in tb.items() if k in ta] or [0])
        if c['role'] == 'sidecar':
            x['side'] += cores
            x['sthr'] = max(x['sthr'], top)
            continue
        x['n'] += 1
        x['app'] += cores
        x['pod'] = max(x['pod'], cores)
        x['thr'] = max(x['thr'], top)
        ca, cb = a.get('ctxsw', {}).get(cid, {}), b.get('ctxsw', {}).get(cid, {})
        x['vol'] += sum(v[0] - ca[t][0] for t, v in cb.items() if t in ca) / dt
        wa, wb = a.get('wait', {}).get(cid), b.get('wait', {}).get(cid)
        if wa and wb:
            x['wait'] += (wb['run_delay_ns'] - wa['run_delay_ns']) / 1e9 / dt
    return r


def point(d):
    meta, sm = json.load(open(f'{d}/meta.json')), json.load(open(f'{d}/summary.json'))
    nodes = list(sm['nodes'])
    hz = os.sysconf('SC_CLK_TCK')
    return sm, nodes, {n: node_rows(d, n, meta['containers'][n], hz) for n in nodes}


def main():
    res = sys.argv[1]
    quiet = '-q' in sys.argv
    only = [x for x in sys.argv[2:] if x != '-q']
    names = sorted((l for l in os.listdir(res) if os.path.isdir(f'{res}/{l}')), key=lambda l: os.path.getmtime(f'{res}/{l}'))
    for name in names:
        if only and name not in only:
            continue
        for cfgdir in sorted(glob.glob(f'{res}/{name}/*/rep1')):
            cfg = cfgdir.split('/')[-2]
            for d in sorted(glob.glob(f'{cfgdir}/r*'), key=lambda p: int(p.rsplit('/r', 1)[1])):
                if not os.path.exists(f'{d}/summary.json'):
                    continue
                try:
                    sm, nodes, rows = point(d)
                except Exception as e:
                    print(name, d, 'ERR', repr(e))
                    continue
                per = []
                for n in nodes:
                    s = sm['nodes'][n]
                    per.append(f"{n} host {s['host']:5.2f} busy {s['host_busy']:5.2f}/{s['online_cpus']} app {s['app_cores']:5.2f}"
                               + (f" proxy {s['sidecar_cores']:5.2f}" if s['sidecar_cores'] > 0.01 else '')
                               + (f" lg {s['k6_cores']:.2f}" if s.get('k6_cores') is not None else ''))
                thr = max((v for n in nodes for v in sm['nodes'][n]['proxy_max_thread'].values()), key=lambda v: v[0], default=None)
                print(f"{name:12s} {cfg:13s} {sm['rate']:5d} | rps {sm['rps']:5.0f} p50 {sm['p50_ms']:7.2f} p99 {sm['p99_ms'] or 0:8.2f} "
                      f"drop {sm['dropped']:5d} fail {sm['fail_rate'] or 0:.3f} | both {sm['host']:5.2f}/{sum(sm['nodes'][n]['online_cpus'] for n in nodes)}"
                      f" | {' | '.join(per)}" + (f" | proxy thr {thr[0]:.2f} {thr[1]}" if thr else ''))
                if quiet:
                    continue
                rps = sm['rps'] or 1
                services = sorted({s for n in nodes for s in rows[n]}, key=lambda s: -sum(rows[n][s]['app'] for n in nodes if s in rows[n]))
                for s in services:
                    if sum(rows[n][s]['app'] + rows[n][s]['side'] for n in nodes if s in rows[n]) < 0.02:
                        continue
                    cols = []
                    for n in nodes:
                        x = rows[n].get(s)
                        if not x or not x['n']:
                            cols.append(f"{n}: -" + ' ' * 73)
                            continue
                        wake = f"{x['vol'] / rps:5.1f} {x['wait'] / x['vol'] * 1e6:5.0f}" if x['vol'] else '    -     -'
                        cols.append(f"{n}: pods {x['n']:2d} core/pod {x['app'] / x['n']:4.2f} max {x['pod']:4.2f} thr {x['thr']:4.2f} "
                                    f"wait/pod {x['wait'] / x['n']:4.2f} wakes/req, us/wake {wake}"
                                    + (f" side thr {x['sthr']:4.2f}" if x['side'] else ''))
                    print(f"      {s:16s} " + ' | '.join(cols))


if __name__ == '__main__':
    main()
