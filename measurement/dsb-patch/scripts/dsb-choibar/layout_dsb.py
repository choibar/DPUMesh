#!/usr/bin/env python3
"""layout_dsb.py RES [-v] [LAYOUT ...]: the pod-layout runs of chain-dsb.sh layout (RES/<layout>/<cfg>/rep1/r<rate>).
One line per point:
  rps, p50, p99, drop, fail   wrk2 (achieved req/s, failures included)
  host, user                  jet2's busy cores minus the login sessions (user.slice), and the login sessions
  app, proxy                  the hotelReservation containers (services, memcached, MongoDB), the mesh proxies
  proxy thr                   the busiest proxy thread (core) and its pod
-v adds, per service: pods, cores (all pods), the busiest pod, the busiest application thread, the busiest sidecar
thread of its pods, and the time its threads waited for a CPU per second (run-queue delay; OB_APP_THREADS=1)."""
import collections, glob, json, os, re, sys

HZ = os.sysconf('SC_CLK_TCK')


def svc(pod):
    # a Deployment's pod: <service>-hotelres-<replicaset hash>-<id> (memcached: memcached-rate-1-hotelres-...)
    return re.sub(r'-hotelres-[0-9a-z]+-[0-9a-z]+$', '', pod)


def point(d):
    meta, sn, sm = (json.load(open(f'{d}/{f}.json')) for f in ('meta', 'snap', 'summary'))
    a, b = sn['a'], sn['b']
    dt = b['t'] - a['t']
    r = collections.defaultdict(lambda: dict(n=0, app=0, pod=0, thr=0, side=0, sthr=0, wait=0))
    for cid, c in meta['containers'].items():
        if c['ns'] != 'hotel' or 'usage_usec' not in a['cg'].get(cid, {}) or 'usage_usec' not in b['cg'].get(cid, {}):
            continue
        x = r[svc(c['pod'])]
        cores = (b['cg'][cid]['usage_usec'] - a['cg'][cid]['usage_usec']) / 1e6 / dt
        ta, tb = a.get('thr', {}).get(cid, {}), b.get('thr', {}).get(cid, {})
        top = max([(t[1] - ta[k][1]) / HZ / dt for k, t in tb.items() if k in ta] or [0])
        if c['role'] == 'sidecar':
            x['side'] += cores
            x['sthr'] = max(x['sthr'], top)
            continue
        x['n'] += 1
        x['app'] += cores
        x['pod'] = max(x['pod'], cores)
        x['thr'] = max(x['thr'], top)
        wa, wb = a.get('wait', {}).get(cid), b.get('wait', {}).get(cid)
        if wa and wb:
            x['wait'] += (wb['run_delay_ns'] - wa['run_delay_ns']) / 1e9 / dt
    us = (b['user']['usage_usec'] - a['user']['usage_usec']) / 1e6 / dt
    return sm, r, us


res = sys.argv[1]
verbose = '-v' in sys.argv
only = [x for x in sys.argv[2:] if x != '-v']
for lay in sorted((l for l in os.listdir(res) if os.path.isdir(f'{res}/{l}')), key=lambda l: os.path.getmtime(f'{res}/{l}')):
    if only and lay not in only:
        continue
    for cfgdir in sorted(glob.glob(f'{res}/{lay}/*/rep1')):
        cfg = cfgdir.split('/')[-2]
        for d in sorted((p for p in glob.glob(f'{cfgdir}/r*') if re.search(r'/r[0-9]+$', p)), key=lambda p: int(p.rsplit('/r', 1)[1])):
            if not os.path.exists(f'{d}/summary.json'):
                continue
            try:
                sm, r, us = point(d)
            except Exception as e:
                print(lay, d, 'ERR', repr(e))
                continue
            thr = max((v for v in (sm.get('proxy_max_thread') or {}).values()), key=lambda v: v[0], default=None)
            print(f"{lay:12s} {cfg:13s} {sm['rate']:5d} | rps {sm['rps']:5.0f} p50 {sm['p50_ms']:7.2f} p99 {sm['p99_ms'] or 0:8.2f} "
                  f"drop {sm['dropped']:5d} fail {sm['fail_rate'] or 0:.3f} | host {sm['host_busy'] - us:5.2f} user {us:.2f} "
                  f"app {sm['app_cores']:5.2f} proxy {sm['sidecar_cores']:5.2f}"
                  + (f" | proxy thr {thr[0]:.2f} {thr[1]}" if thr else ''))
            if verbose:
                for s, x in sorted(r.items(), key=lambda kv: -kv[1]['app']):
                    if x['app'] < 0.02 and x['side'] < 0.02:
                        continue
                    print(f"      {s:24s} pods {x['n']:2d}  app {x['app']:5.2f}  pod max {x['pod']:4.2f}  thread max {x['thr']:4.2f}"
                          + (f"  sidecar {x['side']:4.2f} thread max {x['sthr']:4.2f}" if x['side'] else '')
                          + (f"  cpu wait {x['wait']:5.2f}" if x['wait'] else ''))
