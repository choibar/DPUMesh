#!/usr/bin/env python3
"""sum_dsb.py RES [RES ...]: one line per measured point of run_dsb.py results (RES/<cfg>/rep1/r<rate>), to read a
pilot or to follow a campaign. Columns:
  cfg, rate     the configuration and the offered load (req/s); 'lat1' = one request at a time
  rps           achieved req/s
  p50, p99      wrk2's response time (ms)
  drop, fail    requests not started (0 with wrk2); share of requests that failed (a point with either is not clean)
  host          jet2's busy cores (/proc/stat) minus the login sessions (user.slice)
  user          the login sessions' cores (interference when above ~0.3)
  app           the application containers' cores (services, memcached, MongoDB)
  proxy         the mesh proxies' cores
  maxthr        the busiest proxy thread's cores and its pod/thread (the rule: below 0.8)
  top app       the two application containers that used the most CPU (a service or memcached near a
                whole number of cores it cannot exceed would be the application's own limit)"""
import json, os, sys


def points(res):
    for cfg in sorted(os.listdir(res)):
        d = f'{res}/{cfg}'
        if os.path.exists(f'{d}/latency1/wrk2.json'):     # one wrk2 connection (run_mi.py latency1_wrk2)
            k = json.load(open(f'{d}/latency1/wrk2.json'))
            yield cfg, 'lat1', {'rps': k['reqs']['rate'], 'p50_ms': k['dur']['p(50)'], 'p99_ms': k['dur']['p(99)'],
                                'fail_rate': k['failed']['rate'], 'dropped': 0}, None, None
        if not os.path.isdir(f'{d}/rep1'):
            continue
        for r in sorted((x for x in os.listdir(f'{d}/rep1') if x[1:].isdigit()), key=lambda x: int(x[1:])):
            p = f'{d}/rep1/{r}'
            if os.path.exists(f'{p}/summary.json'):
                yield cfg, int(r[1:]), json.load(open(f'{p}/summary.json')), json.load(open(f'{p}/snap.json')), json.load(open(f'{p}/meta.json'))


print(f"{'cfg':22s} {'rate':>6s} {'rps':>7s} {'p50':>8s} {'p99':>8s} {'drop':>6s} {'fail':>6s} {'host':>6s} {'user':>5s} {'app':>6s} {'proxy':>6s}  maxthr / top app")
for res in sys.argv[1:]:
    for cfg, rate, s, snap, meta in points(res):
        line = (f"{cfg:22s} {rate!s:>6s} {s['rps']:7.0f} {s['p50_ms']:8.2f} {s['p99_ms'] or 0:8.2f} {s.get('dropped', 0):6d} "
                f"{s.get('fail_rate') or 0:6.3f}")
        if snap:
            a, b = snap['a'], snap['b']
            dt = b['t'] - a['t']
            user = (b['user']['usage_usec'] - a['user']['usage_usec']) / 1e6 / dt
            use = {k: (b['cg'][k].get('usage_usec', 0) - a['cg'][k].get('usage_usec', 0)) / 1e6 / dt for k in a['cg'] if k in b['cg']}
            apps = sorted(((v, meta['containers'][k]['pod']) for k, v in use.items()
                           if k in meta['containers'] and meta['containers'][k]['role'] != 'sidecar'), reverse=True)[:2]
            thr = max((v for v in (s.get('proxy_max_thread') or {}).values()), key=lambda v: v[0], default=None)
            line += (f" {s['host_busy'] - user:6.2f} {user:5.2f} {s['app_cores']:6.2f} {s['sidecar_cores']:6.2f}  "
                     + (f"{thr[0]:.2f} {thr[1]}" if thr else '-') + ' / ' + ', '.join(f'{p} {v:.2f}' for v, p in apps))
        print(line)
