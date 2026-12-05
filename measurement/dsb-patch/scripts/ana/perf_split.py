#!/usr/bin/env python3
"""perf_split.py: where the proxies' CPU goes at 500 req/s (overhead/classify.py -> <config>/rep1/r500/buckets.json).

Shares of the proxy containers' classified cycles (host perf, 4.5 s per point): kernel (TCP/IP, wakeups, syscalls),
HTTP/2 parsing, runtime (event loop, buffers, allocation), L7 policy (routing, LB, retries, rate limit, authz),
telemetry (metrics, tracing, access log), mTLS. 'runtime' also holds proxy user frames no rule names (classify.py's
'other'). Host samples outside every pod and proxy cgroup (softirq on idle CPUs, kubelet, containerd) are not in the
shares; 'outside' is their share of all classified + outside samples.
Writes perf_split.json and prints a markdown table."""
import json, os

RES = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# dsb-choibar-l30-20261113-noc6/perf: every mesh in the same run (Linkerd's control plane on jet1)
L5DCP = RES
ROWS = [('Linkerd L4', 'L1-opaque'), ('Istio sidecar L4', 'I1-l4'), ('ambient L4 (ztunnel)', 'A1-l4'),
        ('Linkerd L7', 'L2-l7'), ('Istio sidecar L7', 'I2-l7'), ('ambient L7 (waypoint + ztunnel)', 'A2-l7'),
        ('Linkerd L7, all policies', 'L2all-all'), ('Istio sidecar L7, all policies', 'I2all-all'),
        ('ambient L7, all policies', 'A2all-all'), ('Linkerd L7, 50 regexes', 'L2x50-regex50'),
        ('Istio sidecar L7, 50 regexes', 'I2x50-regex50')]
COLS = [('kernel', 'kernel'), ('HTTP/2 parsing', 'l7_parsing'), ('runtime', 'other'), ('L7 policy', 'l7_policy'),
        ('telemetry', 'telemetry'), ('mTLS', 'mtls')]
out = {}
print('| config | ' + ' | '.join(c[0] for c in COLS) + ' | kernel + parsing + runtime | outside |')
print('|---|' + '---|' * (len(COLS) + 2))
for name, cfg in ROWS:
    f = f'{L5DCP if cfg[0] == "L" else RES}/{cfg}/rep1/r500/buckets.json'
    if not os.path.exists(f):
        continue
    b = json.load(open(f))
    sc = b['sidecar']
    tot = sum(sc.values())
    sh = {k: sc.get(k, 0) / tot for _, k in COLS}
    allc = tot + sum(b['app'].values()) + b.get('unmatched_cycles', 0)
    out[cfg] = dict(sh, outside_of_all=b.get('unmatched_cycles', 0) / allc if allc else None)
    base = sh['kernel'] + sh['l7_parsing'] + sh['other']
    print(f'| {name} | ' + ' | '.join(f"{100 * sh[k]:.0f}%" if sh[k] else '–' for _, k in COLS) +
          f' | {100 * base:.0f}% | {100 * out[cfg]["outside_of_all"]:.0f}% |')
json.dump(out, open(f'{RES}/ana/perf_split.json', 'w'), indent=1)
