#!/usr/bin/env python3
"""policy_cost.py [RES]: the host CPU and latency each widely used mesh policy adds (policy-20261108-smtoff).

This copy (dsb-choibar-l30-20261113-noc6): the same analysis on DeathStarBench hotelReservation from the choibar fork
(0c51ca2), 30 pods (frontend 6, search 4, profile 2, reservation 2, rate 2, geo, recommendation, user and the three
memcached 1, MongoDB 6, consul, jaeger: one layout for every mesh, grown from 24 pods by the blocked service until every
mesh's knee filled the 16 cores, ../../dsb-choibar-layout3/4/5-20261113-noc6), load wrk2 (the fork's
mixed-workload_type_1.lua), rates 250, 500, 1,000 req/s. REDO is empty: a point whose CPU window had >= 0.3 core of
login sessions + other pods ran again at once (run_mi.py, the busy attempts stay as r<rate>.busy<k>); a configuration
whose deployment failed ran again into this same directory (chain-dsb.sh cilredo=...).
The text below is the 11-08 original's, for its own run (OB, k6, 100-500 req/s); for this run read wrk2 for k6 and
FIT_RATES 250, 500, 1,000.
Every configuration ran on a fresh deployment (run_mi.py, MI_FRESH), 32 pods, jet2 SMT off (16 CPUs), all on
2026-11-08, each mesh at the worker/replica setting picked by ../workers-20261108-smtoff (Linkerd 1 worker, Istio
sidecars concurrency 1, ztunnel and cilium-envoy at their defaults; the waypoint at 1x2 for 100-250 req/s, 1x8 for
500, 2x4 for 1,000 and 2,000, 3x4 for 1,500 (at 1,500 2x4's busiest thread reached 0.81 core): those configurations
ran in one part per setting, linked per load into <config>/rep1).
One point = 20 s of open-loop k6 at a fixed rate; CPU over 2.5-10 s of it:
  host   jet2's busy cores from /proc/stat (everything: pods, proxies, kernel, containerd logging)
  app    the OB containers' cgroups;  proxy  the mesh proxies' cgroups (sidecars, ztunnel, waypoints, cilium-envoy)
A proxy path's cost (rows *path) = host(mesh base) - host(no mesh), same rate: the whole host, since the mesh also
changes the app containers' own kernel work (their sockets now go to a proxy).
A policy's cost (every other row) = (host - app)(config with the policy) - (host - app)(config without it), same mesh,
same rate (ROWS: the pair): the proxies, the kernel and logging outside the pods, without the app containers. The
app's work does not change with a mesh policy, but its CPU differs by up to ~0.2 core between deployments (every
configuration is a fresh deployment); without it the differences of the policies that do almost no work per
request spread half as much. It also leaves out OB's own tracing, which the tracing configurations turn on (1%).
'dhost' keeps the plain host difference (tracing: minus N0t - N0).
NOISE: two standard deviations of the costs of the policies that do almost no per-request work (NOWORK: authz,
retry without failures, one route regex, split, header, circuit breaking, rate limit; 22 cells) at that rate; a
cost within it is not told apart from zero.
Points that dropped or failed requests are left out ('-'). Writes cost.json and prints markdown tables.
Second estimate (FIT): CPU is linear in load below saturation, so each configuration gets a least-squares line
over FIT_RATES (100, 250, 500 req/s, achieved rates) of the same quantity; a cost is the difference of the two
lines at 500 req/s, and of their slopes (CPU ms per front-end request).
The bases N0, L2, I2, A2 and C2 ran twice (REP2: policy-20261108-smtoff-rep2, right after their phase); their
points are the mean of the two runs, and the repeatability table compares the runs (host, and the fitted slope).
host excludes user.slice: the login sessions on jet2 (a GNOME desktop rendering in software, the harness's shell)
are not part of the benchmark and burst by 0.4-0.9 core at times; their CPU over the same window (cgroup
user.slice, snap.json) is taken out of host and outside ('host_raw' and 'user_slice' keep both). Twelve configurations
the bursts hit ran a second time (policy-20261108-smtoff-redo); each of their points is the run with less user.slice
CPU (<config>/points.json, the first run in policy-20261108-smtoff-try1).
The ambient configurations with a waypoint ran at 1x2 for 100-250 and at 1x8 for 500, so a line over 100-500 mixes
two settings; their FIT cells are the point difference at 500 and that difference per request (marked *)."""
import json, os, sys
sys.path.insert(0, '/home/jukebox/microservices-demo/mesh-bench/overhead')
import hostdp

RES = (sys.argv[1] if __name__ == '__main__' and len(sys.argv) > 1 else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
# a later run that replaces this run's points of some configurations (RES's name -> (that run, its configurations)):
#   policy-20261109-noc6: Linkerd's control plane was on jet2 during it; on 11-10 it moved to jet1 (with istiod and
#   cilium-operator) and every Linkerd configuration ran again. The no-mesh points stay from RES (every mesh's
#   baseline); the 11-10 run's no-mesh points are a check only.
REPLACE = {'policy-20261109-noc6': ('policy-20261110-noc6-l5dcp', lambda cfg: cfg[0] == 'L')}.get(os.path.basename(os.path.normpath(RES)))
REDO = []
RATES = (250, 500, 1000)
FIT_RATES, FIT_AT = (250, 500, 1000), 500
N0, N0T = 'N0-nosidecar', 'N0t-nosidecar-trace'
MESHES = ('Linkerd', 'Istio sidecar', 'Istio ambient', 'Cilium')
L2, I2, A2, C2 = 'L2-l7', 'I2-l7', 'A2-l7', 'C2-l7'
# key, label, layer, {mesh: (config, base) | 'text: why there is no bar'}
ROWS = [
    ('l4path', 'L4 proxy path', 'L4', {'Linkerd': ('L1-opaque', N0), 'Istio sidecar': ('I1-l4', N0),
                                       'Istio ambient': ('A1-l4', N0), 'Cilium': ('C0-base', N0)}),
    ('l4mtls', 'mTLS', 'L4', {'Linkerd': 'always on', 'Istio sidecar': ('I1-l4', 'I1n-l4-notls'),
                              'Istio ambient': 'always on', 'Cilium': 'none'}),
    ('l4authz', 'authorization (identity, port)', 'L4', {'Linkerd': ('L1a-l4authz', 'L1-opaque'), 'Istio sidecar': ('I1a-l4authz', 'I1-l4'),
                                                         'Istio ambient': ('A1a-l4authz', 'A1-l4'), 'Cilium': ('C0a-l4policy', 'C0-base')}),
    ('l4metrics', 'metrics', 'L4', {'Linkerd': 'always on', 'Istio sidecar': ('I1-l4', 'I1m-nometrics'),
                                    'Istio ambient': 'always on', 'Cilium': ('C0m-metrics', 'C0-base')}),
    ('l4log', 'connection log / flow events', 'L4', {'Linkerd': 'none', 'Istio sidecar': ('I1l-log', 'I1-l4'),
                                                     'Istio ambient': ('A1-l4', 'A1n-nolog'), 'Cilium': ('C0-base', 'C0n-nohubble')}),
    ('l7path', 'L7 proxy path', 'L7', {'Linkerd': (L2, N0), 'Istio sidecar': (I2, N0), 'Istio ambient': (A2, N0), 'Cilium': (C2, N0)}),
    ('mtls', 'mTLS', 'L7', {'Linkerd': 'always on', 'Istio sidecar': (I2, 'I2n-l7-notls'), 'Istio ambient': 'always on', 'Cilium': 'none'}),
    ('authz', 'authorization (identity + path)', 'L7', {'Linkerd': ('L3-authz', L2), 'Istio sidecar': ('I3-authz', I2),
                                                         'Istio ambient': ('A3-authz', A2), 'Cilium': ('C3-authz', C2)}),
    ('retry', 'retry + timeout', 'L7', {'Linkerd': ('L2r-retry', L2), 'Istio sidecar': ('I2r-retry', I2),
                                        'Istio ambient': ('A2r-retry', A2), 'Cilium': 'node-wide only'}),
    ('log', 'access log', 'L7', {'Linkerd': ('L2l-log', L2), 'Istio sidecar': ('I2l-log', I2),
                                 'Istio ambient': ('A2l-log', A2), 'Cilium': ('C2l-log', C2)}),
    ('trace', 'tracing 1%', 'L7', {'Linkerd': ('L2t-trace', L2), 'Istio sidecar': ('I2t-trace', I2),
                                   'Istio ambient': ('A2t-trace', A2), 'Cilium': 'none'}),
    ('metrics', 'request metrics', 'L7', {'Linkerd': 'always on', 'Istio sidecar': (I2, 'I2m-nometrics'),
                                          'Istio ambient': (A2, 'A2m-nometrics'), 'Cilium': ('C2m-metrics', 'C2l-log')}),
    ('regex', 'route match (path + header regex)', 'L7', {'Linkerd': ('L2x-regex', L2), 'Istio sidecar': ('I2x-regex', I2),
                                                           'Istio ambient': ('A2x-regex', A2), 'Cilium': 'its authz rule is a regex'}),
    ('regex50', 'route match, 50 regexes', 'L7', {'Linkerd': ('L2x50-regex50', L2), 'Istio sidecar': ('I2x50-regex50', I2),
                                                  'Istio ambient': ('A2x50-regex50', A2), 'Cilium': ('C3x50-regex50', C2)}),
    ('split', 'traffic split 90/10', 'L7', {'Linkerd': ('L2s-split', L2), 'Istio sidecar': ('I2s-split', I2),
                                            'Istio ambient': ('A2s-split', A2), 'Cilium': 'none'}),
    ('header', 'header rewrite', 'L7', {'Linkerd': ('L2h-header', L2), 'Istio sidecar': ('I2h-header', I2),
                                        'Istio ambient': ('A2h-header', A2), 'Cilium': ('C2h-header', C2)}),
    ('cb', 'circuit breaking + outlier detection', 'L7', {'Linkerd': ('L2c-cb', L2), 'Istio sidecar': ('I2c-cb', I2),
                                                           'Istio ambient': ('A2c-cb', A2), 'Cilium': 'none'}),
    ('ratelimit', 'local rate limit', 'L7', {'Linkerd': ('L2q-ratelimit', L2), 'Istio sidecar': ('I2q-ratelimit', I2),
                                             'Istio ambient': 'no API', 'Cilium': 'none'}),
    ('all', 'all supported policies at once', 'L7', {'Linkerd': ('L2all-all', L2), 'Istio sidecar': ('I2all-all', I2),
                                                     'Istio ambient': ('A2all-all', A2), 'Cilium': ('C2all-all', C2)}),
]
TRACED = {'L2t-trace', 'I2t-trace', 'A2t-trace', 'L2all-all', 'I2all-all', 'A2all-all'}
# the single policies each 'all' configuration combines (to compare the measured 'all' with their sum)
ALL_PARTS = {'Linkerd': ['authz', 'retry', 'log', 'trace', 'regex', 'split', 'header', 'cb', 'ratelimit'],
             'Istio sidecar': ['authz', 'log', 'trace', 'regex', 'split', 'header', 'cb', 'ratelimit'],
             'Istio ambient': ['authz', 'log', 'trace', 'regex', 'split', 'header', 'cb'],
             'Cilium': ['authz', 'log', 'metrics', 'header']}


REP2 = RES + '-rep2'
AVG = ('host_busy', 'host_raw', 'user_slice', 'sidecar_cores', 'app_cores', 'outside', 'p50_ms', 'p99_ms', 'rps',
       'host_all', 'mgmt', 'logwork', 'kernel_nocg')


def redo_dir(cfg, rate):
    """The run a point of a REDO configuration comes from: the clean one with less user.slice CPU (RES or its redo)."""
    subs = [f'{RES}/{d}' for d, cfgs in REDO if cfg in cfgs and os.path.exists(f'{RES}/{d}/{cfg}/rep1/r{rate}/summary.json')]
    if not subs:
        return RES
    runs = [(r, point(cfg, rate, r)) for r in subs + [RES]]
    clean = [(p['user_slice'], r) for r, p in runs if p is not None and not p.get('bad')]
    return min(clean)[1] if clean else subs[0]


def point(cfg, rate, res=None):
    """summary.json of one point; for a configuration also in REP2 (and res unset), the mean of the two runs; for a
    REDO configuration (and res unset), the run redo_dir picks."""
    if res is None and any(cfg in c for _, c in REDO):
        res = redo_dir(cfg, rate)
    if res is None and os.path.exists(f'{REP2}/{cfg}/rep1/r{rate}/summary.json'):
        a, b = point(cfg, rate, RES), point(cfg, rate, REP2)
        if a is None or b is None or a.get('bad') or b.get('bad'):
            return a if (a is not None and a.get('bad')) else b if (b is not None and b.get('bad')) else (a or b)
        return dict(a, **{k: (a[k] + b[k]) / 2 for k in AVG}, runs=2)
    if res is None and REPLACE and REPLACE[1](cfg):
        res = os.path.join(os.path.dirname(os.path.normpath(RES)), REPLACE[0])
    f = f'{res or RES}/{cfg}/rep1/r{rate}/summary.json'
    if not os.path.exists(f):
        return None
    s = json.load(open(f))
    sn = json.load(open(os.path.join(os.path.dirname(f), 'snap.json')))
    # host_busy: without the login sessions (the management processes stay in; hostdp.py gives the split)
    d = hostdp.split(sn, s)
    s = dict(s, host_raw=s['host_busy'], user_slice=d['user_slice'], host_all=d['host_all'], mgmt=d['mgmt'],
             host_busy=d['host_all'], logwork=d['logwork'], kernel_nocg=d['kernel_nocg'], outside=d['kernel_nocg'] + d['mgmt'])
    if s.get('dropped') or s.get('fail_rate'):
        return dict(s, bad=True)
    return s


def good(cfg, rate, res=None):
    s = point(cfg, rate, res)
    return None if s is None or s.get('bad') else s


def fit(cfg, res=None, y=lambda p: p['host_busy']):
    """(intercept cores, slope cores per req/s) of y (host busy) over FIT_RATES, or None if a point is missing/bad."""
    pts = [good(cfg, r, res) for r in FIT_RATES]
    if any(p is None for p in pts):
        return None
    xs, ys = [p['rps'] for p in pts], [y(p) for p in pts]
    mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
    b = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sum((x - mx) ** 2 for x in xs)
    return my - b * mx, b


def fit_cost(mesh, key):
    """{'d': host cores added at FIT_AT from the two lines, 'ms': CPU ms per request added} | 'text' | None."""
    pair = next(r for r in ROWS if r[0] == key)[3][mesh]
    if isinstance(pair, str):
        return pair
    if mesh == 'Istio ambient' and pair[0][:2] in ('A2', 'A3'):
        c = cost(mesh, key, FIT_AT)
        return c and {'d': c['d'], 'ms': 1000 * c['d'] / FIT_AT, 'cfg': pair[0], 'base': pair[1], 'point': True}
    y = (lambda p: p['host_busy']) if key.endswith('path') else (lambda p: p['host_busy'] - p['app_cores'])
    fa, fb = fit(pair[0], y=y), fit(pair[1], y=y)
    if fa is None or fb is None:
        return None
    d = (fa[0] + fa[1] * FIT_AT) - (fb[0] + fb[1] * FIT_AT)
    ms = 1000 * (fa[1] - fb[1])
    return {'d': d, 'ms': ms, 'cfg': pair[0], 'base': pair[1]}


def cost(mesh, key, rate):
    """{'d': cores added (path rows: host; policy rows: host - app), 'b': base host cores, 'dp50': p50 ms added, 'bp50'}
    | 'text' | None (a point dropped)."""
    row = next(r for r in ROWS if r[0] == key)
    pair = row[3][mesh]
    if isinstance(pair, str):
        return pair
    a, b = good(pair[0], rate), good(pair[1], rate)
    if a is None or b is None:
        return None
    dh, dp = a['host_busy'] - b['host_busy'], a['p50_ms'] - b['p50_ms']
    if pair[0] in TRACED:
        n0, n0t = good(N0, rate), good(N0T, rate)
        if n0 is None or n0t is None:
            return None
        dh -= n0t['host_busy'] - n0['host_busy']
        dp -= n0t['p50_ms'] - n0['p50_ms']
    dna = (a['host_busy'] - a['app_cores']) - (b['host_busy'] - b['app_cores'])
    return {'d': dh if key.endswith('path') else dna, 'dhost': dh, 'dna': dna, 'b': b['host_busy'], 'a': a['host_busy'],
            'dp50': dp, 'bp50': b['p50_ms'], 'ap50': a['p50_ms'], 'dproxy': a['sidecar_cores'] - b['sidecar_cores'],
            'dapp': a['app_cores'] - b['app_cores'], 'doutside': a['outside'] - b['outside'], 'cfg': pair[0], 'base': pair[1],
            'dlog': a['logwork'] - b['logwork'], 'dmgmt': a['mgmt'] - b['mgmt']}


NOWORK = ('authz', 'retry', 'regex', 'split', 'header', 'cb', 'ratelimit')


def noise(rate):
    """Two standard deviations of the costs of the NOWORK policies at this rate (cores), over every mesh."""
    import statistics
    v = [c['d'] for m in MESHES for k in NOWORK for c in [cost(m, k, rate)] if isinstance(c, dict)]
    return 2 * statistics.pstdev(v) if len(v) > 3 else None


def main():
    out = {}
    for rate in RATES:
        n0 = good(N0, rate)
        n0h = n0['host_busy'] if n0 else None
        out[rate] = {'no_mesh_host': n0h, 'rows': {}}
        nz = noise(rate)
        out[rate]['noise'] = nz
        print(f"\n### {rate} req/s: cores added (% of no-mesh host {n0h:.2f}) / p50 ms added; path rows host, policy rows "
              f"host - app; noise ±{nz:.2f} cores\n" if n0h else f'\n### {rate}\n')
        print('| policy | layer | ' + ' | '.join(MESHES) + ' |')
        print('|---|---|' + '---|' * len(MESHES))
        for key, label, layer, _ in ROWS:
            cells = []
            for m in MESHES:
                c = cost(m, key, rate)
                if isinstance(c, dict):
                    c['pct'] = 100 * c['d'] / n0h if n0h else None
                    out[rate]['rows'].setdefault(key, {})[m] = c
                    cells.append(f"{c['d']:+.2f} ({c['pct']:+.0f}%) / {c['dp50']:+.1f}")
                else:
                    cells.append('n/a: ' + c if isinstance(c, str) else '-')
            print(f'| {label} | {layer} | ' + ' | '.join(cells) + ' |')
        # the measured 'all' against the sum of its parts
        cells = []
        for m in MESHES:
            parts = [out[rate]['rows'].get(k, {}).get(m) for k in ALL_PARTS[m]]
            allc = out[rate]['rows'].get('all', {}).get(m)
            if allc and all(parts):
                s = sum(p['d'] for p in parts)
                out[rate].setdefault('all_vs_sum', {})[m] = {'all': allc['d'], 'sum': s}
                cells.append(f"{allc['d']:+.2f} vs {s:+.2f}")
            else:
                cells.append('-')
        print('| all at once vs sum of singles (host - app cores) | L7 | ' + ' | '.join(cells) + ' |')
    n0f = fit(N0)
    if n0f is None:     # this run has no 100 req/s points (they are in lowload/)
        json.dump(out, open(f'{RES}/ana/cost.json', 'w'), indent=1)
        return
    n0at = n0f[0] + n0f[1] * FIT_AT
    out['fit'] = {'rates': FIT_RATES, 'at': FIT_AT, 'no_mesh_at': n0at, 'no_mesh_ms_per_req': 1000 * n0f[1], 'rows': {}}
    print(f"\n### fitted over {', '.join(map(str, FIT_RATES))} req/s: cores added at {FIT_AT} (% of no mesh "
          f"{n0at:.2f}) / CPU ms per request added (no mesh host {1000 * n0f[1]:.2f} ms); path rows host, policy rows host - app\n")
    print('| policy | layer | ' + ' | '.join(MESHES) + ' |')
    print('|---|---|' + '---|' * len(MESHES))
    for key, label, layer, _ in ROWS:
        cells = []
        for m in MESHES:
            c = fit_cost(m, key)
            if isinstance(c, dict):
                c['pct'] = 100 * c['d'] / n0at
                out['fit']['rows'].setdefault(key, {})[m] = c
                cells.append(f"{c['d']:+.2f} ({c['pct']:+.0f}%) / {c['ms']:+.2f}{'*' if c.get('point') else ''}")
            else:
                cells.append('n/a: ' + c if isinstance(c, str) else '-')
        print(f'| {label} | {layer} | ' + ' | '.join(cells) + ' |')
    print(f'\n\\* point difference at {FIT_AT} req/s and that difference per request (the waypoint setting differs below {FIT_AT})')
    print('\n### repeatability: the same configuration on a fresh deployment, twice (host busy cores, run 1 / run 2; '
          'in brackets run 2 - run 1 of host, and of host - app)\n')
    print('| config | ' + ' | '.join(map(str, RATES)) + ' |')
    print('|---|' + '---|' * len(RATES))
    rep = {}
    for c in sorted(os.listdir(REP2)) if os.path.isdir(REP2) else []:
        if not os.path.isdir(f'{REP2}/{c}/rep1'):
            continue
        cells = []
        for r in RATES:
            a, b = point(c, r, RES), point(c, r, REP2)
            if a is None or b is None or a.get('bad') or b.get('bad'):
                cells.append('-'); continue
            rep.setdefault(c, {})[r] = [a['host_busy'], b['host_busy']]
            na = (b['host_busy'] - b['app_cores']) - (a['host_busy'] - a['app_cores'])
            cells.append(f"{a['host_busy']:.2f} / {b['host_busy']:.2f} ({b['host_busy'] - a['host_busy']:+.2f}, {na:+.2f})")
        print(f'| {c} | ' + ' | '.join(cells) + ' |')
    out['repeat'] = rep
    print('\n| config | fitted slope run 1 / run 2 (host CPU ms per request) |\n|---|---|')
    for c in sorted(rep):
        fa, fb = fit(c, RES), fit(c, REP2)
        if fa and fb:
            out.setdefault('repeat_slope', {})[c] = [1000 * fa[1], 1000 * fb[1]]
            print(f'| {c} | {1000 * fa[1]:.2f} / {1000 * fb[1]:.2f} ({1000 * (fb[1] - fa[1]):+.2f}) |')
    print('\n### raw: host busy / proxy cores / p50 ms / p99 ms per configuration (N0, L2, I2, A2, C2: mean of two runs)\n')
    cfgs = [N0, N0T] + sorted({x for r in ROWS for p in r[3].values() if not isinstance(p, str) for x in p} - {N0, N0T})
    print('| config | ' + ' | '.join(f'{r}' for r in RATES) + ' |')
    print('|---|' + '---|' * len(RATES))
    for c in cfgs:
        cells = []
        for r in RATES:
            s = point(c, r)
            if s is None:
                cells.append('')
            elif s.get('bad'):
                cells.append(f"drop {s.get('dropped')}")
            else:
                cells.append(f"{s['host_busy']:.2f} / {s['sidecar_cores']:.2f} / {s['p50_ms']:.1f} / {s['p99_ms']:.0f}")
        print(f'| {c} | ' + ' | '.join(cells) + ' |')
    json.dump(out, open(f'{RES}/ana/cost.json', 'w'), indent=1)


if __name__ == '__main__':
    main()
