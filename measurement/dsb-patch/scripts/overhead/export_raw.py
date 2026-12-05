#!/usr/bin/env python3
"""export_raw.py SET OUT_DIR: the measured values of every point of a measurement set, as measured (no selection, no
averaging, no derived split), into OUT_DIR/points.csv and OUT_DIR/cpu.csv. SET and its sources are those of
results/policy-20261108-smtoff/ana/export_points.py (p26: Online Boutique 26 pods, dsb: DeathStarBench hotelReservation).

points.csv, one row per point (latency1 rows have no CPU columns):
  src       the run (README: which results directory, which load generator)
  config    configuration;  wp  ambient waypoint replicas x workers ('' otherwise)
  rate      offered load (req/s), or lat1 = one request at a time
  reqs      requests completed in the latency window (k6: 13 s; wrk2: after calibration, the 6 processes summed)
  rps       completed requests per second (k6: reqs / 13 s; wrk2: each process's count / its window, summed)
  fail      failed share;  drop  requests k6 could not start
  avg, p50, p90, p99, p999, max   latency (ms)
  cpu_s     the CPU window (s);  busy  jet2 busy cores (/proc/stat);  login  user.slice cores
  pods      cores of every pod on jet2 (kubepods);  system  system.slice cores (kubelet, containerd, ...)
  app, proxy   cores of the application containers, of the mesh proxy containers ('' when a container ended inside
               the CPU window: its CPU up to the end is not in the snapshots)
  thr       the busiest proxy thread (cores)
cpu.csv, one row per point and container (and node cgroup): src, config, wp, rate, pod, container, kind, and its cores:
  cores (all), user, sys (kernel), from the cgroup's cpu.stat
  kind: app | sidecar | ztunnel | waypoint | cilium-envoy | agent (mesh node agents) | node (system.slice, user.slice)"""
import csv, glob, json, os, re, sys

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.join(os.path.dirname(HERE), 'results')
SET, OUT = sys.argv[1], sys.argv[2]
SRC = {   # results directory (under RESULTS) -> src name
    'p26': {'p26-20261111-noc6': 'policy', 'p26-20261111-noc6/load': 'load', 'p26-20261111-noc6/perf': 'perf',
            'p26-20261111-noc6-lowload-noperf': 'low', 'p26-20261111-noc6-lowload-perf': 'lowperf',
            'p26-20261111-noc6-redo': 'redo', 'p26-20261111-noc6-knee/r1': 'knee1', 'p26-20261111-noc6-knee/r2': 'knee2'},
    'dsb': {'dsb-hotel-20261112-noc6': 'policy', 'dsb-hotel-20261112-noc6/perf': 'perf', 'dsb-hotel-20261112-noc6/lowload': 'low',
            'dsb-hotel-20261112-noc6/istio-redo': 'redo-istio', 'dsb-hotel-20261112-noc6/l5d-redo': 'redo-l5d',
            'dsb-hotel-20261112-noc6/amb-redo2': 'redo-amb', 'dsb-hotel-20261112-noc6-wrk2/load': 'wrk2',
            'dsb-hotel-20261112-noc6-wrk2/l5d-knee': 'wrk2-knee'},
    'dsbp': {'dsb-choibar-l30-20261113-noc6': 'policy', 'dsb-choibar-l30-20261113-noc6/perf': 'perf',
             'dsb-choibar-l30-20261113-noc6/lowload': 'low', 'dsb-choibar-l30-20261113-noc6/load': 'load'},
}[SET]
# the sources and their ambient part directories, and the points left out: export_points.py's
_ep = open(os.path.join(RESULTS, 'policy-20261108-smtoff/ana/export_points.py')).read()
_ns = {}
exec(_ep[_ep.index('SOURCES = {'):_ep.index('rows = []')], _ns)
SOURCES, SKIP = _ns['SOURCES'][SET], _ns['SKIP'].get(SET, set())
WP = {'amb-wp-lo': '1x2', 'amb-wp-mid': '1x8', 'amb-wp-mid2': '1x8', 'amb-wp-hi': '2x4', 'amb-wp-top': '3x4',
      'amb-wp-2x4': '2x4', 'amb-wp-4x4': '4x4', 'amb-wp-6x4': '6x4'}     # dsbp's waypoint ladder
SOURCE_WP = {'dsb-hotel-20261112-noc6/amb-redo': '1x8', 'dsb-hotel-20261112-noc6/amb-redo2': '1x8'}
HZ = os.sysconf('SC_CLK_TCK')


def waypoint(path, cfg):
    if not cfg.startswith(('A2', 'A3')):
        return ''
    real = os.path.realpath(path)
    return next((v for k, v in SOURCE_WP.items() if f'/{k}/' in real), '') or next((v for k, v in WP.items() if f'/{k}/' in real), '')


def cores(a, b, dt, key='usage_usec'):
    """cores of a cgroup between the snapshots, from its cpu.stat (usage_usec: all; user_usec, system_usec: user, kernel)"""
    return (b.get(key, 0) - a.get(key, 0)) / 1e6 / dt if a and b else None


def top_thread(a, b, dt, ctrs):
    """the busiest thread of the mesh proxy containers (cores), from the per-thread CPU ticks of the snapshots"""
    top = None
    for cid, c in ctrs.items():
        if c['role'] != 'sidecar':
            continue
        ta = a.get('thr', {}).get(cid, {})
        for tid, (comm, ticks) in b.get('thr', {}).get(cid, {}).items():
            v = (ticks - ta[tid][1]) / HZ / dt if tid in ta else 0
            top = v if top is None or v > top else top
    return top


def wrk2_reqs(d):
    """wrk2 (one wrk2-<i>.txt per process): the requests its latency histograms recorded, and requests per second,
    each process's count over its recorded window (after its calibration: 10 s + 1 ms per connection of a thread), summed"""
    n, rps = 0, 0.0
    for f in sorted(glob.glob(f'{d}/wrk2-*.txt')):
        t = open(f).read()
        th, cn = map(int, re.search(r'(\d+) threads and (\d+) connections', t).groups())
        dur = float(re.search(r'requests in ([0-9.]+)s', t).group(1))
        rec = int(re.search(r'Total count\s*=\s*(\d+)', t).group(1))
        n += rec
        rps += rec / (dur - 10 - cn / th / 1000)
    return n, rps


def val(v):
    """a value exactly as measured or computed (no rounding); '' when there is none"""
    return '' if v is None else v


points, cpus = [], []
for setname, run, parts in SOURCES:
    base = f'{RESULTS}/{setname}'
    if not os.path.isdir(base):
        continue
    for part in ('',) + parts:
        b0 = os.path.join(base, part) if part else base
        if not os.path.isdir(b0):
            continue
        for cfg in sorted(c for c in os.listdir(b0) if os.path.isdir(f'{b0}/{c}/rep1')):
            if (setname, cfg) in SKIP:
                continue
            src = SRC[setname]
            l1k, l1w = f'{b0}/{cfg}/latency1/k6.json', f'{b0}/{cfg}/latency1/wrk2.json'     # wrk2.json: dsbp
            if not part and (os.path.exists(l1k) or os.path.exists(l1w)):
                k = json.load(open(l1k if os.path.exists(l1k) else l1w))
                du = k['dur']
                n1, r1 = (k['reqs']['count'], k['reqs']['count'] / 13) if os.path.exists(l1k) else (k['reqs']['recorded'], k['reqs']['rate'])
                points.append({'src': src, 'config': cfg, 'wp': waypoint(f'{b0}/{cfg}/latency1', cfg), 'rate': 'lat1',
                               'reqs': n1, 'rps': r1, 'fail': val(k.get('failed', {}).get('rate', 0)), 'drop': 0,
                               'avg': val(du.get('avg')), 'p50': val(du.get('p(50)')), 'p90': val(du.get('p(90)')),
                               'p99': val(du.get('p(99)')), 'p999': val(du.get('p(99.9)')), 'max': val(du.get('max'))})
            # r<rate> only: a point measured again keeps its earlier attempt as r<rate>.busy<k> / .connfail1 (dsbp)
            for d in sorted((p for p in glob.glob(f'{b0}/{cfg}/rep1/r*') if re.search(r'/r[0-9]+$', p)),
                            key=lambda p: int(p.rsplit('/r', 1)[1])):
                if not os.path.exists(f'{d}/summary.json'):
                    continue
                rate = int(d.rsplit('/r', 1)[1])
                k, s = json.load(open(f'{d}/k6.json')), json.load(open(f'{d}/summary.json'))
                sn, meta = json.load(open(f'{d}/snap.json')), json.load(open(f'{d}/meta.json'))
                a, b = sn['a'], sn['b']
                dt = b['t'] - a['t']
                wp = waypoint(d, cfg)
                if glob.glob(f'{d}/wrk2-*.txt'):
                    reqs, rps = wrk2_reqs(d)
                else:
                    reqs, rps = k['reqs']['count'], k['reqs']['count'] / 13
                du = k['dur']
                thr = top_thread(a, b, dt, meta['containers'])
                # a container that ended inside the CPU window (a crashed pod) has no end counter: app and proxy are unknown
                whole = all(a['cg'].get(c) and b['cg'].get(c) for c in meta['containers'])
                hb = s.get('host_busy')
                row = {'src': src, 'config': cfg, 'wp': wp, 'rate': rate, 'reqs': reqs, 'rps': rps,
                       'fail': val(k.get('failed', {}).get('rate') or 0), 'drop': (k.get('dropped') or {}).get('count', 0),
                       'avg': val(du.get('avg')), 'p50': val(du.get('p(50)')), 'p90': val(du.get('p(90)')),
                       'p99': val(du.get('p(99)')), 'p999': val(du.get('p(99.9)')), 'max': val(du.get('max')),
                       'cpu_s': val(dt), 'busy': val(hb), 'login': val(cores(a.get('user'), b.get('user'), dt)),
                       'pods': val(cores(a.get('kubepods'), b.get('kubepods'), dt)),
                       'system': val(cores(a.get('system'), b.get('system'), dt)),
                       'app': val(s.get('app_cores')) if whole else '', 'proxy': val(s.get('sidecar_cores')) if whole else '',
                       'thr': val(thr)}
                points.append(row)
                key = {'src': src, 'config': cfg, 'wp': wp, 'rate': rate}
                def split(x, y):
                    return {'cores': val(cores(x, y, dt)), 'user': val(cores(x, y, dt, 'user_usec')),
                            'sys': val(cores(x, y, dt, 'system_usec'))}
                for cid, c in meta['containers'].items():
                    if cores(a['cg'].get(cid), b['cg'].get(cid), dt) is None:
                        continue
                    kind = 'app' if c['role'] != 'sidecar' else c['kind']
                    cpus.append(dict(key, pod=c['pod'], container=c['container'], kind=kind, **split(a['cg'][cid], b['cg'][cid])))
                # the node agents: the snapshots keep their container ids only; summary.json names their kinds
                agents = sorted(set(a.get('meshctl', {})) & set(b.get('meshctl', {})))
                names = list(s.get('meshctl_cores') or {})
                for cid in agents:
                    cpus.append(dict(key, pod='-', container=names[0] if len(names) == 1 else cid[:12], kind='agent',
                                     **split(a['meshctl'][cid], b['meshctl'][cid])))
                for name, k2 in (('system.slice', 'system'), ('user.slice', 'user')):
                    if a.get(k2) and b.get(k2):
                        cpus.append(dict(key, pod='-', container=name, kind='node', **split(a[k2], b[k2])))
os.makedirs(OUT, exist_ok=True)
PCOLS = ['src', 'config', 'wp', 'rate', 'reqs', 'rps', 'fail', 'drop', 'avg', 'p50', 'p90', 'p99', 'p999', 'max',
         'cpu_s', 'busy', 'login', 'pods', 'system', 'app', 'proxy', 'thr']
with open(f'{OUT}/points.csv', 'w', newline='') as f:
    w = csv.DictWriter(f, fieldnames=PCOLS)
    w.writeheader()
    w.writerows(points)
with open(f'{OUT}/cpu.csv', 'w', newline='') as f:
    w = csv.DictWriter(f, fieldnames=['src', 'config', 'wp', 'rate', 'pod', 'container', 'kind', 'cores', 'user', 'sys'])
    w.writeheader()
    w.writerows(cpus)
print(f'points.csv {len(points)} rows, cpu.csv {len(cpus)} rows')
