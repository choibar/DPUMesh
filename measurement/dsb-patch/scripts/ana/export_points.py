#!/usr/bin/env python3
"""export_points.py OUT_DIR SET [SOURCE ...]: one CSV row per measured point, from the runs' summary.json / snap.json / k6.json.

SET (the sources: SOURCES below):
  on    jet2 C-states default (C6 on): policy-20261108-smtoff (+ -rep2, -rep3), highload-20261109-smtoff,
        load-20261109-c6on, lowload-20261109-c6on-noperf, load-20261109-c6on-amb2. Also perf_split.csv (the proxy-CPU breakdown at 500 req/s).
  off   jet2 C6/C6P off: lowload-20261109-smtoff-noc6, policy-20261109-noc6 (+ load/, perf/),
        lowload-20261109-noc6-noperf.
  p26   the same with Online Boutique at 26 pods; dsb  DeathStarBench hotelReservation, 25 pods (dsb-hotel-20261112-noc6).
  SOURCE        only these source directories.
Columns:
  set           the source directory under mesh-bench/results;
  run           1, 2 (policy -rep2), 3 (policy -rep3);
  config;
  waypoint      ambient's waypoint replicas x workers for that point, else empty;
  rate          the offered req/s, or 'latency1' (one request at a time);
  rps           completed requests per second (k6: completed / 13 s; wrk2: the requests its latency histograms recorded,
                after its calibration, / that window's length, summed over the wrk2 processes);
  p50_ms, p99_ms;
  dropped, fail_rate;
  host_raw      jet2 busy cores (/proc/stat);
  user_slice    the login sessions' cores over the same window;
  host          host_raw - user_slice: the value every report uses;
  mgmt          management, part of host: system.slice (containerd, kubelet, other services) + the pods that are
                neither app nor proxy (Kubernetes control plane, coredns, kube-proxy, flannel, mesh agents) (overhead/hostdp.py);
  logwork       containerd + mesh agents (cilium-agent, istio-cni), part of mgmt: the processes that also carry
                per-request logs and events;
  app           the Online Boutique containers' cores;
  proxy         the mesh proxies' cores;
  outside       host - app - proxy;
  max_thread_core, max_thread   the busiest proxy thread;
  perf_in_latency  yes when perf record ran at 10-14.5 s of the point, inside k6's latency window (2-15 s) (a perf
                   file in the point's directory); latency1 points never run perf.
For a point that ran twice in policy-20261108-smtoff (user.slice bursts), the run that policy_cost.py uses
(<config>/points.json) is the one exported."""
import csv, glob, json, os, re, sys
sys.path.insert(0, '/home/jukebox/microservices-demo/mesh-bench/overhead')
import hostdp

RESULTS = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
OUT, SET = sys.argv[1], sys.argv[2]
WP = {'amb-wp-lo': '1x2', 'amb-wp-mid': '1x8', 'amb-wp-mid2': '1x8', 'amb-wp-hi': '2x4', 'amb-wp-top': '3x4',
      # dsbp's load curve: the waypoint ladder (dsb-choibar/chain-dsb.sh)
      'amb-wp-2x4': '2x4', 'amb-wp-4x4': '4x4', 'amb-wp-6x4': '6x4'}
# sources run at one waypoint setting outside an amb-wp-* directory (chain-remeasure.sh)
SOURCE_WP = {'load-20261109-c6on-amb2': '2x4', 'dsb-hotel-20261112-noc6/amb-redo': '1x8', 'dsb-hotel-20261112-noc6/amb-redo2': '1x8'}
COLS = ['set', 'run', 'config', 'waypoint', 'rate', 'perf_in_latency', 'rps', 'p50_ms', 'p99_ms', 'dropped', 'fail_rate',
        'host_raw', 'user_slice', 'host', 'mgmt', 'logwork', 'app', 'proxy', 'outside', 'max_thread_core', 'max_thread']


def waypoint(path, cfg):
    if not cfg.startswith(('A2', 'A3')):
        return ''
    real = os.path.realpath(path)
    src = next((v for k, v in SOURCE_WP.items() if f'/{k}/' in real), '')
    return src or next((v for k, v in WP.items() if f'/{k}/' in real), '')


def wrk2_rps(d):
    """a wrk2 point (one wrk2-<i>.txt per process): requests per second over the recorded window, i.e. after each
    thread's calibration (10 s + 1 ms per connection of a thread), the window the CPU and latency come from"""
    total = 0.0
    for f in sorted(glob.glob(f'{d}/wrk2-*.txt')):
        t = open(f).read()
        th, cn = map(int, re.search(r'(\d+) threads and (\d+) connections', t).groups())
        dur = float(re.search(r'requests in ([0-9.]+)s', t).group(1))
        rec = int(re.search(r'Total count\s*=\s*(\d+)', t).group(1))
        total += rec / (dur - 10 - cn / th / 1000)
    return total


def top_thread(d, n):
    """the busiest mesh proxy thread [cores, pod/thread], from the per-thread CPU ticks of the snapshots"""
    a, b = n['a'], n['b']
    dt, hz, top = b['t'] - a['t'], os.sysconf('SC_CLK_TCK'), None
    for cid, c in json.load(open(f'{d}/meta.json'))['containers'].items():
        if c['role'] != 'sidecar':
            continue
        ta = a.get('thr', {}).get(cid, {})
        for tid, (comm, ticks) in b.get('thr', {}).get(cid, {}).items():
            v = (ticks - ta[tid][1]) / hz / dt if tid in ta else 0
            if top is None or v > top[0]:
                top = [v, f"{c['pod']}/{comm}"]
    return top


def point(setname, run, base, cfg, rate):
    d = f'{base}/{cfg}/rep1/r{rate}'
    if not os.path.exists(f'{d}/summary.json'):
        return None
    s, n = json.load(open(f'{d}/summary.json')), json.load(open(f'{d}/snap.json'))
    u = (n['b']['user']['usage_usec'] - n['a']['user']['usage_usec']) / 1e6 / (n['b']['t'] - n['a']['t']) if 'user' in n['a'] else 0.0
    top = top_thread(d, n)
    # a container that ended inside the CPU window (a crashed pod) has no end counter: app and proxy CPU are unknown there
    ctrs = json.load(open(f'{d}/meta.json'))['containers']
    whole = all(n['a']['cg'].get(c) and n['b']['cg'].get(c) for c in ctrs)
    dp = hostdp.split(n, s)
    host = dp['host_all']
    perf = 'yes' if os.path.exists(f'{d}/perf.txt.gz') or os.path.exists(f'{d}/perf.data') else 'no'
    rps = wrk2_rps(d) if glob.glob(f'{d}/wrk2-*.txt') else s['rps']
    return {'set': setname, 'run': run, 'config': cfg, 'waypoint': waypoint(d, cfg), 'rate': rate, 'perf_in_latency': perf, 'rps': rps,
            'p50_ms': s['p50_ms'], 'p99_ms': s['p99_ms'] if s.get('p99_ms') is not None else '',
            'dropped': s.get('dropped', 0), 'fail_rate': s.get('fail_rate', 0), 'host_raw': s['host_busy'],
            'user_slice': u, 'host': host, 'mgmt': dp['mgmt'],
            'logwork': dp['logwork'], 'app': s['app_cores'] if whole else '',
            'proxy': s['sidecar_cores'] if whole else '', 'outside': host - s['app_cores'] - s['sidecar_cores'] if whole else '',
            'max_thread_core': top[0] if top else '', 'max_thread': top[1] if top else ''}


def latency1(setname, run, base, cfg):
    f = f'{base}/{cfg}/latency1/k6.json'
    w = f'{base}/{cfg}/latency1/wrk2.json'      # dsbp: one wrk2 connection (run_mi.py latency1_wrk2)
    if not os.path.exists(f) and not os.path.exists(w):
        return None
    k = json.load(open(f if os.path.exists(f) else w))
    rps = k['reqs']['count'] / 13 if os.path.exists(f) else k['reqs']['rate']
    return {'set': setname, 'run': run, 'config': cfg, 'waypoint': waypoint(f'{base}/{cfg}/latency1', cfg), 'rate': 'latency1', 'perf_in_latency': 'no',
            'rps': rps, 'p50_ms': k['dur']['p(50)'], 'p99_ms': k['dur']['p(99)'],
            'dropped': 0, 'fail_rate': k.get('failed', {}).get('rate', 0)}


def configs(base):
    return sorted(c for c in os.listdir(base) if os.path.isdir(f'{base}/{c}/rep1'))


def rates(base, cfg):
    # r<rate> only: a point measured again keeps its earlier attempt as r<rate>.busy<k> / r<rate>.connfail1 (dsbp)
    return sorted(int(r[1:]) for r in os.listdir(f'{base}/{cfg}/rep1') if re.fullmatch(r'r[0-9]+', r))


def dump(rows, name):
    with open(os.path.join(OUT, name), 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=COLS)
        w.writeheader()
        for r in rows:
            if r:
                w.writerow(r)
    print(name, sum(1 for r in rows if r), 'rows')


os.makedirs(OUT, exist_ok=True)
# (source, run, unmerged ambient part directories that hold points of their own)
SOURCES = {
    'on': [('policy-20261108-smtoff', 1, ()), ('policy-20261108-smtoff-rep2', 2, ()), ('policy-20261108-smtoff-rep3', 3, ()),
           ('highload-20261109-smtoff', 1, ('amb-wp-hi', 'amb-wp-top')), ('load-20261109-c6on', 1, ('amb-wp-hi', 'amb-wp-top')),
           ('lowload-20261109-c6on-noperf', 1, ()), ('load-20261109-c6on-amb2', 1, ())],
    'off': [('lowload-20261109-smtoff-noc6', 1, ()), ('policy-20261109-noc6', 1, ()),
            ('policy-20261109-noc6/load', 1, ('amb-wp-hi', 'amb-wp-top')), ('policy-20261109-noc6/perf', 1, ()),
            ('lowload-20261109-noc6-noperf', 1, ()),
            # 11-10: every Linkerd measurement again, with Linkerd's control plane moved from jet2 to jet1
            ('policy-20261110-noc6-l5dcp', 1, ()), ('policy-20261110-noc6-l5dcp/lowload', 1, ()),
            ('policy-20261110-noc6-l5dcp/load', 1, ()), ('policy-20261110-noc6-l5dcp/perf', 1, ())],
    # 2026-11-11: the C_off campaign again with 26 pods (productcatalog 3, recommendation 8, currency 2; chain-p26.sh)
    'p26': [('p26-20261111-noc6-lowload-perf', 1, ()), ('p26-20261111-noc6', 1, ()),
            ('p26-20261111-noc6/load', 1, ('amb-wp-hi', 'amb-wp-top')), ('p26-20261111-noc6/perf', 1, ()),
            ('p26-20261111-noc6-lowload-noperf', 1, ()),
            # points measured again because the login sessions used 0.3 core or more in their CPU window
            ('p26-20261111-noc6-redo', 2, ('amb-wp-hi', 'amb-wp-top')),
            # each load curve's knee two more times (chain-p26k.sh, stopped after two repetitions)
            ('p26-20261111-noc6-knee/r1', 3, ('amb-wp-hi',)), ('p26-20261111-noc6-knee/r2', 4, ('amb-wp-hi',))],
    # 2026-11-12: the same campaign on DeathStarBench hotelReservation, 25 pods (mesh-bench/dsb/chain-dsb.sh); run 2 =
    # configurations measured again on fresh deployments (layout/redo1.txt)
    'dsb': [('dsb-hotel-20261112-noc6', 1, ()),
            ('dsb-hotel-20261112-noc6/perf', 1, ()), ('dsb-hotel-20261112-noc6/lowload', 1, ()),
            ('dsb-hotel-20261112-noc6/istio-redo', 2, ()), ('dsb-hotel-20261112-noc6/amb-redo', 2, ()),
            ('dsb-hotel-20261112-noc6/l5d-redo', 2, ()), ('dsb-hotel-20261112-noc6/amb-redo2', 3, ()),
            # the load curves with DeathStarBench's wrk2 (run 4)
            ('dsb-hotel-20261112-noc6-wrk2/load', 4, ('amb-wp-hi', 'amb-wp-top')),
            # Linkerd L7's wrk2 curve again between 4,500 and 4,750 req/s, 50 req/s steps (run 5)
            ('dsb-hotel-20261112-noc6-wrk2/l5d-knee', 5, ())],
    # 2026-11-12/13: DeathStarBench hotelReservation as the choibar fork deploys it (youngmin's patches; its helm chart,
    # consul, jaeger), 30 pods (k6 layout: ../dsb-choibar-layout-20261112-noc6); every load is wrk2
    # (mesh-bench/dsb-choibar/chain-dsb.sh); run 2 = points measured again on fresh deployments (busy-points)
    'dsbp': [('dsb-choibar-l30-20261113-noc6', 1, ()), ('dsb-choibar-l30-20261113-noc6/perf', 1, ()),
             ('dsb-choibar-l30-20261113-noc6/lowload', 1, ()),
             ('dsb-choibar-l30-20261113-noc6/load', 1, ('amb-wp-2x4', 'amb-wp-4x4', 'amb-wp-6x4'))],
}
SOURCES['unfixed'], SOURCES['fixed'] = SOURCES['on'], SOURCES['off']
# points left out: dsb, the first Istio sidecar phase's configurations whose services had exited (a policy applied after
# the services started; measured again in istio-redo)
SKIP = {'dsb': {('dsb-hotel-20261112-noc6', c) for c in ('I1n-l4-notls', 'I2n-l7-notls', 'I2l-log')}}
rows = []
for setname, run, parts in SOURCES[SET]:
    if sys.argv[3:] and setname not in sys.argv[3:]:
        continue
    base = f'{RESULTS}/{setname}'
    if not os.path.isdir(base):
        continue
    for part in ('',) + parts:
        b = os.path.join(base, part) if part else base
        if not os.path.isdir(b):
            continue
        for cfg in configs(b):
            if (setname, cfg) in SKIP.get(SET, ()):
                continue
            if not part:
                rows.append(latency1(setname, run, b, cfg))
            rows += [point(setname, run, b, cfg, r) for r in rates(b, cfg)]
dump(rows, 'points.csv')
if SET in ('on', 'unfixed'):
    ps = json.load(open(f'{RESULTS}/policy-20261108-smtoff/ana/perf_split.json'))
    keys = ['kernel', 'l7_parsing', 'other', 'l7_policy', 'telemetry', 'mtls', 'outside_of_all']
    with open(os.path.join(OUT, 'perf_split.csv'), 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(['config'] + keys)
        for cfg, v in ps.items():
            if isinstance(v, dict):
                w.writerow([cfg] + [v.get(k, 0) for k in keys])
    print('perf_split.csv', len(ps), 'configs')
