#!/usr/bin/env python3
"""export_2n.py ob|dsbp RES RAW_DIR: the two-node campaign (run_2n.sh plan=run_2n-plans/<app>-main.sh, RES) as raw CSVs in
the formats of the one-node sets (DPUMesh/measurement/<app>/raw, export_figdata.py / export_raw.py), so that
measurement/plot_figs_2n.py draws the same figures; every value as computed, never rounded.

  points.csv                   every measured point (every part, repetition and redo; the busy attempts r<rate>.busy<k>
                               too, marked): latency, load generator, per node host / busy / idle / login sessions / other
                               users' pods / app / proxy CPU, the busiest proxy and application thread, the load
                               generator's CPU and link
  cpu.csv                      every container of every point: node, pod, container, role, kind, cores, user and kernel
                               cores
  load_curve.csv               input of fig_load (Fig. C) and fig_added: the point taken at each load of each line (no
                               sidecar, each mesh's L7 proxy path only and every supported policy): host CPU of both
                               nodes and of each, proxy ms per request, p50 / p99, achieved and completed req/s, drops,
                               failures, status
  load_curve_overload.csv      the first load that is not clean, the highest clean load
  host_added_over_no_sidecar.csv  input of fig_added: host CPU each mesh adds over no sidecar at the same load (both
                               nodes)
  host_policy_all_r500.csv     input of fig_policy_all (Fig. A) and fig_nodes (Fig. E), 500 req/s: no sidecar, + the L7
                               proxy path, every supported policy; per node too
  proxy_cpu_r500.csv           input of fig_alternatives (Fig. D), 500 req/s: the proxy containers' CPU by kind (user,
                               kernel), both nodes and per node
  plot_settings.csv            the settings plot_figs_2n.py reads: app_name, load_curve_p99_end_ms, load_curve_p50_end_ms,
                               fig_alternatives_xmax
What each figure draws (RAW_DIR/fig_<figure>.csv) is written by measurement/plot_figs_2n.py when it draws, not here.

Which point a load takes (the one-node rule, load_points.py):
  - up to 1,000 req/s: part1 (each configuration's fresh deployment, latency1 then 100, 250, 500, 1,000: 1,000 comes
    after lower loads, so its CPU carries no deployment warm-up). Ambient's waypoint per load: WP_LOW.
  - above 1,000: the load curve (load/) and the knee repetitions (knee/r*/), the mean of their points at that load.
  - a point whose CPU window had >= QUIET (0.3) core of login sessions + other users' pods on either node is left out
    (the runner measured such points again; the busy attempt stays as r<rate>.busy<k>).
  - a point during which an application container restarted (restarts.json; DSB: a service exits on a memcached error)
    is left out; points.csv keeps it with the number of restarts."""
import csv, glob, json, os, re, sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from wrk2rps import wrk2_rps

APP, RES, RAW = sys.argv[1], sys.argv[2].rstrip('/'), sys.argv[3]
assert APP in ('ob', 'dsbp'), APP
NODES = ('jet2', 'jet1')            # NODE_A (backends), NODE_B (frontends)
QUIET = 0.3
RATE = 500
# ambient's waypoint (replicas x workers) per load: the one-node ladder up to 1,000 req/s; above, the cheapest setting of
# LADDER whose busiest thread stays below 0.8 core in both ambient configurations and every run at that load (the rule
# of the one-node sets, load_points.py), chosen once the points are read (wp_rule)
LADDER = os.environ.get('WP_LADDER', '4x4,6x4').split(',')
WP_ABOVE = {}
WP_LOW = lambda r: '1x2' if r <= 250 else '1x8' if r <= 500 else '2x4' if r <= 1000 else WP_ABOVE.get(r, LADDER[0])
LINES = [('No sidecar', 'N0-nosidecar', None), ('Linkerd', 'L2-l7', 'L2all-all'), ('Istio sidecar', 'I2-l7', 'I2all-all'),
         ('Istio ambient', 'A2-l7', 'A2all-all'), ('Cilium', 'C2-l7', 'C2all-all')]
MESH = {'N': 'No sidecar', 'L': 'Linkerd', 'I': 'Istio sidecar', 'A': 'Istio ambient', 'C': 'Cilium'}
F = lambda x: '' if x is None else repr(float(x))
HZ = os.sysconf('SC_CLK_TCK')
os.makedirs(RAW, exist_ok=True)


def write(name, cols, rows):
    with open(f'{RAW}/{name}', 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(cols)
        w.writerows(rows)
    print(name, len(rows), 'rows')


# ---------------------------------------------------------------- every point
def points():
    out = []
    for s in glob.glob(f'{RES}/**/summary.json', recursive=True):
        d = os.path.dirname(s)
        m = re.search(r'/([^/]+)/rep1/r(\d+)(\.busy\d+)?$', d)
        if not m or any(f'/{x}/' in d for x in ('pilot', 'layout', 'check')):
            continue
        cfg, rate, busy = m.group(1), int(m.group(2)), m.group(3)
        part = os.path.relpath(d, RES).split(f'/{cfg}/rep1/')[0]
        sm, meta = json.load(open(s)), json.load(open(f'{d}/meta.json'))
        rs = json.load(open(f'{d}/restarts.json')) if os.path.exists(f'{d}/restarts.json') else {}
        b0 = rs.get('before', {})
        restarted = sum(max(0, n - b0.get(c, 0)) for c, n in rs.get('after', {}).items())
        out.append({'dir': d, 'part': part, 'cfg': cfg, 'rate': rate, 'busy_attempt': bool(busy), 's': sm, 'meta': meta,
                    'wp': meta.get('waypoint') or '', 'wp_place': meta.get('wp_place') or '', 'restarted': restarted})
    return out


def thr_max(p, node, roles):
    """the busiest thread (cores, pod/comm) of these container roles on a node, over the point's CPU window"""
    sn = json.load(open(f"{p['dir']}/snap-{node}.json"))
    a, b = sn['a'], sn['b']
    dt = b['t'] - a['t']
    best = (0.0, '')
    for cid, c in p['meta']['containers'][node].items():
        if c['role'] not in roles:
            continue
        ta, tb = a.get('thr', {}).get(cid, {}), b.get('thr', {}).get(cid, {})
        for k, t in tb.items():
            if k in ta and (t[1] - ta[k][1]) / HZ / dt > best[0]:
                best = ((t[1] - ta[k][1]) / HZ / dt, f"{c['pod']}/{t[0]}")
    return best


def row_values(p):
    s = p['s']
    w = wrk2_rps(p['dir'])      # wrk2 (dsbp): over its recorded window, as the one-node DSB sets
    rps = w[1] if w else s['rps']
    v = {'completed_rps': rps, 'achieved_rps': rps * (1 - (s['fail_rate'] or 0)), 'p50': s['p50_ms'],
         'p99': s['p99_ms'], 'dropped': s['dropped'], 'fail_rate': s['fail_rate'] or 0, 'host': s['host'],
         'proxy': s['sidecar_cores'], 'app': s['app_cores']}
    for n in NODES:
        x = s['nodes'][n]
        v[f'host_{n}'] = x['host']
        v[f'busy_{n}'] = x['host_busy']
        v[f'idle_{n}'] = x['online_cpus'] - x['host_busy']
        v[f'login_{n}'] = x['user_slice']
        v[f'other_{n}'] = x.get('other_pods_cores', 0)
        v[f'app_{n}'] = x['app_cores']
        v[f'proxy_{n}'] = x['sidecar_cores']
    v['quiet'] = all(v[f'login_{n}'] + v[f'other_{n}'] < QUIET for n in NODES)
    return v


PTS = points()
for p in PTS:
    p['v'] = row_values(p)


def wp_rule():
    """{rate: waypoint} above 1,000 req/s, from the lowest load up: the first setting of LADDER, from the largest one a lower
    load took, measured at that load whose busiest proxy thread is below 0.8 core in every run of A2-l7 and A2all-all
    there (busy attempts left out); the largest measured one otherwise. A load needs at least the setting of the loads
    below it (one setting per load range, never back down): a load where none of those was measured takes none (None,
    no ambient point there)."""
    out, hi = {}, 0
    for rate in sorted({p['rate'] for p in PTS if p['rate'] > 1000 and p['cfg'].startswith('A2')}):
        got = None
        for w in LADDER[hi:]:
            rs = [p for p in PTS if p['cfg'] in ('A2-l7', 'A2all-all') and p['rate'] == rate and p['wp'] == w and not p['busy_attempt']
                  and p['part'].startswith(('load', 'knee'))]
            if not rs:
                continue
            got = w
            top = max(max((v[0] for n in p['s']['nodes'].values() for v in n['proxy_max_thread'].values()), default=0) for p in rs)
            if top < 0.8:
                break
        out[rate] = got
        if got:
            hi = LADDER.index(got)
    return out


WP_ABOVE.update(wp_rule())
print('ambient waypoint above 1,000 req/s:', ', '.join(f'{r}:{w or "none"}' for r, w in sorted(WP_ABOVE.items())))

# points.csv and cpu.csv
cols = ['part', 'config', 'mesh', 'rate_rps', 'busy_attempt', 'quiet', 'restarted_containers', 'waypoint', 'waypoint_place', 'completed_rps', 'achieved_rps',
        'dropped', 'fail_rate', 'p50_ms', 'p99_ms', 'host_both', 'app_both', 'proxy_both']
for n in NODES:
    cols += [f'{k}_{n}' for k in ('host', 'busy', 'idle', 'login', 'other_pods', 'app', 'proxy')]
cols += ['proxy_cores_by_kind_node', 'proxy_thread_max', 'proxy_thread_where', 'app_thread_max', 'app_thread_where', 'loadgen_cores',
         'loadgen_busy', 'loadgen_rx_mbps', 'loadgen_tx_mbps', 'nic_pkts_per_req_jet2', 'nic_pkts_per_req_jet1', 'path']
rows, cpu_rows = [], []
for p in sorted(PTS, key=lambda p: (p['cfg'], p['part'], p['rate'], p['busy_attempt'])):
    s, v = p['s'], p['v']
    pt = max(((t[0], f'{t[1]}@{n}') for n in NODES for t in s['nodes'][n]['proxy_max_thread'].values()), default=(None, ''))
    at_ = max((thr_max(p, n, ('app', 'redis')) + (n,) for n in NODES), key=lambda x: x[0])
    lg = s.get('loadgen') or {}
    r = [p['part'], p['cfg'], MESH[p['cfg'][0]], p['rate'], 'yes' if p['busy_attempt'] else 'no', 'yes' if v['quiet'] else 'no',
         p['restarted'], p['wp'], p['wp_place'], F(v['completed_rps']), F(v['achieved_rps']), v['dropped'], F(v['fail_rate']), F(v['p50']),
         F(v['p99']), F(v['host']), F(v['app']), F(v['proxy'])]
    for n in NODES:
        r += [F(v[f'{k}_{n}']) for k in ('host', 'busy', 'idle', 'login', 'other', 'app', 'proxy')]
    # the app threads are recorded only by runs with OB_APP_THREADS=1 (the layout candidates); empty otherwise
    r += [json.dumps(s.get('proxy_cores_by_kind_node', {}), sort_keys=True), F(pt[0]), pt[1], F(at_[0]) if at_[1] else '',
          f'{at_[1]}@{at_[2]}' if at_[1] else '', F(lg.get('k6_cores')), F(lg.get('host_busy')), F(lg.get('nic_rx_mbps')),
          F(lg.get('nic_tx_mbps')), F(s['nodes']['jet2'].get('nic_pkts_per_req')), F(s['nodes']['jet1'].get('nic_pkts_per_req')),
          os.path.relpath(p['dir'], os.path.dirname(RES))]
    rows.append(r)
    for n in NODES:
        sn = json.load(open(f"{p['dir']}/snap-{n}.json"))
        a, b = sn['a'], sn['b']
        dt = b['t'] - a['t']
        for cid, c in p['meta']['containers'][n].items():
            grp = 'cg' if c['role'] in ('app', 'redis', 'sidecar') else c['role'] if c['role'] in ('meshctl', 'meshcp', 'other') else None
            if not grp or cid not in a.get(grp, {}) or cid not in b.get(grp, {}) or 'usage_usec' not in a[grp][cid]:
                continue
            u = lambda f: (b[grp][cid].get(f, 0) - a[grp][cid].get(f, 0)) / 1e6 / dt
            cpu_rows.append([p['part'], p['cfg'], p['rate'], 'yes' if p['busy_attempt'] else 'no', n, c['pod'], c['container'],
                             c['role'], c.get('kind') or '', F(u('usage_usec')), F(u('user_usec')), F(u('system_usec'))])
write('points.csv', cols, rows)
write('cpu.csv', ['part', 'config', 'rate_rps', 'busy_attempt', 'node', 'pod', 'container', 'role', 'kind', 'cores', 'user_cores',
                  'kernel_cores'], cpu_rows)


# ---------------------------------------------------------------- the point each load takes
def pick(cfg, rate):
    """the quiet points without container restarts a load takes: part1 up to 1,000 req/s, the load curve and knee
    repetitions above; ambient at its waypoint for that load"""
    def src(p):
        return p['part'].startswith('part1') if rate <= 1000 else p['part'].startswith(('load', 'knee'))
    return [p for p in PTS if p['cfg'] == cfg and p['rate'] == rate and not p['busy_attempt'] and src(p) and p['v']['quiet']
            and not p['restarted'] and (not p['wp'] or p['wp'] == WP_LOW(rate))]


RATES = sorted({p['rate'] for p in PTS})
KEYS = ('host', 'proxy', 'app', 'p50', 'p99', 'completed_rps', 'achieved_rps', 'dropped', 'fail_rate') \
    + tuple(f'{k}_{n}' for k in ('host', 'idle', 'proxy', 'app') for n in NODES)


def series(cfg):
    out = {}
    for rate in RATES:
        rs = pick(cfg, rate)
        if not rs:
            continue
        v = {k: sum(p['v'][k] for p in rs) / len(rs) for k in KEYS}
        v['proxy_ms'] = 1000 * v['proxy'] / v['completed_rps'] if v['completed_rps'] else None
        v['runs'] = len(rs)
        # the status vocabulary of every measurement/ set: failed (>= 5% failed), dropped (some requests dropped, < 5%
        # failed), some_failed (none dropped, 0 < failed < 5%), low_rps (under 95% of the offered rate succeeded), clean
        v['status'] = ('failed' if v['fail_rate'] >= 0.05 else 'dropped' if v['dropped'] else
                       'some_failed' if v['fail_rate'] else 'low_rps' if v['achieved_rps'] < 0.95 * rate else 'clean')
        out[rate] = v
    return out


load, over, added = [], [], []
SER = {c: series(c) for _, b, a in LINES for c in (b, a) if c}
# the loads fig_added takes: clean ones; DSB (wrk2 keeps its connections and never drops) also those where a few requests
# failed on a socket error (under 5%), as measurement/dsb-patch's fig_added
ADD_OK = lambda v: v['status'] == 'clean' or (APP == 'dsbp' and v['status'] == 'some_failed')
n0 = SER['N0-nosidecar']
for label, base, allc in LINES:
    for c, pol in ((base, 'base'), (allc, 'all')):
        if not c:
            continue
        ser = SER[c]
        for rate, v in sorted(ser.items()):
            load.append([label, c, pol, rate, F(v['host']), F(v['proxy_ms']), F(v['p50']), F(v['p99']), F(v['achieved_rps']),
                         F(v['completed_rps']), F(v['dropped']), F(v['fail_rate']), v['status'], F(v['host_jet2']), F(v['host_jet1']),
                         F(v['idle_jet2']), F(v['idle_jet1']), v['runs']])
            if label != 'No sidecar' and rate in n0 and rate >= 500 and ADD_OK(v) and ADD_OK(n0[rate]):
                added.append([label, c, pol, rate, F(v['host']), F(n0[rate]['host']), F(100 * (v['host'] - n0[rate]['host']) / n0[rate]['host']),
                              'yes' if min(v['idle_jet2'], v['idle_jet1']) <= 1.0 else 'no'])
        bad = [r for r, v in sorted(ser.items()) if v['status'] != 'clean']
        clean = [r for r, v in sorted(ser.items()) if v['status'] == 'clean']
        over.append([label, c, pol, bad[0] if bad else '', clean[-1] if clean else ''])
write('load_curve.csv', ['mesh', 'config', 'policies', 'rate_rps', 'host_cores', 'proxy_ms_per_request', 'p50_ms', 'p99_ms',
                         'achieved_rps', 'completed_rps', 'dropped', 'fail_rate', 'status', 'host_cores_jet2', 'host_cores_jet1',
                         'idle_cores_jet2', 'idle_cores_jet1', 'runs'], load)
write('load_curve_overload.csv', ['mesh', 'config', 'policies', 'first_not_clean_rps', 'highest_clean_rps'], over)
write('host_added_over_no_sidecar.csv', ['mesh', 'config', 'policies', 'rate_rps', 'mesh_host_cores', 'no_sidecar_host_cores',
                                         'added_pct_of_no_sidecar', 'a_node_15_cores_or_more'], added)


# ---------------------------------------------------------------- Fig. A: 500 req/s
def at(cfg, rate=RATE):
    rs = pick(cfg, rate)
    return rs[0] if rs else None


rows = []
b0 = at('N0-nosidecar')
for label, base, allc in LINES[1:]:
    pb, pa = at(base), at(allc)
    if not (b0 and pb and pa):
        print('Fig. A: no point for', label)
        continue
    wp = ztp = None
    kinds = pb['s'].get('proxy_cores_by_kind_node', {})
    if label == 'Istio ambient':
        wp = sum(v for k, v in kinds.items() if k.startswith('waypoint@'))
        ztp = sum(v for k, v in kinds.items() if k.startswith('ztunnel@'))
    path = pb['v']['host'] - b0['v']['host']
    r = [label, RATE, F(b0['v']['host']), F(path), F(pa['v']['host']), F(pa['v']['host'] / b0['v']['host']),
         F(pa['v']['app'] - pb['v']['app']), F(wp), F(None if wp is None else path - wp), F(ztp)]
    for n in NODES:
        r += [F(b0['v'][f'host_{n}']), F(pb['v'][f'host_{n}'] - b0['v'][f'host_{n}']), F(pa['v'][f'host_{n}'])]
    rows.append(r)
write('host_policy_all_r500.csv', ['mesh', 'rate_rps', 'no_sidecar_host_cores', 'l7_path_added_cores', 'all_policies_host_cores',
                                   'all_policies_host_x_no_sidecar', 'all_policies_app_change_cores', 'ambient_waypoint_cores',
                                   'ambient_ztunnel_cores', 'ambient_ztunnel_pod_cores']
      + [f'{k}_{n}' for n in NODES for k in ('no_sidecar_host_cores', 'l7_path_added_cores', 'all_policies_host_cores')], rows)

# ---------------------------------------------------------------- Fig. D: proxy containers by kind, 500 req/s
PASSES = {'sidecar': 2, 'ztunnel': 2, 'waypoint': 1, 'cilium-envoy': 1}
rows = []
for label, cfg in (('Istio sidecar', 'I2-l7'), ('Linkerd', 'L2-l7'), ('Istio ambient', 'A2-l7'), ('Cilium', 'C2-l7')):
    p = at(cfg)
    if not p:
        continue
    acc = {}
    for n in NODES:
        sn = json.load(open(f"{p['dir']}/snap-{n}.json"))
        a, b = sn['a'], sn['b']
        dt = b['t'] - a['t']
        for cid, c in p['meta']['containers'][n].items():
            if c['role'] != 'sidecar' or cid not in a['cg'] or cid not in b['cg'] or 'user_usec' not in a['cg'][cid]:
                continue
            o = acc.setdefault((c['kind'], n), [0.0, 0.0])
            o[0] += (b['cg'][cid]['user_usec'] - a['cg'][cid]['user_usec']) / 1e6 / dt
            o[1] += (b['cg'][cid]['system_usec'] - a['cg'][cid]['system_usec']) / 1e6 / dt
    for kind in ('sidecar', 'ztunnel', 'waypoint', 'cilium-envoy'):
        per = {n: acc[(kind, n)] for n in NODES if (kind, n) in acc}
        if per:
            rows.append([label, cfg, RATE, kind, PASSES[kind], F(sum(v[0] for v in per.values())), F(sum(v[1] for v in per.values()))]
                        + [F(per[n][0]) if n in per else '' for n in NODES] + [F(per[n][1]) if n in per else '' for n in NODES])
write('proxy_cpu_r500.csv', ['mesh', 'config', 'rate_rps', 'proxy', 'passes_per_call', 'user_cores', 'kernel_cores']
      + [f'user_cores_{n}' for n in NODES] + [f'kernel_cores_{n}' for n in NODES], rows)

# ---------------------------------------------------------------- conditions.csv, plot_settings.csv
# the waypoint above 1,000 req/s as ranges ("4x4 at 1,250-3,500, 6x4 from 3,750")
_rng = []
for r, w in sorted((r, w) for r, w in WP_ABOVE.items() if w):
    if _rng and _rng[-1][0] == w:
        _rng[-1][2] = r
    else:
        _rng.append([w, r, r])
WP_TEXT = ', '.join((f'{w} from {a:,}' if i == len(_rng) - 1 else f'{w} at {a:,}-{b:,}') for i, (w, a, b) in enumerate(_rng)) or LADDER[0]
part1 = [p for p in PTS if p['part'].startswith('part1')]
pods = {}
any_meta = (part1 or PTS)[0]['meta'] if PTS else {}
for n in NODES:
    for c in any_meta.get('containers', {}).get(n, {}).values():
        if c['role'] in ('app', 'redis') and c['ns'] in ('boutique', 'hotel'):
            svc = re.sub(r'(-[0-9a-f]{8,10}-[0-9a-z]{5}|-\d+)$', '', c['pod'])
            pods.setdefault((svc, n), set()).add(c['pod'])
N = lambda n: sum(len(v) for (s, nn), v in pods.items() if nn == n)
lg = next((p['s'].get('loadgen') for p in PTS if p['s'].get('loadgen')), {}) or {}
# the 1-replica waypoints' node (part 1): a = NODE_A (jet2, backends), b = NODE_B (jet1, frontends)
_wpl1 = {p['wp_place'] for p in part1 if p['wp'] in ('1x2', '1x8')}
assert len(_wpl1) <= 1, _wpl1
WPL1_NODE = {'a': 'jet2', 'b': 'jet1'}.get(next(iter(_wpl1), 'b'))
COMMON = [
    ['node_backend', 'jet2: Intel Xeon 6515P, 16 cores, Ubuntu 24.04, kernel 6.8.0-146'],
    ['node_frontend', 'jet1: Intel Xeon 6515P, 16 cores, Ubuntu 24.04, kernel 6.8.0-147'],
    ['node_loadgen', 'rapids4: Intel Xeon Gold 6554S, 36 cores (one thread per core), Ubuntu 22.04, kernel 5.15.0-194; '
                     'core clock fixed at 2.2 GHz, turbo off; 1 Gbit/s link to jet1'],
    ['on_backend', f'every application pod but the frontends ({N("jet2")} pods), mesh data plane on that node, Kubernetes control plane'],
    ['on_frontend', f'the frontends ({N("jet1")} pods), mesh data plane on that node, mesh control planes (Linkerd, istiod, '
                    'cilium-operator, OpenTelemetry collector)'],
    ['load_path', 'load generator -> jet1 (kube-proxy, the frontend Services\' ClusterIPs) -> frontends on jet1 -> backends on jet2 '
                  '(flannel host-gw, 200 Gbit/s BlueField PF0 link)'],
    ['cpu', 'jet2 and jet1: 2.3 GHz fixed, turbo off, uncore 2.2/2.5 GHz fixed, SMT off, C6/C6P off'],
    ['kubernetes', '1.34.11, flannel host-gw'],
    ['linkerd', 'edge-26.8.4, proxy 1 worker'],
    ['istio_sidecar', '1.31.1, concurrency 1'],
    ['istio_ambient', f'1.31.1, ztunnel 8 workers on each node; waypoint (replicas x workers) 1x2 (<=250 req/s) and 1x8 (500) on '
                      f'{WPL1_NODE}, 2x4 (1000) and above {WP_TEXT}, half on each node'],
    ['cilium', '1.20.4 on both nodes, cilium-envoy 16 workers per node, L7 proxy path only without access log'
               + (', cilium-envoy CPU request 4 cores (as measurement/dsb-patch)' if APP == 'dsbp' else '')],
    ['deployment', 'fresh per configuration'],
    ['host_cpu', '/proc/stat busy - user.slice, per node; host = jet2 + jet1'],
    ['redo', 'a point with >= 0.3 core of login sessions + other users\' pods on either node in its CPU window: measured again '
             '(the busy attempt kept as r<rate>.busy<k>)'],
    ['restarts', 'a point during which an application container restarted: left out of the figures (points.csv keeps it, '
                 'restarted_containers)'],
]
APPENV = {
    'ob': [['app', 'Online Boutique v0.10.7, from source'], ['app_cpu', 'request 100m (redis 70m), no limit'],
           ['recommendation_workers', '40'],
           ['load', 'k6 on rapids4 (CPUs 0-35), open loop, locustfile mix, VUs max(64, 0.5 x rate) per scenario'],
           ['window', '2 s warm-up + 13 s; CPU 2.5-10 s']],
    'dsbp': [['app', 'DeathStarBench hotelReservation, choibar fork 0c51ca2, its Dockerfile and helm chart (as measurement/dsb-patch)'],
             ['load_wrk2', 'wrk2 on rapids4 (built there from the same source as jet1\'s), mixed-workload_type_1.lua (unchanged), '
                           '6 processes to the frontend Service, -t 12 in all, connections max(64, 0.5 x rate), -D exp'],
             ['latency1', 'wrk2 -t 1 -c 1 -R 20, 30 s recorded'],
             ['window_wrk2', '10 s calibration + 13 s recorded; CPU 7.5 s from 0.5 s after the calibration']],
}[APP]
PODROWS = [[f'pods_{s}_{n}', len(v)] for (s, n), v in sorted(pods.items())] + [[f'pods_total_{n}', N(n)] for n in NODES] \
    + [['pods_total', N('jet2') + N('jet1')]]
write('conditions.csv', ['key', 'value'], COMMON + APPENV + PODROWS)
# plot_settings.csv: only the keys plot_figs_2n.py reads (the figures hold no caption or note text)
NAME = {'ob': 'Online Boutique', 'dsbp': 'hotelReservation'}[APP]
FIG = [['app_name', NAME],
       ['load_curve_p99_end_ms', os.environ.get('P99_END_MS', '1000')], ['load_curve_p50_end_ms', os.environ.get('P50_END_MS', '500')],
       ['fig_alternatives_xmax', os.environ.get('FIGD_XMAX', '5.0')]]
write('plot_settings.csv', ['key', 'value'], FIG)
