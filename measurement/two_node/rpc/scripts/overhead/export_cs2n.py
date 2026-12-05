#!/usr/bin/env python3
"""export_cs2n.py RES RAW_DIR: the two-node client/server campaign (run_cs2n.sh, RES) as raw CSVs
(DPUMesh/measurement/two_node/rpc/raw); every value as computed, never rounded.

  points.csv                   every measured point of every phase (busy attempts r<rate>.busy<k> too, marked): rate
                               held, latency, errors, per node host / busy / idle / login sessions / other users' pods /
                               app / proxy / node agents / control-plane CPU, the proxies' CPU per kind and node, the
                               busiest proxy and application thread, the packets and Mbit/s on each node's network device
  cpu.csv                      every container of every point: node, pod, container, role, kind, cores, user and kernel
                               cores
  load_curve.csv               input of fig_load (Fig. L) and the report's tables: every configuration x size x load of
                               phase 1 (one call at a time too), in_figures, host CPU and what it adds over no sidecar
  host_policy_all_r5000.csv    input of fig_policy_all (Fig. A), 5,000 calls/s: no sidecar, L7 proxy path only, every
                               supported policy, per node
  host_added_by_node_r5000.csv input of fig_nodes (Fig. E), 5,000 calls/s: the L7 proxy path's added host CPU per node,
                               in parts
What each figure draws (RAW_DIR/fig_<figure>.csv) is written by measurement/plot_figs_cs2n.py when it draws, not here.

Point directories: RES/<part>/<config>/s<size>/r<rate>[.busy<k>]; part is the results subdirectory (check, cap/s<N>,
wp/amb-<place>-<RxW>, main, main/amb-<place>-<RxW>, ...)."""
import csv, glob, json, os, re, sys

RES, RAW = sys.argv[1].rstrip('/'), sys.argv[2]
NODES = ('jet2', 'jet1')            # server node, client node
QUIET = 0.3
MESH = {'N': 'No sidecar', 'L': 'Linkerd', 'I': 'Istio sidecar', 'A': 'Istio ambient', 'C': 'Cilium'}
F = lambda x: '' if x is None else repr(float(x))
os.makedirs(RAW, exist_ok=True)


def write(name, cols, rows):
    with open(f'{RAW}/{name}', 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(cols)
        w.writerows(rows)
    print(name, len(rows), 'rows')


def points():
    out = []
    for s in glob.glob(f'{RES}/**/summary.json', recursive=True):
        d = os.path.dirname(s)
        m = re.search(r'/([^/]+)/s(\d+)/r(one|\d+)(\.busy\d+)?$', d)
        if not m or '.failed' in d:
            continue
        cfg, size, rate, busy = m.group(1), int(m.group(2)), m.group(3), m.group(4)
        part = os.path.relpath(d, RES).split(f'/{cfg}/s{size}/')[0]
        sm, meta = json.load(open(s)), json.load(open(f'{d}/meta.json'))
        rs = json.load(open(f'{d}/restarts.json')) if os.path.exists(f'{d}/restarts.json') else {}
        b0 = rs.get('before', {})
        restarted = sum(max(0, n - b0.get(c, 0)) for c, n in rs.get('after', {}).items())
        out.append({'dir': d, 'part': part, 'cfg': cfg, 'size': size, 'rate': rate, 'busy_attempt': bool(busy), 's': sm,
                    'meta': meta, 'restarted': restarted})
    return out


def main():
    pts = points()
    cols = ['part', 'config', 'mesh', 'size_bytes', 'rate_cps', 'busy_attempt', 'quiet', 'restarted_containers', 'servers',
            'clients', 'conns_per_client', 'waypoint', 'waypoint_place', 'achieved_cps', 'rate_ratio', 'calls', 'errors',
            'fail_rate', 'p50_ms', 'p90_ms', 'p99_ms', 'p999_ms', 'avg_ms', 'min_ms', 'max_ms', 'host_both', 'app_both', 'proxy_both']
    for n in NODES:
        cols += [f'{k}_{n}' for k in ('host', 'busy', 'idle', 'login', 'other_pods', 'app', 'proxy', 'node_agents', 'control_plane')]
    cols += ['proxy_cores_by_kind_node', 'proxy_thread_max', 'proxy_thread_where', 'app_thread_max', 'app_thread_where']
    for n in NODES:
        cols += [f'nic_pkts_per_call_{n}', f'nic_rx_mbps_{n}', f'nic_tx_mbps_{n}']
    cols += ['path']
    rows, cpu_rows = [], []
    key = lambda p: (p['part'], p['cfg'], p['size'], -1 if p['rate'] == 'one' else int(p['rate']), p['busy_attempt'])
    for p in sorted(pts, key=key):
        s, meta = p['s'], p['meta']
        nd = s['nodes']
        quiet = all(nd[n]['user_slice'] + nd[n].get('other_pods_cores', 0) < QUIET for n in NODES)
        pt = max(((t[0], f'{t[1]}@{n}') for n in NODES for t in nd[n]['proxy_max_thread'].values()), default=(None, ''))
        at = max(((nd[n]['app_thread_max'][0], f"{nd[n]['app_thread_max'][1]}@{n}") for n in NODES
                  if nd[n].get('app_thread_max') and nd[n]['app_thread_max'][1]), default=(None, ''))
        r = [p['part'], p['cfg'], MESH[p['cfg'][0]], p['size'], p['rate'], 'yes' if p['busy_attempt'] else 'no',
             'yes' if quiet else 'no', p['restarted'], len(meta.get('servers', [])), len(meta.get('clients', [])),
             s.get('conns_per_client'), meta.get('waypoint') or '', meta.get('wp_place') or '', F(s['rps']), F(s.get('rps_ratio')),
             s['calls'], s['errors'], F(s['fail_rate']), F(s['p50_ms']), F(s['p90_ms']), F(s['p99_ms']), F(s['p999_ms']),
             F(s['avg_ms']), F(s['min_ms']), F(s['max_ms']), F(s['host']), F(s['app_cores']), F(s['sidecar_cores'])]
        for n in NODES:
            x = nd[n]
            r += [F(x['host']), F(x['host_busy']), F(x['online_cpus'] - x['host_busy']), F(x['user_slice']),
                  F(x.get('other_pods_cores', 0)), F(x['app_cores']), F(x['sidecar_cores']),
                  F(sum(x['meshctl_cores'].values())), F(sum(x['meshcp_cores'].values()))]
        r += [json.dumps(s.get('proxy_cores_by_kind_node', {}), sort_keys=True), F(pt[0]), pt[1], F(at[0]), at[1]]
        for n in NODES:
            r += [F(nd[n].get('nic_pkts_per_call')), F(nd[n].get('nic_rx_mbps')), F(nd[n].get('nic_tx_mbps'))]
        r += [os.path.relpath(p['dir'], os.path.dirname(RES))]
        rows.append(r)
        for n in NODES:
            sn = json.load(open(f"{p['dir']}/snap-{n}.json"))
            a, b = sn['a'], sn['b']
            dt = b['t'] - a['t']
            for cid, c in meta['containers'][n].items():
                grp = 'cg' if c['role'] in ('app', 'redis', 'sidecar') else c['role'] if c['role'] in ('meshctl', 'meshcp', 'other') else None
                if not grp or cid not in a.get(grp, {}) or cid not in b.get(grp, {}) or 'usage_usec' not in a[grp][cid]:
                    continue
                u = lambda f: (b[grp][cid].get(f, 0) - a[grp][cid].get(f, 0)) / 1e6 / dt
                cpu_rows.append([p['part'], p['cfg'], p['size'], p['rate'], 'yes' if p['busy_attempt'] else 'no', n, c['pod'],
                                 c['container'], c['role'], c.get('kind') or '', F(u('usage_usec')), F(u('user_usec')), F(u('system_usec'))])
    write('points.csv', cols, rows)
    write('cpu.csv', ['part', 'config', 'size_bytes', 'rate_cps', 'busy_attempt', 'node', 'pod', 'container', 'role', 'kind',
                      'cores', 'user_cores', 'kernel_cores'], cpu_rows)
    figures(pts)


# ---------------------------------------------------------------- the figures' data (phase 1 only)
LINES = [('No sidecar', 'N0-nosidecar', None), ('Linkerd', 'L2-l7', 'L2all-all'), ('Istio sidecar', 'I2-l7', 'I2all-all'),
         ('Istio ambient', 'A2-l7', 'A2all-all'), ('Cilium', 'C2-l7', 'C2all-all')]
RATES = (1000, 2500, 5000, 10000)
FIG_A_RATE = 5000


def usable(p):
    """a phase 1 point the figures may use: quiet CPU window, no container restart, no failed call, the rate held"""
    s = p['s']
    held = p['rate'] == 'one' or (s.get('rps_ratio') or 0) >= 0.99
    return s['errors'] == 0 and held and not p['restarted']


def figures(pts):
    main = {}
    for p in pts:
        if not p['part'].startswith('main') or p['busy_attempt']:
            continue
        nd = p['s']['nodes']
        if not all(nd[n]['user_slice'] + nd[n].get('other_pods_cores', 0) < QUIET for n in NODES):
            continue
        key = (p['cfg'], p['size'], p['rate'])
        assert key not in main, f'two phase 1 points for {key}: {main[key]["dir"]} {p["dir"]}'
        main[key] = p
    sizes = sorted({k[1] for k in main})
    excluded = []

    def get(cfg, size, rate):
        p = main.get((cfg, size, str(rate)))
        if p is None:
            return None
        if not usable(p):
            excluded.append(f"{cfg} {size} B {rate}: {p['s']['errors']} errors, {100 * (p['s'].get('rps_ratio') or 0):.1f}% of the rate"
                            + (f", {p['restarted']} restarts" if p['restarted'] else ''))
            return None
        return p

    def comp(p, n):
        """one node's host CPU in parts: app, proxy (sidecars, ztunnel, waypoint, cilium-envoy), node agents and mesh
        control plane, the rest (kernel outside the containers, containerd, kubelet, Kubernetes control plane)"""
        x = p['s']['nodes'][n]
        agents = sum(x['meshctl_cores'].values()) + sum(x['meshcp_cores'].values())
        return {'host': x['host'], 'app': x['app_cores'], 'proxy': x['sidecar_cores'], 'agents': agents,
                'rest': x['host'] - x['app_cores'] - x['sidecar_cores'] - agents}

    # load_curve.csv: every configuration, size and load
    rows = []
    for mesh, l7, al in LINES:
        for cfg in [c for c in (l7, al) if c]:
            for size in sizes:
                for rate in ('one',) + RATES:
                    p = main.get((cfg, size, str(rate)))
                    if p is None:
                        continue
                    s = p['s']
                    n0 = get('N0-nosidecar', size, rate) if rate != 'one' else None
                    ok = usable(p)
                    rows.append([cfg, mesh, size, rate, 'yes' if ok else 'no', F(s['rps']), F(s.get('rps_ratio')), s['errors'],
                                 F(s['p50_ms']), F(s['p99_ms']), F(s['host'])] +
                                [F(s['nodes'][n]['host']) for n in NODES] +
                                [F(s['host'] - n0['s']['host']) if n0 and ok else ''] +
                                [F(s['nodes'][n]['host'] - n0['s']['nodes'][n]['host']) if n0 and ok else '' for n in NODES] +
                                [F(s['host'] / s['rps'] * 1e6) if s['rps'] else '', p['meta'].get('waypoint') or '',
                                 p['meta'].get('wp_place') or '', os.path.relpath(p['dir'], os.path.dirname(RES))])
    write('load_curve.csv', ['config', 'mesh', 'size_bytes', 'rate_cps', 'in_figures', 'achieved_cps', 'rate_ratio', 'errors',
                             'p50_ms', 'p99_ms', 'host_both'] + [f'host_{n}' for n in NODES] + ['added_both'] +
          [f'added_{n}' for n in NODES] + ['host_us_per_call', 'waypoint', 'waypoint_place', 'path'], rows)

    # host_policy_all_r5000.csv (Fig. A) and host_added_by_node_r5000.csv (Fig. E) at FIG_A_RATE
    a_rows, e_rows = [], []
    for size in sizes:
        n0 = get('N0-nosidecar', size, FIG_A_RATE)
        for mesh, l7, al in LINES[1:]:
            pl, pa = get(l7, size, FIG_A_RATE), get(al, size, FIG_A_RATE)
            if not n0:
                continue
            r = [size, mesh, FIG_A_RATE, F(n0['s']['host'])] + [F(n0['s']['nodes'][n]['host']) for n in NODES]
            for p in (pl, pa):
                r += ([F(p['s']['host'])] + [F(p['s']['nodes'][n]['host'] - n0['s']['nodes'][n]['host']) for n in NODES]
                      if p else ['', '', ''])
            r += [pl['meta'].get('waypoint') or '' if pl else '', pa['meta'].get('waypoint') or '' if pa else '']
            a_rows.append(r)
            if pl:
                for n in NODES:
                    c, c0 = comp(pl, n), comp(n0, n)
                    e_rows.append([size, mesh, FIG_A_RATE, n] + [F(c[k] - c0[k]) for k in ('host', 'app', 'proxy', 'agents', 'rest')]
                                  + [F(c0['host'])])
    write('host_policy_all_r5000.csv', ['size_bytes', 'mesh', 'rate_cps', 'no_sidecar_host_both'] +
          [f'no_sidecar_host_{n}' for n in NODES] + ['l7_host_both'] + [f'l7_added_{n}' for n in NODES] + ['all_host_both'] +
          [f'all_added_{n}' for n in NODES] + ['l7_waypoint', 'all_waypoint'], a_rows)
    write('host_added_by_node_r5000.csv', ['size_bytes', 'mesh', 'rate_cps', 'node', 'added_host', 'added_app', 'added_proxy',
                                           'added_agents_control_plane', 'added_rest', 'no_sidecar_host'], e_rows)
    with open(f'{RAW}/excluded.txt', 'w') as f:
        f.write(''.join(sorted(set(f'{x}\n' for x in excluded))))
    print('excluded from the figures:', sorted(set(excluded)) or 'none')
    conditions(main)


def conditions(main):
    """conditions.csv: the setup of the phase 1 points (the node settings as the launcher read them at the start of the
    phase 1 chain, the waypoint each phase 1 ambient point ran with)"""
    knobs = {}
    for l in open(f'{RES}/chain.log'):
        if ' set: ' in l and 'kernel' in l:      # the last chain's settings (phase 1 runs last)
            n = l.split(' set: ')[1].split()[0]
            knobs[n] = l.split(' set: ')[1].strip()
    wp = {}
    for (cfg, size, rate), p in main.items():
        if cfg.startswith('A2'):
            wp.setdefault(f"{p['meta']['waypoint']} on {'jet1' if p['meta']['wp_place'] == 'b' else 'jet2' if p['meta']['wp_place'] == 'a' else 'both (one replica each)'}",
                          set()).add(f'{size} B {rate}')
    one = next(iter(main.values()))['meta']
    rows = [
        ('node_server', 'jet2: Intel Xeon 6515P, 16 cores, Ubuntu 24.04, kernel 6.8.0-146; the fortioserver pods, its mesh data plane, the Kubernetes control plane'),
        ('node_client', 'jet1: Intel Xeon 6515P, 16 cores, Ubuntu 24.04, kernel 6.8.0-147; the fortioclient pods (the load), its mesh data plane, the mesh control planes (Linkerd, istiod, cilium-operator, OpenTelemetry collector)'),
        ('path', 'client pod (jet1) -> flannel host-gw over the BlueField PF0 link (200 Gbit/s, 10.200.0.1 <-> 10.200.0.2) -> server pod (jet2)'),
        ('cpu', 'jet2 and jet1: 2.3 GHz fixed, turbo off, uncore 2.2/2.5 GHz fixed, SMT off, C6/C6P off (C1/C1E on), THP madvise, irqbalance off'),
        ('knobs_jet2', knobs.get('jet2', '')), ('knobs_jet1', knobs.get('jet1', '')),
        ('kubernetes', '1.34.11, flannel host-gw; Cilium chained after flannel on both nodes in the Cilium configurations'),
        ('app', "Istio's official benchmark (istio/tools perf/benchmark at 110966d0): fortioclient / fortioserver pods, fortio 1.76.0 "
                "(fortio/fortio@sha256:3dd31ddeb4f9...), gRPC ping (the server echoes the message)"),
        ('pods', f"{len(one['clients'])} fortioclient pods on jet1, {len(one['servers'])} fortioserver pods on jet2"),
        ('app_cpu', 'request 100m per application container, no limit (Istio sidecar request 100m, Linkerd proxy none)'),
        ('load', f"fortio load -grpc -ping -payload-size <size> in every client pod at once (kubectl exec, container uncaptured), "
                 f"-c {one['conns_per_client']} -qps <rate>/{len(one['clients'])} -t 15s, {' '.join(one['fortio_flags'])}; "
                 "one call at a time: one client pod, -c 1 -qps 0"),
        ('window', 'fortio 15 s (latency over the whole run, each connection\'s first call excluded); CPU 2.5-10 s after the start'),
        ('host_cpu', '/proc/stat busy - user.slice, per node; host = jet2 + jet1'),
        ('redo', 'a point with >= 0.3 core of login sessions + other users\' pods on either node in its CPU window: measured again (the busy attempt kept as r<rate>.busy<k>)'),
        ('figures_use', 'phase 1 points (main/) with no failed call and >= 99% of the offered rate'),
        ('linkerd', 'edge-26.8.4, proxy 1 worker, mTLS'),
        ('istio_sidecar', '1.31.1, concurrency 1, mTLS'),
        ('istio_ambient', '1.31.1, ztunnel 8 workers on each node, mTLS (HBONE); waypoint: ' +
         '; '.join(f'{k}: {", ".join(sorted(v))}' for k, v in sorted(wp.items()))),
        ('cilium', '1.20.4 on both nodes, cilium-envoy 16 workers per node (the L7 policy on the server port: jet2\'s cilium-envoy); '
                   'L7 proxy path only without access log, every supported policy with access log and Hubble metrics'),
        ('policies', 'every supported policy = mk.py\'s steps on the fortioserver Service: HTTPRoute (regex path + header match, header added, '
                     '90/10 split to a canary Service of the same pods, 10 s timeout), authorization (client identity, gRPC path), '
                     'retries/timeout (Linkerd), circuit breaking, local rate limit far above the load, access log and tracing 1% '
                     '(Fortio starts no traces: Linkerd emits no spans)'),
    ]
    write('conditions.csv', ['key', 'value'], rows)


if __name__ == '__main__':
    main()
