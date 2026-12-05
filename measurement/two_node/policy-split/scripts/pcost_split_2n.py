#!/usr/bin/env python3
"""pcost_split_2n.py RES_DIR APP OUT_CSV: the two-node version of pcost_split.py (DPUMesh/measurement/policy-split):
each point's host CPU split by what it is spent on, on each server and summed over both.

RES_DIR is one application's folder of goal-20261123/master-2n.sh (results/twonode-pcost-20261123-noc6/ob or /dsb):
pcost/<cfg>/rep1/r<rate>/ for no sidecar, the sidecars and Cilium; ambient by its waypoint setting (DESIGN.md 4):
pcost/amb-mid/<cfg>/rep1/r<rate> (1 x 8, used at 250 and 500 req/s), amb-hi (2 x 4, 1,000), amb-top (4 x 4, 2,000).

Every point has, per server (jet2 = backends, jet1 = frontends), its CPU window (2.5-10 s, OB; DSB after wrk2's
calibration; no profiler) and after it a perf record of all CPUs over the same 4.5 s on both servers (run_2n.py
PERF2N=1). Each server is split exactly as pcost_split.py splits a one-node point: the window's cores of each group
(app containers, mesh proxies, the rest) by the perf shares of the same group on the same server. 'both' = the sum of
the two servers' rows (the two-node figures' host = the two servers' sum). Management now also holds the mesh control
plane (on jet1 in this layout, in management on one node too, where jet1 was not measured): meshcp_cores.
Writes OUT_CSV (one row per point and server, plus the 'both' row; every value in cores, unrounded), prints a table."""
import csv, glob, json, os, sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import pcost_split as P  # noqa: E402  (classify, hostdp, gosym; GOSYM_BIN as there)

NODES = ('jet2', 'jet1')
AMB = {250: 'amb-mid', 500: 'amb-mid', 1000: 'amb-hi', 2000: 'amb-top'}
WAYPOINT = {'amb-mid': '1x8', 'amb-hi': '2x4', 'amb-top': '4x4'}
SUM = P.COLS + ['host', 'app_cores', 'proxy_cores', 'user_slice', 'meshcp_cores', 'perf_app_cores', 'perf_proxy_cores',
                'perf_nocg_net_cores']


def point_dir(res, cfg, rate):
    sub = f'{AMB[rate]}/{cfg}' if cfg.startswith('A') else cfg
    d = f'{res}/pcost/{sub}/rep1/r{rate}'
    return d if os.path.exists(f'{d}/summary.json') else None


def node_dir(d, node):
    """d/split-<node>/: one server's point in the one-node layout pcost_split.py reads (meta.json with that server's
    containers; snap.json, summary.json and perf.txt.gz linked to the server's files); its buckets.json is cached there"""
    n = f'{d}/split-{node}'
    os.makedirs(n, exist_ok=True)
    meta = json.load(open(f'{d}/meta.json'))
    # only the application containers and the mesh proxies, as a one-node point's meta.json lists them: run_2n.py also
    # lists the node agents (meshctl: cilium-agent, istio-cni), the control plane (meshcp) and other users' pods, and
    # classify.py counts every container that is not a proxy as the application
    ctrs = {k: v for k, v in meta['containers'][node].items() if v['role'] in ('app', 'redis', 'sidecar')}
    json.dump(dict(meta, containers=ctrs), open(f'{n}/meta.json', 'w'), indent=1)
    for src, dst in ((f'snap-{node}.json', 'snap.json'), (f'summary-{node}.json', 'summary.json'), (f'perf-{node}.txt.gz', 'perf.txt.gz')):
        if os.path.exists(f'{d}/{src}') and not os.path.lexists(f'{n}/{dst}'):
            os.symlink(f'../{src}', f'{n}/{dst}')
    return n


def split_node(n, cfg):
    """pcost_split.split for one server's point n of configuration cfg (cilium-envoy: proxy not split)"""
    s = json.load(open(f'{n}/summary.json'))
    dp = P.hostdp.split(json.load(open(f'{n}/snap.json')), s)
    if not os.path.exists(f'{n}/perf.txt.gz'):
        return None
    if P.GOSYM_BIN:
        if not (os.path.exists(f'{n}/buckets.json') and 'gosym' in json.load(open(f'{n}/buckets.json'))):
            P.classify_gosym(n)
    elif not os.path.exists(f'{n}/buckets.json'):
        P.classify.classify(n)
    b = json.load(open(f'{n}/buckets.json'))
    if 'app_leafrpc' not in b:
        rr, aa = P.app_rpc(n)
        b['app_leafrpc'] = {'rpc': rr, 'app': aa}
        json.dump(b, open(f'{n}/buckets.json', 'w'), indent=1)
    app, side = dict(b['app']), b['sidecar']
    user = app.get('app_user', 0) + app.get('app_grpc', 0)
    lr = b['app_leafrpc']
    tot = lr['rpc'] + lr['app']
    app['app_grpc'] = user * lr['rpc'] / tot if tot else 0
    app['app_user'] = user - app['app_grpc']
    at, st = sum(app.values()), sum(side.values())
    ash = lambda k: app.get(k, 0) / at if at else 0
    ssh = lambda k: side.get(k, 0) / st if st else 0
    A, X = s['app_cores'], s['sidecar_cores']
    nosym = cfg.startswith('C2')
    agents = sum(s.get('meshctl_cores', {}).values())
    rec = json.load(open(f'{n}/../perf2n.json')) if os.path.exists(f'{n}/../perf2n.json') else {}
    return {'host': dp['host_all'], 'app_cores': A, 'proxy_cores': X,
            'host_app': A * ash('app_user'), 'rpc': A * ash('app_grpc'), 'host_kernel': A * ash('kernel'),
            'mesh_kernel': X * ssh('kernel'), 'l7_parsing': X * ssh('l7_parsing'), 'policy': X * ssh('l7_policy'),
            'telemetry': X * ssh('telemetry'), 'mtls': X * ssh('mtls'),
            'proxy_runtime': 0 if nosym else X * ssh('other'), 'proxy_nosym': X * ssh('other') if nosym else 0,
            'kernel_nocg': dp['kernel_nocg'], 'mesh_agents': agents, 'mgmt_other': dp['mgmt'] - agents,
            'user_slice': dp['user_slice'], 'meshcp_cores': sum(s.get('meshcp_cores', {}).values()),
            'proxy_cores_by_kind': json.dumps(s.get('proxy_cores_by_kind', {})),
            'perf_app_cores': at / 2.3e9 / 4.5, 'perf_proxy_cores': st / 2.3e9 / 4.5,
            'perf_nocg_net_cores': b.get('host_net_cycles', 0) / 2.3e9 / 4.5, 'perf_samples': b.get('samples'),
            'perf_record': json.dumps((rec.get('record') or {}).get(os.path.basename(n)[len('split-'):])),
            'app_ksub': json.dumps({k: v / at for k, v in b.get('app_ksub', {}).items()}) if at else '',
            'proxy_ksub': json.dumps({k: v / st for k, v in b.get('sidecar_ksub', {}).items()}) if st else '',
            'go_frames_named': (f"{b['gosym']['named']}/{b['gosym']['go_frames']}" if 'gosym' in b else '')}


def main():
    res, appname, out = sys.argv[1], sys.argv[2], sys.argv[3]
    rows = []
    rates = sorted({int(os.path.basename(p)[1:]) for p in glob.glob(f'{res}/pcost/**/rep1/r*', recursive=True)
                    if os.path.basename(p)[1:].isdigit()})
    for mesh, cfg in P.CFGS:
        for rate in rates:
            d = point_dir(res, cfg, rate)
            if not d:
                continue
            s = json.load(open(f'{d}/summary.json'))
            r0 = json.load(open(f'{d}/restarts.json')) if os.path.exists(f'{d}/restarts.json') else {}
            restarted = sum(v - r0.get('before', {}).get(k, 0) for k, v in r0.get('after', {}).items())
            meta = json.load(open(f'{d}/meta.json'))
            common = {'app': appname, 'mesh': mesh, 'config': cfg, 'rate_rps': rate, 'rps': s.get('rps'),
                      'p50_ms': s.get('p50_ms'), 'p99_ms': s.get('p99_ms'), 'dropped': s.get('dropped'),
                      'fail_rate': s.get('fail_rate'), 'restarted_containers': restarted,
                      'waypoint': f"{meta.get('waypoint')}@{meta.get('wp_place')}" if meta.get('waypoint') else ''}
            per = {}
            for node in NODES:
                r = split_node(node_dir(d, node), cfg)
                if r is None:
                    break
                per[node] = r
                rows.append({**common, 'server': node, **r, 'dir': d})
            if len(per) == len(NODES):
                both = {k: sum(per[nd][k] for nd in NODES) for k in SUM}
                rows.append({**common, 'server': 'both', **both, 'dir': d})
    head = ['app', 'mesh', 'config', 'rate_rps', 'server', 'host'] + P.COLS
    keys = head + [k for k in rows[0] if k not in head] if rows else head
    with open(out, 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(rows)
    print(f"{'config':<12}{'rate':>6} {'server':<5}{'host':>7} " + ' '.join(f'{c[:9]:>9}' for c in P.COLS) + '   sum   perf/cpu(app,proxy)')
    for r in rows:
        tot = sum(r[c] for c in P.COLS)
        chk = (f"{r['perf_app_cores'] / r['app_cores']:.2f}" if r['app_cores'] else '-') + \
              (f",{r['perf_proxy_cores'] / r['proxy_cores']:.2f}" if r['proxy_cores'] else '')
        print(f"{r['config']:<12}{r['rate_rps']:>6} {r['server']:<5}{r['host']:>7.2f} " + ' '.join(f'{r[c]:>9.2f}' for c in P.COLS) +
              f'  {tot:5.2f}   {chk}')


if __name__ == '__main__':
    main()
