#!/usr/bin/env python3
"""export_figdata.py off|on|p26|dsb RAW_DIR: the values each figure of a measurement set draws, one CSV per figure,
written next to RAW_DIR/points.csv (p26: DPUMesh/measurement/ob/raw, Online Boutique at 26 pods; dsb: DPUMesh/measurement/dsb/raw; off: the earlier 32-pod set). measurement/plot_figs.py draws the figures from these files alone;
RAW_DIR/README.md describes every file and column.
(This copy in DPUMesh/measurement/<set>/scripts: the original writes these files under fig_<figure>.csv names; here they
are the figures' inputs under the names below, and measurement/plot_figs.py writes RAW_DIR/fig_<figure>.csv with the values
each figure draws. Changed in this copy: these output file names; host_added_over_no_sidecar.csv also takes the loads
where a few requests failed and none was dropped, with a status column; the names follow measurement/'s glossary
(configuration 'No sidecar', policy row 'every supported policy', columns *_no_sidecar, conditions 'L7 proxy path
only', and one status vocabulary: a load with failed requests and none dropped is 'some_failed' in load_curve.csv
too, not 'dropped'); load_curve.csv leaves out proxy_ms_per_request, which no figure or report reads.)

  host_policy_all_r500.csv        Fig. A   (the set's policy_cost.py, 500 req/s)
  policy_cost_r500.csv            Fig. B   (the set's policy_cost.py, 500 req/s)
  load_curve.csv                  Fig. C   (results/<set>/ana/points.csv through load_points.py: the point taken at each load)
  load_curve_overload.csv         Fig. C and fig_added captions (the first load that dropped requests)
  host_added_over_no_sidecar.csv  fig_added (the CPU points of load_curve.csv against no sidecar: clean, or a few requests
                                  failed)
  proxy_cpu_r500.csv              Fig. D   (cpu_split.py, 500 req/s)
  conditions.csv                  the set's C-state setting, for the captions
results/<set>/ana/points.csv and perf_split.csv are written by results/policy-20261108-smtoff/ana/export_points.py;
RAW_DIR/points.csv and cpu.csv (the measured values) by export_raw.py."""
import csv, importlib, os, sys

SET, RAW = sys.argv[1], sys.argv[2]
HERE = os.path.dirname(os.path.abspath(__file__))
ANA = {'off': 'policy-20261109-noc6', 'on': 'policy-20261108-smtoff', 'p26': 'p26-20261111-noc6', 'p26c': 'p26-20261111-noc6',
       'dsb': 'dsb-hotel-20261112-noc6', 'dsbp': 'dsb-choibar-l30-20261113-noc6'}[SET]
# p26c: the 26-pod points at C_off's loads and waypoint table, in C_off's file format (drawn exactly as C_off)
SETNAME = {'off': 'C_off', 'on': 'C_on', 'p26': 'C_off, 26 pods', 'p26c': 'C_off, 26 pods, C_off loads',
           'dsb': 'C_off, DeathStarBench hotelReservation, 25 pods',
           'dsbp': 'C_off, DeathStarBench hotelReservation (choibar fork), 30 pods'}[SET]
APP = ('DeathStarBench hotelReservation, 25 pods' if SET == 'dsb' else
       'DeathStarBench hotelReservation (choibar fork), 30 pods' if SET == 'dsbp' else
       'Online Boutique, 26 pods' if SET in ('p26', 'p26c') else 'Online Boutique, 32 pods')
sys.path.insert(0, f'{os.path.dirname(HERE)}/results/{ANA}/ana')
sys.path.insert(0, HERE)
sys.argv = [sys.argv[0], SET]          # cpu_split reads its set from argv
P = importlib.import_module('policy_cost')
import cpu_split
from load_points import LINES, Points

# the names the written files carry (measurement/'s glossary); load_points.py and policy_cost.py keep their own labels
LINES = [('No sidecar' if label == 'No mesh' else label, *rest) for label, *rest in LINES]
POLICY_NAME = {'all supported policies at once': 'every supported policy'}


def status(v):
    """a load's status in measurement/'s one vocabulary: clean; low_rps (achieved < 95% of offered); dropped (some requests
    dropped, < 5% failed); some_failed (none dropped, 0 < failed < 5%); failed (>= 5% failed). load_points.py's
    series_all calls some_failed 'dropped' too."""
    return 'some_failed' if v['status'] == 'dropped' and not v['dropped'] else v['status']


RATE = 500
F = lambda x: '' if x is None else repr(float(x))     # the value as computed, no rounding


def write(name, cols, rows):
    with open(f'{RAW}/{name}', 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(cols)
        w.writerows(rows)
    print(name, len(rows), 'rows')


# conditions
CONDITIONS = [['set', SETNAME], ['jet2_cstates', 'C-states default (C6 on)' if SET == 'on' else 'C6/C6P off'],
              ['server', 'one 16-core server, SMT off, 2.3 GHz, uncore fixed'], ['app', APP]]
if SET == 'dsb':    # the figures' titles (plot_figs.py app_name); Fig. C's caption: one run per load (no knee repetitions)
    CONDITIONS.append(['app_name', 'hotelReservation'])
    CONDITIONS.append(['load_curve_runs_text', ' From 1,000 req/s: DeathStarBench\'s wrk2 and workload script, one per\\n'
                       'frontend, as many connections as k6\'s VUs (0.5 per req/s), latency from each request\'s intended send time;\\n'
                       'below 1,000 req/s: k6 (the policy and low-load runs). One run per load; Linkerd also at 4,550 and 4,600 (its 4,650 failed).'])
    CONDITIONS.append(['load_curve_cpu_text', 'Host CPU excludes the login sessions. Each wrk2 curve starts at 1,000 req/s on a fresh '
                       'deployment\\n(no sidecar: 4.10 cores there, 4.07 in a run that passed lower loads first). '
                       'Latency: no profiler ran during the latency window.'])
    CONDITIONS.append(['fig_alternatives_xmax', '2.0'])     # Fig. D's x axis (cores): its proxies use 0.6-1.5
if SET == 'dsbp':   # the figures' titles; Fig. C's caption: every load with wrk2
    CONDITIONS.append(['app_name', 'hotelReservation'])
    CONDITIONS.append(['load_curve_runs_text', ' Every load: DeathStarBench\'s wrk2 and workload script, 6 processes to the frontend\n'
                       'Service, 0.5 connections per req/s, latency from each request\'s intended send time. One run per load.'])
    CONDITIONS.append(['load_curve_cpu_text', 'Host CPU excludes the login sessions. 1,000 req/s and below from the policy and '
                       'low-load runs;\nabove, the load curve (500 req/s steps). Latency: no profiler ran during the latency window.'])
    CONDITIONS.append(['fig_alternatives_xmax', '2.0'])
if SET in ('p26', 'dsb', 'dsbp'):    # Fig. C draws each curve up to its first load whose p99 reaches this (ms)
    CONDITIONS.append(['load_curve_p99_end_ms', os.environ.get('P99_END_MS', '1000')])
    CONDITIONS.append(['load_curve_p50_end_ms', os.environ.get('P50_END_MS', '500')])
# the experiment's conditions (conditions.csv), so that the raw directory alone says how it was measured; the strings and
# settings the figures use go to plot_settings.csv
COMMON = [
    ['node_server', 'jet2: Intel Xeon 6515P, 16 cores, Ubuntu 24.04, kernel 6.8.0-146'],
    ['node_client', 'jet1: Intel Xeon 6515P, 16 cores, Ubuntu 24.04, kernel 6.8.0-147'],
    ['on_server', 'application pods, mesh data plane, Kubernetes control plane'],
    ['on_client', 'load generator (cores 4-15), mesh control planes'],
    ['cpu', 'both nodes: 2.3 GHz fixed, turbo off, uncore 2.2/2.5 GHz fixed, SMT off, C6/C6P off'],
    ['kubernetes', '1.34.11, flannel host-gw'],
    ['linkerd', 'edge-26.8.4, proxy 1 worker'],
    ['istio_sidecar', '1.31.1, concurrency 1'],
    ['istio_ambient', '1.31.1, ztunnel 8 workers, waypoint 1x2 (<=250 req/s) 1x8 (500) 2x4 (>=1000)'],
    ['cilium', '1.20.4, cilium-envoy 16 workers, L7 proxy path only without access log'],
    ['deployment', 'fresh per configuration'],
    ['host_cpu', '/proc/stat busy - user.slice'],
]
APPENV = {
    'p26': [
        ['app', 'Online Boutique v0.10.7, from source'],
        ['app_cpu', 'request 100m (redis 70m), no limit'],
        ['recommendation_workers', '40'],
        ['load', 'k6, open loop, locustfile mix, VUs max(64, 0.5 x rate) per scenario'],
        ['window', '2 s warm-up + 13 s; CPU 2.5-10 s'],
    ] + [[f'pods_{k}', v] for k, v in (('frontend', 6), ('productcatalogservice', 3), ('recommendationservice', 8),
                                        ('currencyservice', 2), ('cartservice', 1), ('adservice', 1), ('checkoutservice', 1),
                                        ('shippingservice', 1), ('emailservice', 1), ('paymentservice', 1), ('redis-cart', 1),
                                        ('total', 26))],
    'dsb': [
        ['app', 'DeathStarBench hotelReservation 6ecb097, Go from source'],
        ['app_cpu', 'request 100m, no limit'],
        ['app_changes', 'fixed ClusterIP per replica (no consul), seed in replica 1, policies before services start'],
        ['memcached', 'memcached:1.6 -m 128 -t 4 -c 65536'],
        ['mongodb', 'mongo:4.4.6, emptyDir'],
        ['memcached_timeout', '2 s (k6 points), 60 s (wrk2 points)'],
        ['load_k6', 'k6, open loop, mixed-workload_type_1 mix, VUs max(64, 0.5 x rate) per scenario'],
        ['load_wrk2', 'wrk2 + mixed-workload_type_1.lua (unchanged), one per frontend, connections max(64, 0.5 x rate), -D exp'],
        ['window_k6', '2 s warm-up + 13 s; CPU 2.5-10 s'],
        ['window_wrk2', '10 s calibration + 14 s; CPU 10.8-18.3 s'],
    ] + [[f'pods_{k}', v] for k, v in (('frontend', 6), ('search', 2), ('profile', 2), ('reservation', 2), ('geo', 1),
                                        ('rate', 1), ('recommendation', 1), ('user', 1), ('memcached-profile', 1),
                                        ('memcached-rate', 1), ('memcached-reserve', 1), ('mongodb-geo', 1),
                                        ('mongodb-profile', 1), ('mongodb-rate', 1), ('mongodb-recommendation', 1),
                                        ('mongodb-reservation', 1), ('mongodb-user', 1), ('total', 25))],
    'dsbp': [
        ['app', 'DeathStarBench hotelReservation, choibar fork 0c51ca2 (hotelres-bench-patches), its Dockerfile and helm chart'],
        ['app_changes', 'B3 trace headers (tracing configurations), gRPC authority = Service DNS name, chart command/workdir '
                        'fixed for the fork image, Linkerd L7 groups appProtocol kubernetes.io/h2c'],
        ['app_cpu', 'request 100m, no limit (the chart: none)'],
        ['proxy_cpu', 'Linkerd proxy request 100m (Linkerd: none), cilium-envoy request 4 cores (Cilium: none); Istio sidecar, '
                      'waypoint 100m, ztunnel 200m (Istio defaults)'],
        ['open_files', 'every measured process: soft limit raised to the hard limit 524288 (containerd 2.x starts it at 1024)'],
        ['discovery', 'consul, every replica registered under its Service DNS name (fork patch 4)'],
        ['tracing', 'jaeger all-in-one pod, services trace 1% (chart)'],
        ['memcached', 'memcached:latest (1.6.45), -c 65536 (the chart: no arguments, 1024 connections); 64 MB, 4 threads (chart)'],
        ['mongodb', 'mongo:5 (5.0.31), emptyDir (chart)'],
        ['memcached_timeout', '60 s (the chart: 2 s)'],
        ['restart_policy', 'Always (chart)'],
        ['load_wrk2', 'wrk2 + mixed-workload_type_1.lua (unchanged), 6 processes to the frontend Service, -t 12 in all, '
                      'connections max(64, 0.5 x rate), -D exp'],
        ['latency1', 'wrk2 -t 1 -c 1 -R 20, 30 s recorded'],
        ['window_wrk2', '10 s calibration + 13 s recorded; CPU 7.5 s from 0.5 s after the calibration'],
        ['redo', 'a point with >= 0.3 core of login sessions + other pods on jet2 (or >= 1.0 on jet1) in its CPU window: '
                 'measured again'],
    ] + [[f'pods_{k}', v] for k, v in (('frontend', 6), ('search', 4), ('profile', 2), ('reservation', 2), ('geo', 1),
                                        ('rate', 2), ('recommendation', 1), ('user', 1), ('memcached-profile', 1),
                                        ('memcached-rate', 1), ('memcached-reserve', 1), ('mongodb-geo', 1),
                                        ('mongodb-profile', 1), ('mongodb-rate', 1), ('mongodb-recommendation', 1),
                                        ('mongodb-reservation', 1), ('mongodb-user', 1), ('consul', 1), ('jaeger', 1),
                                        ('total', 30))],
}
if SET == 'dsbp':      # the load curve's waypoint (load_points.py's dsbp rule) and the redo rule's outcome
    COMMON = [['istio_ambient', '1.31.1, ztunnel 8 workers, waypoint 1x2 (<=250 req/s) 1x8 (500) 2x4 (1000) 4x4 (>=1500: '
               'the cheapest setting whose A2-l7 load curve ends with the host full)'] if k == 'istio_ambient' else [k, v]
              for k, v in COMMON]
if SET in APPENV:
    write('conditions.csv', ['key', 'value'], COMMON + APPENV[SET])
FIGTEXT = 'plot_settings.csv' if SET in APPENV else 'conditions.csv'
write(FIGTEXT, ['key', 'value'], CONDITIONS)

# Fig. A: host CPU at 500 req/s: no sidecar, + the L7 proxy path, up to the host with every supported policy
n0 = P.good(P.N0, RATE)['host_busy']
rows = []
for m in P.MESHES:
    path, allc = P.cost(m, 'l7path', RATE), P.cost(m, 'all', RATE)
    wp = ztp = None
    if m == 'Istio ambient':
        runs = [x for x in (P.point(P.A2, RATE, r) for r in (P.RES, P.REP2)) if x and not x.get('bad')]
        kind = lambda k: sum(x['proxy_cores_by_kind'].get(k, 0) for x in runs) / len(runs)
        wp, ztp = kind('waypoint'), kind('ztunnel')
    rows.append([m, RATE, F(n0), F(path['d']), F(allc['a']), F(allc['a'] / n0), F(allc['dapp']),
                 F(wp), F(None if wp is None else path['d'] - wp), F(ztp)])
write('host_policy_all_r500.csv', ['mesh', 'rate_rps', 'no_sidecar_host_cores', 'l7_path_added_cores', 'all_policies_host_cores',
                             'all_policies_host_x_no_sidecar', 'all_policies_app_change_cores', 'ambient_waypoint_cores',
                             'ambient_ztunnel_cores', 'ambient_ztunnel_pod_cores'], rows)

# Fig. B: the host CPU each policy adds, per mesh
nz = P.noise(RATE)
rows = []
for key, label, layer, _ in P.ROWS:
    label = POLICY_NAME.get(label, label)
    for m in P.MESHES:
        c = P.cost(m, key, RATE)
        if isinstance(c, str):
            rows.append([key, layer, label, m, RATE, '', '', c, '', F(n0), F(nz)])
        elif c is None:
            rows.append([key, layer, label, m, RATE, '', '', 'dropped', '', F(n0), F(nz)])
        else:
            pct = 100 * c['d'] / n0
            rows.append([key, layer, label, m, RATE, F(c['d']), F(pct), '', 'yes' if pct <= 100 * nz / n0 else 'no', F(n0), F(nz)])
write('policy_cost_r500.csv', ['row', 'layer', 'policy', 'mesh', 'rate_rps', 'added_cores', 'added_pct_of_no_sidecar',
                                   'no_value_reason', 'within_noise', 'no_sidecar_host_cores', 'noise_cores'], rows)

# Fig. C and fig_added: the point taken at each load
# the points the figures take (export_points.py's table, kept next to the set's analysis; RAW_DIR/points.csv holds the
# measured values themselves, export_raw.py); POINTS overrides
PTS = os.environ.get('POINTS') or f'{os.path.dirname(HERE)}/results/{ANA}/ana/points.csv'
PT = Points(PTS if os.path.exists(PTS) else f'{RAW}/points.csv', SET)
load, over, added, notes = [], [], [], []
n0cpu = {p[0]: p[1] for p in PT.series('N0-nosidecar', 'cpu')[0]}
for label, cfg, allc, _ in LINES:
    for c, pol in ((cfg, 'base'), (allc, 'all')):
        if not c:
            continue
        cpts, con, cstray = PT.series(c, 'cpu')
        lpts, lon, lstray = PT.series(c, 'lat')
        cpu, lat = {p[0]: p for p in cpts}, {p[0]: p for p in lpts}
        for rate in sorted(set(cpu) | set(lat)):
            load.append([label, c, pol, rate, F(cpu[rate][1]) if rate in cpu else '',
                         F(lat[rate][3]) if rate in lat else '', F(lat[rate][4]) if rate in lat else ''])
        over.append([label, c, pol, con or '', lon or '', lpts[-1][0] if lpts else '', cpts[-1][0] if cpts else '',
                     '; '.join(cstray), '; '.join(lstray)])
        # fig_added's caption: a configuration that drops while its last clean load is not host-capped
        if con and cpts and cpts[-1][1] < 15.0:
            notes.append(f"{label}{' with every supported policy' if pol == 'all' else ''} stops near {cpts[-1][1]:.0f} host cores and drops from "
                         f"{con:,} req/s with {16 - round(cpts[-1][1])} cores free; its {cpts[-1][0]:,} req/s point is not host-capped.")
        if label != 'No sidecar':
            # fig_added takes the clean CPU points and the loads where a few requests failed and none was dropped (status()
            # 'some_failed': under 5% failed, dropped 0; DSB: wrk2 socket errors), which it draws hollow. Loads that
            # dropped requests, or where 5% or more failed, stay out. status: 'clean', 'low_rps' or 'some_failed'
            allv = dict(PT.series_all(c, 'cpu'))
            few = [(rate, v['host'], 'some_failed') for rate, v in allv.items()
                   if status(v) == 'some_failed' and v['host'] is not None]
            for rate, host, st in sorted([(p[0], p[1], status(allv[p[0]])) for p in cpts] + few, key=lambda x: x[0]):
                if rate in n0cpu and rate >= 500:
                    added.append([label, c, pol, rate, F(host), F(n0cpu[rate]), F(100 * (host - n0cpu[rate]) / n0cpu[rate]),
                                  'yes' if host >= 15.0 else 'no', st])
if SET in ('on', 'off', 'p26c'):
    write('load_curve.csv', ['mesh', 'config', 'policies', 'rate_rps', 'host_cores', 'p50_ms', 'p99_ms'], load)
else:
    # every measured load, the points with drops or failures included (the user, 2026-11-11: the curves go past the
    # overload until p99 has shot up, as in Canal Mesh's Fig. 11); CPU and latency from their panel's source
    load = []
    for label, cfg, allc, _ in LINES:
        for c, pol in ((cfg, 'base'), (allc, 'all')):
            if not c:
                continue
            cpu, lat = dict(PT.series_all(c, 'cpu')), dict(PT.series_all(c, 'lat'))
            for rate in sorted(set(cpu) | set(lat)):
                a, b = cpu.get(rate), lat.get(rate)
                k = b or a
                load.append([label, c, pol, rate, F(a['host']) if a else '',
                             F(b['p50']) if b else '', F(b['p99']) if b else '', F(k['achieved_rps']), F(k['completed_rps']),
                             F(k['dropped']), F(k['fail_rate']), status(k)])
    write('load_curve.csv', ['mesh', 'config', 'policies', 'rate_rps', 'host_cores', 'p50_ms', 'p99_ms',
                           'achieved_rps', 'completed_rps', 'dropped', 'fail_rate', 'status'], load)
write('load_curve_overload.csv', ['mesh', 'config', 'policies', 'first_dropped_rps_cpu_points', 'first_dropped_rps_latency_points',
                                'highest_clean_rps_latency_points', 'highest_clean_rps_cpu_points', 'single_points_left_out_cpu',
                                'single_points_left_out_latency'], over)
write('host_added_over_no_sidecar.csv', ['mesh', 'config', 'policies', 'rate_rps', 'mesh_host_cores', 'no_sidecar_host_cores',
                                         'added_pct_of_no_sidecar', 'mesh_host_15_cores_or_more', 'status'], added)
if SET in ('p26', 'dsb'):    # Fig. C's caption: the waypoint the selection rule took per load
    wp3 = [r for r in PT.rates if r > 1000 and PT.wp(r) == '3x4']
    CONDITIONS.append(['ambient_waypoint_text', '1 x 2 up to 250, 1 x 8 at 500, '
                       + (f"3 x 4 at {', '.join(f'{r:,}' for r in wp3)}, " if wp3 else '') + '2 x 4 otherwise'])
if SET == 'dsbp':           # the ladder: the load ranges of each setting
    rng = {}
    for r in (x for x in PT.rates if x > 1000):
        rng.setdefault(PT.wp(r), []).append(r)
    # one setting above 1,000 (load_points.py: the cheapest whose A2-l7 curve ends with the host full): 'from'
    CONDITIONS.append(['ambient_waypoint_text', '1 x 2 up to 250, 1 x 8 at 500, 2 x 4 at 1,000' + ''.join(
        (f", {w.replace('x', ' x ')} from {min(v):,}" if len(rng) == 1 else f", {w.replace('x', ' x ')} at {min(v):,}-{max(v):,}")
        for w, v in sorted(rng.items(), key=lambda x: min(x[1])))])
    CONDITIONS.append(['load_curve_step', '500'])      # the load curve's step (req/s), Fig. C's caption
if notes or SET in ('p26', 'dsb', 'dsbp'):   # the figure strings again, with fig_added's caption note (plot_figs.py prints it when present)
    write(FIGTEXT, ['key', 'value'], CONDITIONS + ([['note_fig_added', ' '.join(notes)]] if notes else []))

# Fig. D: the proxy containers' CPU by kind of proxy
PASSES = {'sidecar': 2, 'ztunnel': 2, 'waypoint': 1, 'cilium-envoy': 1}
rows = []
for m, cfg in (('Istio sidecar', 'I2-l7'), ('Linkerd', 'L2-l7'), ('Istio ambient', 'A2-l7'), ('Cilium', 'C2-l7')):
    for kind, v in cpu_split.components(cfg, RATE).items():
        rows.append([m, cfg, RATE, kind, PASSES[kind], F(v['user']), F(v['kernel'])])
write('proxy_cpu_r500.csv', ['mesh', 'config', 'rate_rps', 'proxy', 'passes_per_call', 'user_cores', 'kernel_cores'], rows)
