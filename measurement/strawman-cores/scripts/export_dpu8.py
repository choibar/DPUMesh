#!/usr/bin/env python3
"""export_dpu8.py RAW_DIR (chain-dpu8.sh, 2026-11-20: the DPU limited to CPUs 0-7, the TCP configurations on dedicated VFs, Linkerd as is per-node and per-pod; adapted from measurement/strawman/scripts/export.py): the strawman measurement's raw CSVs (measurement/strawman) from the run directories under
~/microservices-demo/mesh-bench/results (values as measured, not rounded). Three configurations of moving Linkerd's proxy
onto the DPU (`config` column = the key; `step` column = the number the meeting slides gave each design, kept as a key):
  1  stock_linkerd   Linkerd as is per-node: the released linkerd2-proxy, unmodified, one process shared by every pod,
                     over host-DPU TCP/IP (strawman); stock_linkerd_pod = Linkerd as is per-pod, stock_linkerd_dma /
                     stock_linkerd_pod_dma = Linkerd as is over DMA per-node / per-pod
  2  strawman        Optimized proxy: DPUMesh's node proxy (Linkerd optimized for the DPU), same TCP/IP path, three
                     deployments (strawman)
  3  dpumesh         Optimized transport (DPUMesh): the same node proxy over DMA
Files:
  points.csv   every measured point: the curves (`run` final; load points and the one-request latency, lat1), OB per-pod's
               other deployments (`run` repeat1 = the first, repeat3; with PERPOD_CURVE=2 its curve is repeat deployment 2), the fixed-load points measured with the DPU's perf (`run` diag-perf, perf-load)
               and the no-sidecar rig check (config no_mesh_check)
  dpu_cpu.csv, dpu_cpu_split.csv  each point's busy share of every DPU CPU, and the same per CPU split into user, system, softirq
  curves_ob.csv, curves_dsb.csv  the load-curve figures' input: every configuration's valid curve points (`run` final, repeat*)
               with the status the figures mark (clean / dropped / failed)
Definitions as measurement/ob and measurement/dsb-patch: host = jet2 /proc/stat busy - user.slice; achieved = successful requests
per second (OB: k6 completed / 13 s x (1 - fail rate); DSB: wrk2's recorded requests over each process's recorded window, as
measurement/dsb-patch export_points.py); DPU = jet2's BlueField-3 /proc/stat over the same CPU window: busy cores of 16 CPUs and
their user / system / softirq split (the kernel's TCP/IP work is system + softirq; DSB from 1 s samples). The curves ran with
the DPU's set_emu_param.service stopped (its 60 s sensor poll used ~1-1.5 cores for ~4 s); DSB's 1 s samples still count the
seconds that look like it (dpu_bg_seconds, expected 0)."""
import csv, glob, json, os, re, sys

RES = os.path.expanduser('~/microservices-demo/mesh-bench/results')
MEAS = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
# workload, configuration, run label, pods, RFS, directory (relative to RES; the configuration's directory)
P8 = os.environ.get('DPU8_DIR', 'strawman-dpu8-20261120-noc6')
NCPU = int(os.environ.get('DPU_NCPU', '8'))      # the DPU CPUs the mesh may use (0..NCPU-1): 4 or 8
RUNS = [   # workload, configuration, run, pods, RFS, directory (relative to RES): chain-dpu8.sh (2026-11-20, DPU CPUs 0-7)
    ('ob', 'stock_linkerd', 'final', 26, 'off', f'{P8}/ob-l/L2-l7'),
    ('ob', 'stock_linkerd_pod', 'final', 26, 'off', f'{P8}/ob-lp/L2p-l7'),
    ('ob', 'strawman', 'final', 26, 'on', f'{P8}/ob-s/S2-l7'),
    ('ob', 'dpumesh', 'final', 26, '', f'{P8}/ob-d/D2-l7'),
    ('ob', 'no_mesh_check', 'final', 26, '', f'{P8}/ob-n0/N0-nosidecar'),
    ('dsb', 'stock_linkerd', 'final', 30, 'off', f'{P8}/dsb-l/L2-l7'),
    ('dsb', 'stock_linkerd_pod', 'final', 30, 'off', f'{P8}/dsb-lp/L2p-l7'),
    ('dsb', 'strawman', 'final', 30, 'on', f'{P8}/dsb-s/S2-l7'),
    ('dsb', 'dpumesh', 'final', 30, '', f'{P8}/dsb-d/D2-l7'),
    ('dsb', 'no_mesh_check', 'final', 30, '', f'{P8}/dsb-n0/N0-nosidecar'),
]
LAYOUT = [   # the fixed-load diagnosis with the DPU's perf (item 5)
    ('ob', 'stock_linkerd', 'diag-perf', 26, 'off', f'{P8}/ob-perf/L2-l7'),
    ('ob', 'stock_linkerd_pod', 'diag-perf', 26, 'off', f'{P8}/ob-perf/L2p-l7'),
    ('ob', 'strawman', 'diag-perf', 26, 'on', f'{P8}/ob-perf/S2-l7'),
    ('ob', 'dpumesh', 'diag-perf', 26, '', f'{P8}/ob-perf/D2-l7'),
    ('dsb', 'stock_linkerd', 'diag-perf', 30, 'off', f'{P8}/dsb-perf/L2-l7'),
    ('dsb', 'stock_linkerd_pod', 'diag-perf', 30, 'off', f'{P8}/dsb-perf/L2p-l7'),
    ('dsb', 'strawman', 'diag-perf', 30, 'on', f'{P8}/dsb-perf/S2-l7'),
    ('dsb', 'dpumesh', 'diag-perf', 30, '', f'{P8}/dsb-perf/D2-l7'),
]
STEP = {'stock_linkerd': 1, 'stock_linkerd_pod': 1, 'stock_linkerd_dma': 1, 'stock_linkerd_pod_dma': 1, 'strawman': 2, 'dpumesh': 3}
# curves_*.csv's `mesh` column: the configuration's name as the figures' legends show it (measurement/ glossary); `config`
# keeps the key.
LABEL = {'stock_linkerd': 'Strawman: Linkerd as is (per-node)', 'stock_linkerd_pod': 'Strawman: Linkerd as is (per-pod)',
         'stock_linkerd_dma': 'Strawman: Linkerd as is over DMA (per-node)',
         'stock_linkerd_pod_dma': 'Strawman: Linkerd as is over DMA (per-pod)',
         'strawman': 'Strawman: optimized proxy', 'dpumesh': 'DPUMesh: optimized transport'}


# W4_DIR (chain-dpu4w4.sh, 2026-11-21): Optimized proxy and transport with 4 workers on the 4 DPU cores. Their curves and
# perf points are run 'final' / 'diag-perf' and replace P8's 3-worker ones (those stay in the results folder only).
W4 = os.environ.get('W4_DIR')
if W4:
    _opt = ('strawman', 'dpumesh')
    RUNS = [x for x in RUNS if x[1] not in _opt]
    LAYOUT = [x for x in LAYOUT if x[1] not in _opt]
    for w, pods in (('ob', 26), ('dsb', 30)):
        RUNS += [(w, 'strawman', 'final', pods, 'on', f'{W4}/{w}-s/S2-l7'), (w, 'dpumesh', 'final', pods, '', f'{W4}/{w}-d/D2-l7'),
                 (w, 'strawman', 'diag-perf', pods, 'on', f'{W4}/{w}-perf/S2-l7'), (w, 'dpumesh', 'diag-perf', pods, '', f'{W4}/{w}-perf/D2-l7')]
# N0_DIR: the folder whose ob-n0 / dsb-n0 hold the no-sidecar rig check on kernel 6.8.0-149 (chain-dpu8.sh ran them first, 2026-11-20).
N0 = os.environ.get('N0_DIR')
if N0:
    RUNS = [x for x in RUNS if x[1] != 'no_mesh_check'] + [('ob', 'no_mesh_check', 'final', 26, '', f'{N0}/ob-n0/N0-nosidecar'),
                                                           ('dsb', 'no_mesh_check', 'final', 30, '', f'{N0}/dsb-n0/N0-nosidecar')]
# W8_DIR (chain-dpu8w8.sh, 2026-11-22, OB only): Optimized proxy and transport with 8 workers on the 8 DPU cores (worker i on
# CPU i). Their curves are run 'final' and replace P8's 7-worker ones (CPUs 1-7; those stay in the results folder only).
W8 = os.environ.get('W8_DIR')
if W8:
    _opt = ('strawman', 'dpumesh')
    RUNS = [x for x in RUNS if not (x[1] in _opt and x[0] == 'ob')]
    # Optimized transport is left out of the 8-core set (user 11-22): at 8 DPU cores its curve ends with jet2's 16 cores full
    # (15.7), so it does not compare DPU cores. Its run stays in the results folder (W8_DIR/ob-d).
    RUNS += [('ob', 'strawman', 'final', 26, 'on', f'{W8}/ob-s/S2-l7')]
# PL_DIR (chain-dpu4w4pl.sh, 2026-11-22, OB only): the DPU's perf of the two optimized configurations (W=4) at loads up to
# each one's maximum, run 'perf-load'.
PL = os.environ.get('PL_DIR')
if PL:
    RUNS += [('ob', 'strawman', 'perf-load', 26, 'on', f'{PL}/ob-perf/S2-l7'), ('ob', 'dpumesh', 'perf-load', 26, '', f'{PL}/ob-perf/D2-l7')]
# DMA_DIR (chain-dmaasis.sh, 2026-11-22): Linkerd as is over DPUMesh's DMA transport, per-node (L2d-l7) and per-pod (L2pd-l7),
# 4 DPU cores, the same conditions: curves 'final', the DPU perf points 'diag-perf' (OB 250, 500; DSB 500, 1,000)
# TCPSRC_DIR (chain-dmaasis.sh parts ob-l2s ... dsb-perf-tcp, 2026-11-22, user): the TCP "Linkerd as is" configurations again
# with the DMA configurations' builds (the proxy built from the same v2.366.0 source without the DMA transport, OB's Go services
# from .build-bench, DSB's gRPC 1.71 services in TCP mode); their curves and perf points replace P8's (those stay in the
# results folder).
TCPSRC = os.environ.get('TCPSRC_DIR')
if TCPSRC:
    _st = ('stock_linkerd', 'stock_linkerd_pod')
    RUNS = [x for x in RUNS if x[1] not in _st]
    LAYOUT = [x for x in LAYOUT if x[1] not in _st]
    for w, pods in (('ob', 26), ('dsb', 30)):
        RUNS += [(w, 'stock_linkerd', 'final', pods, 'off', f'{TCPSRC}/{w}-l2s/L2-l7'),
                 (w, 'stock_linkerd_pod', 'final', pods, 'off', f'{TCPSRC}/{w}-l2ps/L2p-l7')]
        LAYOUT += [(w, 'stock_linkerd', 'diag-perf', pods, 'off', f'{TCPSRC}/{w}-perf-tcp/L2-l7'),
                   (w, 'stock_linkerd_pod', 'diag-perf', pods, 'off', f'{TCPSRC}/{w}-perf-tcp/L2p-l7')]
# DMA_POD_DIR (chain-dmaasis.sh POD_EXTRA=DMAASIS_GUARD=0, 2026-11-22, user): the per-pod configuration measured again
# without the guard rule (the kernel evaluated it for every packet of the TCP hop); its curves and perf points replace
# DMA_DIR's per-pod ones (those stay in the results folder).
DMA = os.environ.get('DMA_DIR')
DMA_POD = os.environ.get('DMA_POD_DIR') or DMA
if DMA:
    for w, pods in (('ob', 26), ('dsb', 30)):
        RUNS += [(w, 'stock_linkerd_dma', 'final', pods, '', f'{DMA}/{w}-l2d/L2d-l7'),
                 (w, 'stock_linkerd_pod_dma', 'final', pods, '', f'{DMA_POD}/{w}-l2pd/L2pd-l7')]
        LAYOUT += [(w, 'stock_linkerd_dma', 'diag-perf', pods, '', f'{DMA}/{w}-perf/L2d-l7'),
                   (w, 'stock_linkerd_pod_dma', 'diag-perf', pods, '', f'{DMA_POD}/{w}-perf/L2pd-l7')]
# REP_DIR (chain-dmaasis.sh parts ob-l2ps ob-l2pd, 2026-11-25): OB per-pod, TCP and DMA, two more fresh deployments each
# (rep2, rep3), the settings of TCPSRC_DIR's ob-l2ps and DMA_POD_DIR's ob-l2pd; `run` repeat2, repeat3.
# PERPOD_CURVE=<n> (user 2026-11-25): the figures' OB per-pod curves come from repeat deployment n (TCP and DMA from the
# same chain), not from the first deployment, whose DMA run alone dropped requests at 500 req/s; the first deployment
# stays in points.csv as run 'repeat1'.
REP = os.environ.get('REP_DIR')
PERPOD_CURVE = os.environ.get('PERPOD_CURVE')
if REP:
    if PERPOD_CURVE:
        RUNS = [(w, c, 'repeat1' if (w, c, r) in (('ob', 'stock_linkerd_pod', 'final'), ('ob', 'stock_linkerd_pod_dma', 'final')) else r,
                 p, f, d) for w, c, r, p, f, d in RUNS]
    for n in (2, 3):
        run = 'final' if PERPOD_CURVE and int(PERPOD_CURVE) == n else f'repeat{n}'
        RUNS += [('ob', 'stock_linkerd_pod', run, 26, 'off', f'{REP}/rep{n}/ob-l2ps/L2p-l7'),
                 ('ob', 'stock_linkerd_pod_dma', run, 26, '', f'{REP}/rep{n}/ob-l2pd/L2pd-l7')]


def wrk2_rps(d):
    total = 0.0
    for f in sorted(glob.glob(f'{d}/wrk2-*.txt')):
        t = open(f).read()
        th, cn = map(int, re.search(r'(\d+) threads and (\d+) connections', t).groups())
        dur = float(re.search(r'requests in ([0-9.]+)s', t).group(1))
        rec = int(re.search(r'Total count\s*=\s*(\d+)', t).group(1))
        total += rec / (dur - 10 - cn / th / 1000)
    return total


SAMPLES = {}


SAMPLES = {}


def samples(run_dir):
    """DSB: the run's DPU sampler file (run_dsb_dpu.py: every second the time, the proxy's utime + stime ticks and
    /proc/stat's cpu lines), times moved to jet2's clock (offset from run.log)"""
    if run_dir not in SAMPLES:
        rows = []
        try:
            off = float(re.search(r'DPU clock - jet2 clock = ([-0-9.]+) ms', open(f'{run_dir}/run.log').read()).group(1)) / 1000
            for l in open(f'{run_dir}/dpu-samples.txt'):
                f = l.rstrip('\n').split('|')
                if len(f) >= 3:
                    # the cpu lines only: since 2026-11-22 a sample also holds "N ..." (the SF's packets) and "S n" (sleeps)
                    rows.append((float(f[0]) - off, sum(map(int, f[1].split())) if f[1].strip() else None,
                                 [list(map(int, x.split()[1:])) for x in f[2:] if x.startswith('cpu')]))
        except (OSError, AttributeError):
            pass
        SAMPLES[run_dir] = rows
    return SAMPLES[run_dir]


def dsb_window(run_dir, a_t, b_t):
    """DSB: the DPU over a point's CPU window from the 1 s samples. Every second's busy cores and the proxy's cores;
    a second whose CPU outside the proxy (busy - proxy) exceeds its median over the window +- 5 s by more than 0.5 core is a second of
    the DPU's own periodic job (mlx_ipmid's set_emu_param.sh runs mlxlink every ~60 s: ~1-1.5 cores for ~4 s, a
    kernel worker of mlx5e with it; stopped during these curves, so a check). Returns the means over all seconds, and
    busy_nobg over the other seconds: {busy, busy_nobg, user, system, softirq, per_cpu [(cpu, user, system, softirq)],
    seconds, bg_seconds}"""
    rows = samples(run_dir)

    def sec(i):
        x, y = rows[i - 1], rows[i]
        dt = y[0] - x[0]
        d = [[(q - p) / 100 / dt for p, q in zip(cx, cy)] for cx, cy in zip(x[2], y[2])]   # [cpu line][field] cores
        busy = sum(d[0]) - d[0][3] - d[0][4]
        prox = (y[1] - x[1]) / 100 / dt if x[1] is not None and y[1] is not None else None
        return busy, prox, d
    sel = [i for i in range(1, len(rows)) if a_t - 0.5 <= rows[i - 1][0] and rows[i][0] <= b_t + 0.5]
    if len(sel) < 3:
        return None
    secs = [sec(i) for i in sel]
    # the baseline of the CPU outside the proxy: the median over the window and 5 s on each side (the load runs from
    # wrk2's calibration through its recording, so the wider span is steady; the job takes ~4 s, more than half of a
    # 7.5 s window when it falls inside)
    ctx = [sec(i) for i in range(1, len(rows)) if a_t - 5 <= rows[i - 1][0] and rows[i][0] <= b_t + 5]
    others = sorted(b - p for b, p, _ in ctx if p is not None)
    med = others[len(others) // 2] if others else None
    keep = [x for x in secs if med is None or x[1] is None or (x[0] - x[1]) <= med + 0.5] or secs
    mean = lambda v: sum(v) / len(v)
    agg = lambda k: mean([x[2][0][k] for x in secs])
    per = [(c, mean([x[2][c + 1][0] + x[2][c + 1][1] for x in secs]), mean([x[2][c + 1][2] for x in secs]),
            mean([x[2][c + 1][6] for x in secs])) for c in range(len(secs[0][2]) - 1)]
    return {'busy': mean([x[0] for x in secs]), 'busy_nobg': mean([x[0] for x in keep]),
            'user': agg(0) + agg(1), 'system': agg(2), 'softirq': agg(6), 'per_cpu': per,
            'seconds': len(secs), 'bg_seconds': len(secs) - len(keep)}


def per_cpu_split(workload, d, a_t, b_t):
    """OB: [(cpu, user, system, softirq)] over the point's CPU window from dpu.json (/proc/stat at both ends)"""
    if not os.path.exists(f'{d}/dpu.json'):
        return []
    j = json.load(open(f'{d}/dpu.json'))
    a, b = j['a'], j['b']
    dt = b['up'] - a['up']
    out = []
    for c in range(16):
        x, y = a['cpu_raw'].get(str(c)), b['cpu_raw'].get(str(c))
        if x and y:
            v = [(q - p) / 100 / dt for p, q in zip(x, y)]
            out.append((c, v[0] + v[1], v[2], v[6]))
    return out


def point(workload, d):
    s = json.load(open(f'{d}/summary.json'))
    sn = json.load(open(f'{d}/snap.json'))
    a, b = sn['a'], sn['b']
    dt = b['t'] - a['t']
    login = (b['user'].get('usage_usec', 0) - a['user'].get('usage_usec', 0)) / 1e6 / dt if 'user' in a else 0.0
    fail = s.get('fail_rate') or 0.0
    completed = wrk2_rps(d) if workload == 'dsb' else s['rps']
    cpu = s.get('dpu_cpu') or []
    thr = s.get('dpu_proxy_threads') or {}
    shards = [v[0] for k, v in thr.items() if k.startswith('dmesh-shard')]
    split, nobg, bg = None, '', ''
    nd = (s.get('net') or {}).get('dpu')
    if nd:
        split = (nd['user'], nd['system'], nd['softirq'])
        POINT_SPLIT[d] = per_cpu_split(workload, d, a['t'], b['t'])
    elif cpu:
        w = dsb_window(os.path.dirname(os.path.dirname(os.path.dirname(d))), a['t'], b['t'])
        if w:
            split, nobg, bg = (w['user'], w['system'], w['softirq']), w['busy_nobg'], w['bg_seconds']
            POINT_SPLIT[d] = w['per_cpu']
    # a point is invalid when another user's login session (user.slice: jihoon's GNOME shell on the console) used more
    # than 1 core in the CPU window: on a full host it competes with the applications (host_cores leaves it out, but
    # the applications, the latency and the DPU then see a smaller host); usual sessions take 0.1-0.9 core
    valid, why = 'yes', ''
    if login > 1.0:
        valid, why = 'no', f'login sessions used {login:.2f} cores in the CPU window (another user\'s desktop on the console)'
    return {'valid': valid, 'invalid_reason': why, 'rate': s['rate'], 'completed_rps': completed, 'achieved_rps': completed * (1 - fail), 'fail_rate': fail,
            'dropped': s.get('dropped') or 0, 'p50_ms': s['p50_ms'], 'p99_ms': s['p99_ms'],
            'host_cores': s['host_busy'] - login, 'host_busy_cores': s['host_busy'], 'login_cores': login,
            'dpu_busy_cores': s.get('dpu_busy', ''), 'dpu_busy_nobg_cores': nobg, 'dpu_bg_seconds': bg,
            'dpu_user_cores': split[0] if split else '',
            'dpu_system_cores': split[1] if split else '', 'dpu_softirq_cores': split[2] if split else '',
            'dpu_proxy_cores': s.get('dpu_proxy', ''),
            'dpu_busiest_cpu': max(cpu) if cpu else '', 'dpu_cpu0': cpu[0] if cpu else '',
            'dpu_busy_mesh_cpus': sum(cpu[:NCPU]) if cpu else '', 'dpu_busy_other_cpus': sum(cpu[NCPU:]) if cpu else '',
            'busiest_worker_thread': max(shards) if shards else '', 'idlest_worker_thread': min(shards) if shards else ''}, cpu


POINT_SPLIT = {}


def lat1(d):
    for name in ('k6.json', 'wrk2.json'):
        p = f'{d}/latency1/{name}'
        if os.path.exists(p):
            k = json.load(open(p))
            return {'rate': 'lat1', 'completed_rps': k['reqs']['rate'], 'achieved_rps': k['reqs']['rate'],
                    'fail_rate': k['failed']['rate'], 'dropped': (k.get('dropped') or {}).get('count', 0),
                    'p50_ms': k['dur']['p(50)'], 'p99_ms': k['dur']['p(99)']}
    return None


def collect(runs, pts, cpus, ours=None, split=None):
    for wl, cfg, run, pods, rfs, rel in runs:
        d = f'{RES}/{rel}'
        key = dict(workload=wl, config=cfg, run=run, pods=pods)
        l = lat1(d)
        if l:
            pts.append(dict(l, rfs=rfs, step=STEP.get(cfg, ''), source=f'mesh-bench/results/{rel}/latency1', **key))
        for p in sorted(glob.glob(f'{d}/rep1/r*/summary.json'), key=lambda p: int(p.split('/r')[-1].split('/')[0])):
            pd = os.path.dirname(p)
            row, cpu = point(wl, pd)
            r = rfs
            if rfs == 'per point':
                m = json.load(open(f'{pd}/meta.json'))
                sm = json.load(open(f'{pd}/summary.json'))
                v = sm['strawman_rfs'] if 'strawman_rfs' in sm else (m.get('dpu') or {}).get('rfs')
                r = 'on' if v else 'off'
            pts.append(dict(row, rfs=r, step=STEP.get(cfg, ''), source=f'mesh-bench/results/{rel}/rep1/r{row["rate"]}', **key))
            if cpu:
                cpus.append([wl, cfg, run, pods, r, row['rate']] + cpu)
            if split is not None:
                for c, u, sy, so in POINT_SPLIT.get(pd) or []:
                    split.append([wl, cfg, run, pods, r, row['rate'], c, u, sy, so])
            if ours is not None and cfg in LABEL and (run == 'final' or run.startswith('repeat')):
                ours.setdefault(wl, []).append((cfg, run, row))


def main():
    out = sys.argv[1]
    os.makedirs(out, exist_ok=True)
    cols = ['workload', 'step', 'config', 'run', 'pods', 'rfs', 'valid', 'invalid_reason', 'rate', 'completed_rps', 'achieved_rps', 'fail_rate', 'dropped', 'p50_ms',
            'p99_ms', 'host_cores', 'host_busy_cores', 'login_cores', 'dpu_busy_cores', 'dpu_busy_nobg_cores', 'dpu_bg_seconds',
            'dpu_user_cores', 'dpu_system_cores',
            'dpu_softirq_cores', 'dpu_proxy_cores', 'dpu_busiest_cpu', 'dpu_cpu0', 'dpu_busy_mesh_cpus', 'dpu_busy_other_cpus', 'busiest_worker_thread',
            'idlest_worker_thread', 'source']
    pts, cpus, ours, split = [], [], {}, []
    collect(RUNS, pts, cpus, ours, split)
    lay, lcpus = [], []
    collect(LAYOUT, lay, lcpus, None, split)
    with open(f'{out}/dpu_cpu_split.csv', 'w', newline='') as f:
        w = csv.writer(f); w.writerow(['workload', 'config', 'run', 'pods', 'rfs', 'rate', 'cpu', 'user_cores', 'system_cores',
                                      'softirq_cores']); w.writerows(split)
    with open(f'{out}/points.csv', 'w', newline='') as f:
        w = csv.DictWriter(f, cols); w.writeheader(); w.writerows(pts + lay)
    with open(f'{out}/dpu_cpu.csv', 'w', newline='') as f:
        w = csv.writer(f); w.writerow(['workload', 'config', 'run', 'pods', 'rfs', 'rate'] + [f'cpu{i}' for i in range(16)])
        w.writerows(cpus + lcpus)
    fcols = ['mesh', 'config', 'run', 'rate_rps', 'achieved_rps', 'host_cores', 'dpu_cores', 'dpu_user_cores', 'dpu_kernel_cores',
             'dpu_busiest_cpu', 'p50_ms', 'p99_ms', 'dropped', 'fail_rate', 'status', 'source']
    for wl in ('ob', 'dsb'):
        rows = []     # the DPU configurations only: no figure draws a host-only curve (no sidecar, host sidecars)
        for cfg, run, p in ours.get(wl, []):
            if p['valid'] != 'yes':
                continue
            bad = p['dropped'] or p['fail_rate']
            status = 'clean' if not bad else ('failed' if p['fail_rate'] >= 0.05 else 'dropped')
            kern = p['dpu_system_cores'] + p['dpu_softirq_cores'] if p['dpu_system_cores'] != '' else ''
            rows.append({'mesh': LABEL[cfg], 'config': cfg, 'rate_rps': p['rate'], 'achieved_rps': p['achieved_rps'],
                         'host_cores': p['host_cores'],
                         'dpu_cores': p['dpu_busy_mesh_cpus'],     # the mesh's CPUs only (0..NCPU-1)
                         'dpu_user_cores': p['dpu_user_cores'],
                         'dpu_kernel_cores': kern, 'dpu_busiest_cpu': p['dpu_busiest_cpu'], 'p50_ms': p['p50_ms'],
                         'p99_ms': p['p99_ms'], 'dropped': p['dropped'], 'fail_rate': p['fail_rate'], 'status': status,
                         'run': run, 'source': f'points.csv run {run}'})
        with open(f'{out}/curves_{wl}.csv', 'w', newline='') as f:
            w = csv.DictWriter(f, fcols, restval=''); w.writeheader(); w.writerows(rows)
    print(f'{len(pts) + len(lay)} points ({len(lay)} perf points of LAYOUT), {len(cpus) + len(lcpus)} DPU CPU rows -> {out}')


if __name__ == '__main__':
    main()
