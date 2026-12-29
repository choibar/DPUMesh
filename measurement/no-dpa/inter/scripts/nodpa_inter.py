#!/usr/bin/env python3
"""nodpa_inter.py SOURCES RAW_DIR FIG_DIR: DPUMesh with and without the DPA across two nodes: the client pod on jet1, the
server pod on jet2, each node's DPUMesh proxy with one worker on its DPU's CPU 1, busy-polling, the two DPUs joined by
node-H2 over RDMA (PF0) with inline IPsec, each DPU's mock control plane (rpc-size 64 B unary echo, 1 connection, open
loop, 5 s warm-up + 10 s measured per point, at 500 calls/s and every 2,000). Raw nodpa_points.csv (one row per measured
point; invalid points kept with the reason) and the figures fig_nodpa_p50 / fig_nodpa_p99 (p50, p99 against the
offered load) and
fig_nodpa_host (the two pods' CPU, client + server cgroups, on the same points; jet1's login sessions took 3-7.8 cores
at some points and spilled into its /proc/stat host CPU, so the figure uses the pods' own cgroups).
SOURCES = comma-separated <results dir>:<run dir>=<mode>+... (results dirs relative to mesh-bench/results).
As exported (2026-12-08): nodpainter-mock-few-20261208-noc6:m-1=Mbp+b-1=Bbp+a-1=A+r-1=Rbp,
  nodpainter-mock-14k-20261208-noc6:m-2=Mbp+r-2=Rbp+m-3=Mbp+r-3=Rbp+m-4=Mbp+r-4=Rbp (runs 2-4: 14,000 calls/s again)
nodpa_inter.py - RAW_DIR FIG_DIR draws the figures from raw/ only; their drawn values go to RAW_DIR/fig_nodpa_{p50,p99,host}.csv.
Modes (../scripts/harness/inter-chain-fine.sh, run_rpc1_inter.py), all DMESH_BUSY_POLL=1 on both DPUs: Mbp DPUMesh (the DPA
moves both host <-> DPU directions and posts the DPU <-> DPU RDMA), Bbp "Host-driven forward" (host -> DPU by the host CPU,
DPU -> host and the RDMA by the Arm core), A "Arm transfers" (every transfer by the worker's Arm core), Rbp "DPU-to-DPU by
Arm" (host <-> DPU on the DPA as Mbp, only the DPU <-> DPU RDMA by the worker's Arm core).
With the mock control plane the policy forwards a flow to its original destination and node-H2 takes only a Pod endpoint,
so the client calls the server pod's address (the Service with the cluster's Linkerd).
Validity as ../intra: no failed call, >= 90% of the offered rate completed, p99 < 1 s. Every axis linear and from 0."""
import csv, glob, json, os, sys

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.ticker
from matplotlib import font_manager as fm

RES_ROOT = os.path.expanduser('~/microservices-demo/mesh-bench/results')
NODES = ['jet1', 'jet2']                       # jet1: the client's node, jet2: the server's node
WORKER_CPU = '1'
NAME = {'Mbp': 'DPUMesh (DPA)', 'Bbp': 'Host-driven forward', 'A': 'Arm transfers', 'Rbp': 'DPU-to-DPU by Arm'}
COL = {'Mbp': '#c2399a', 'Bbp': '#c76b14', 'A': '#2f6db5', 'Rbp': '#3a8a5c'}
MODES = ['Mbp', 'Rbp', 'Bbp', 'A']          # legend: DPUMesh first, then by p99 (user 12-08)
GRID = [500] + list(range(2000, 40001, 2000))


def write(path, rows, cols):
    with open(path, 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for r in rows:
            w.writerow({k: ('' if r.get(k) is None else r.get(k)) for k in cols})


def export(spec, raw):
    rows = []
    for item in spec.split(','):
        res, _, runs = item.partition(':')
        res = res if os.path.isabs(res) else os.path.join(RES_ROOT, res)
        for run in runs.split('+'):
            d, _, mode = run.partition('=')
            rdir = f'{res}/{d}/'
            meta = json.load(open(f'{rdir}meta.json')) if os.path.exists(f'{rdir}meta.json') else {}
            rates = sorted(int(os.path.basename(p)[1:]) for p in glob.glob(f'{rdir}r*') if os.path.basename(p)[1:].isdigit())
            for rate in rates:
                p = f'{rdir}r{rate}'
                r = dict(mode=mode, configuration=NAME[mode], run=d.rsplit('-', 1)[-1], offered=rate,
                         source=os.path.relpath(p, RES_ROOT), dpu_proxy_env=json.dumps(meta.get('dpu_proxy_env', '')))
                if not os.path.exists(f'{p}/summary.json'):
                    r.update(valid='no', invalid_reason='no result (the load generator exited without one)')
                    rows.append(r)
                    continue
                s = json.load(open(f'{p}/summary.json'))
                bad = []
                if s['errors']:
                    bad.append(f"{s['errors']} failed calls")
                if s['achieved'] < 0.9 * rate:
                    bad.append(f"{s['achieved']:.0f} of {rate} calls/s completed")
                if s['p99_ms'] >= 1000:
                    bad.append('p99 at or above 1 s')
                r.update(valid='no' if bad else 'yes', invalid_reason='; '.join(bad), achieved=s['achieved'],
                         errors=s['errors'], p50_ms=s['p50_ms'], p90_ms=s['p90_ms'], p99_ms=s['p99_ms'],
                         client_cores=s.get('client_cores'), server_cores=s.get('server_cores'))
                for n in NODES:
                    pc = ((s.get('dpu') or {}).get(n) or {}).get('per_cpu') or {}
                    r[f'host_{n}_cores'] = (s.get('host') or {}).get(n)
                    r[f'login_{n}_cores'] = (s.get('user_slice') or {}).get(n)
                    r[f'proxy_{n}_cores'] = (s.get('dpu_proxy') or {}).get(n)
                    r[f'worker_{n}_cpu1_busy'] = (pc.get(WORKER_CPU) or {}).get('busy')
                    r[f'cpu0_{n}_busy'] = (s.get('cpu0_busy') or {}).get(n)
                h = [r[f'host_{n}_cores'] for n in NODES]
                r['host_cores'] = sum(h) if all(v is not None for v in h) else None
                c = [s.get('client_cores'), s.get('server_cores')]
                r['pods_cores'] = sum(c) if all(v is not None for v in c) else None
                rows.append(r)
    cols = ['mode', 'configuration', 'run', 'offered', 'valid', 'invalid_reason', 'achieved', 'errors', 'p50_ms', 'p90_ms',
            'p99_ms', 'pods_cores', 'host_cores'] + [f'host_{n}_cores' for n in NODES] + [f'login_{n}_cores' for n in NODES] + \
           ['client_cores', 'server_cores'] + [f'proxy_{n}_cores' for n in NODES] + \
           [f'worker_{n}_cpu1_busy' for n in NODES] + [f'cpu0_{n}_busy' for n in NODES] + ['dpu_proxy_env', 'source']
    write(f'{raw}/nodpa_points.csv', rows, cols)
    return rows


def style():
    for f in ('NotoSans-Regular.ttf', 'NotoSans-Bold.ttf'):
        p = f'/usr/share/fonts/truetype/noto/{f}'
        if os.path.exists(p):
            fm.fontManager.addfont(p)
    plt.rcParams.update({'font.family': 'Noto Sans', 'font.size': 8.5, 'axes.spines.top': False, 'axes.spines.right': False,
                         'axes.edgecolor': '#52514e', 'axes.labelcolor': '#0b0b0b', 'xtick.color': '#52514e',
                         'ytick.color': '#52514e', 'axes.grid': True, 'grid.color': '#e4e3df', 'grid.linewidth': 0.6,
                         'axes.axisbelow': True})


def curve(rows, mode, col):
    """the run's valid points on the figure's loads, up to the first invalid one"""
    pts = {int(r['offered']): r for r in rows if r['mode'] == mode and r['run'] == '1'}
    out = []
    for x in GRID:
        r = pts.get(x)
        if r is None or r.get('valid') != 'yes':
            break
        out.append((x, float(r[col])))
    return out


def figure(rows, col, ylabel, out, data):
    fig, ax = plt.subplots(figsize=(3.6, 2.5))
    drawn, right = [], 0
    for mode in MODES:
        c = curve(rows, mode, col)
        if not c:
            continue
        right = max(right, c[-1][0])
        ax.plot([x for x, _ in c], [y for _, y in c], color=COL[mode], lw=1.6, marker='o', ms=2.6, label=NAME[mode])
        drawn += [[NAME[mode], x, y] for x, y in c]
    xmax = int((right + 3999) // 4000) * 4000
    ax.set_xlim(0, xmax)
    ax.set_xticks(range(0, xmax + 1, 4000))
    ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f'{v:,.0f}'))
    ax.set_ylim(bottom=0)
    ax.set_xlabel('offered load (calls/s)')
    ax.set_ylabel(ylabel)
    ax.legend(frameon=False, loc='upper left')
    fig.tight_layout()
    for ext in ('png', 'pdf'):
        fig.savefig(f'{out}.{ext}', dpi=200, bbox_inches='tight')
    plt.close(fig)
    write(data, [dict(configuration=a, offered_calls_per_s=b, value=c) for a, b, c in drawn],
          ['configuration', 'offered_calls_per_s', 'value'])


if __name__ == '__main__':
    res, raw, fig = sys.argv[1:4]
    os.makedirs(fig, exist_ok=True)
    os.makedirs(raw, exist_ok=True)
    rows = list(csv.DictReader(open(f'{raw}/nodpa_points.csv'))) if res == '-' else export(res, raw)
    print(len(rows), 'rows')
    style()
    figure(rows, 'p50_ms', 'p50 latency (ms)', f'{fig}/fig_nodpa_p50', f'{raw}/fig_nodpa_p50.csv')
    figure(rows, 'p99_ms', 'p99 latency (ms)', f'{fig}/fig_nodpa_p99', f'{raw}/fig_nodpa_p99.csv')
    figure(rows, 'pods_cores', 'client + server pod CPU (cores)', f'{fig}/fig_nodpa_host', f'{raw}/fig_nodpa_host.csv')
