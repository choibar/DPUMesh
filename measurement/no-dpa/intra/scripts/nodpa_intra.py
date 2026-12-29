#!/usr/bin/env python3
"""nodpa_intra.py SOURCES RAW_DIR FIG_DIR: DPUMesh with and without the DPA, one DPU worker, both pods on jet2
(rpc-size 64 B unary echo, 1 connection, open loop, 5 s warm-up + 10 s measured per point), the worker busy-polling,
the DPU's mock control plane. Raw nodpa_points.csv (one row per measured point; invalid points kept with the reason) and
the figures fig_nodpa_p50 and fig_nodpa_p99 (p50, p99 against the offered load at 500 calls/s and every 2,000) and
fig_nodpa_host (host CPU on
the same points).
SOURCES = comma-separated <results dir>:<run dir>=<mode>+... (results dirs relative to mesh-bench/results); a run dir's
trailing -<n> is its run (1: the rate sweep, f: its points at the limit).
As exported (2026-12-08):
  nodpa-intra1-mock-20261208-noc6:m-1=Mbp+b-1=Bbp+a-1=A,nodpa-intra1-mock-fine-20261208-noc6:m-f=Mbp+b-f=Bbp+a-f=A
nodpa_intra.py - RAW_DIR FIG_DIR draws the figures from raw/ only; their drawn values go to RAW_DIR/fig_nodpa_{p50,p99,host}.csv.
Modes (../scripts/chain-nodpa-fat.sh): Mbp DPUMesh (the DPA moves both directions), Bbp "Host-driven forward" (each sender
issues its own direction's DMA: host -> DPU the host CPU, DPU -> host the Arm core), A "Arm transfers" (the worker's Arm
core does the DPA threads' steps both ways). All three DMESH_BUSY_POLL=1.
Validity: no failed call, >= 90% of the offered rate completed, p99 < 1 s. Every axis linear and from 0."""
import csv, glob, json, os, sys

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.ticker
from matplotlib import font_manager as fm

RES_ROOT = os.path.expanduser('~/microservices-demo/mesh-bench/results')
NAME = {'Mbp': 'DPUMesh (DPA)', 'Bbp': 'Host-driven forward', 'A': 'Arm transfers'}
COL = {'Mbp': '#c2399a', 'Bbp': '#c76b14', 'A': '#2f6db5'}
MODES = ['Mbp', 'A', 'Bbp']                 # legend: DPUMesh first, then by p99 (user 12-08)
GRID = [500] + list(range(2000, 40001, 2000))      # the figure's loads, as the paper's p50 curves
WORKER_CPU = '1'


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
            cdir = f'{res}/{d}/D3-l7/'
            meta = json.load(open(f'{cdir}meta.json')) if os.path.exists(f'{cdir}meta.json') else {}
            rates = sorted(int(os.path.basename(p)[1:]) for p in glob.glob(f'{cdir}r*') if os.path.basename(p)[1:].isdigit())
            for rate in rates:
                p = f'{cdir}r{rate}'
                r = dict(mode=mode, configuration=NAME[mode], run=d.rsplit('-', 1)[-1], offered=rate,
                         source=os.path.relpath(p, RES_ROOT), dpu_proxy_env=(meta.get('dpu') or {}).get('proxy_env', ''))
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
                pc = (s.get('dpu') or {}).get('per_cpu') or {}
                r.update(valid='no' if bad else 'yes', invalid_reason='; '.join(bad), achieved=s['achieved'],
                         errors=s['errors'], p50_ms=s['p50_ms'], p90_ms=s['p90_ms'], p99_ms=s['p99_ms'],
                         host_cores=s.get('host'), login_cores=s.get('user_slice'), server_cores=s.get('server_cores'),
                         client_cores=s.get('client_cores'), proxy_cores=s.get('dpu_proxy'),
                         worker_cpu_busy=(pc.get(WORKER_CPU) or {}).get('busy'), cpu0_busy=s.get('cpu0_busy'),
                         dpu_window_s=(s.get('dpu') or {}).get('dt'), host_window_s=s.get('host_window_s'))
                rows.append(r)
    cols = ['mode', 'configuration', 'run', 'offered', 'valid', 'invalid_reason', 'achieved', 'errors', 'p50_ms', 'p90_ms',
            'p99_ms', 'host_cores', 'login_cores', 'server_cores', 'client_cores', 'proxy_cores', 'worker_cpu_busy',
            'cpu0_busy', 'dpu_window_s', 'host_window_s', 'dpu_proxy_env', 'source']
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


def curve(rows, mode, col='p50_ms'):
    """the sweep's (run 1) valid points on the figure's loads, up to the first invalid one"""
    pts = {int(r['offered']): r for r in rows if r['mode'] == mode and r['run'] == '1'}
    out = []
    for x in GRID:
        r = pts.get(x)
        if r is None or r.get('valid') != 'yes':
            break
        out.append((x, float(r[col])))
    return out


def fig_p50(rows, out, data, col='p50_ms', what='p50'):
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
    ax.set_ylabel(f'{what} latency (ms)')
    ax.legend(frameon=False, loc='upper left')
    fig.tight_layout()
    for ext in ('png', 'pdf'):
        fig.savefig(f'{out}.{ext}', dpi=200, bbox_inches='tight')
    plt.close(fig)
    write(data, [dict(configuration=a, offered_calls_per_s=b, **{col: c}) for a, b, c in drawn],
          ['configuration', 'offered_calls_per_s', col])


def fig_host(rows, out, data):
    """host cores (jet2 busy minus login sessions) on the same points as fig_nodpa_p50"""
    pts = {(r['mode'], int(r['offered'])): r for r in rows if r['run'] == '1'}
    fig, ax = plt.subplots(figsize=(3.6, 2.5))
    drawn, right = [], 0
    for mode in MODES:
        c = [(x, float(pts[(mode, x)]['host_cores'])) for x, _ in curve(rows, mode)]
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
    ax.set_ylabel('host CPU (cores)')
    ax.legend(frameon=False, loc='upper left')
    fig.tight_layout()
    for ext in ('png', 'pdf'):
        fig.savefig(f'{out}.{ext}', dpi=200, bbox_inches='tight')
    plt.close(fig)
    write(data, [dict(configuration=a, offered_calls_per_s=b, host_cores=c) for a, b, c in drawn],
          ['configuration', 'offered_calls_per_s', 'host_cores'])


if __name__ == '__main__':
    res, raw, fig = sys.argv[1:4]
    os.makedirs(fig, exist_ok=True)
    os.makedirs(raw, exist_ok=True)
    rows = list(csv.DictReader(open(f'{raw}/nodpa_points.csv'))) if res == '-' else export(res, raw)
    print(len(rows), 'rows')
    style()
    fig_p50(rows, f'{fig}/fig_nodpa_p50', f'{raw}/fig_nodpa_p50.csv')
    fig_p50(rows, f'{fig}/fig_nodpa_p99', f'{raw}/fig_nodpa_p99.csv', 'p99_ms', 'p99')
    fig_host(rows, f'{fig}/fig_nodpa_host', f'{raw}/fig_nodpa_host.csv')
