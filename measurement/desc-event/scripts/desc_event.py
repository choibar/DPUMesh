#!/usr/bin/env python3
"""desc_event.py SOURCES RAW_DIR FIG_DIR: how the reverse DPA thread hands a descriptor to the host, one DPU worker, both
pods on jet2 (rpc-size 64 B unary echo, 1 connection, open loop, 5 s warm-up + 10 s measured per point), the worker
busy-polling, the DPU's mock control plane (the intra microbench of measurement/no-dpa). Raw desc_event_points.csv (one
row per measured point; invalid points kept with the reason), fig_desc_event_max (the highest valid load of each
configuration), fig_desc_event_p50 / _p99 (latency against the offered load at 500 calls/s and every 2,000) and
fig_desc_event_host (host CPU on the same points).
SOURCES = comma-separated <results dir>:<run dir>=<mode>+... (results dirs relative to mesh-bench/results); a run dir's
trailing -<x> names its round: -<n> the rate sweep of round n, -f<n> round n's points at the limit (250 apart).
As exported (2026-12-08): descev-intra-quick-20261208-noc6:e-1=E+mbp-1=Mbp (one sweep each, 500 then every 2,000).
desc_event.py - RAW_DIR FIG_DIR draws the figures from raw/ only; their drawn values go to RAW_DIR/fig_desc_event_*.csv.
Modes (../scripts/harness/chain-descev.sh): Mbp DPUMesh as is (the DPA stores the descriptor in the host's slot ring and
a new value into the flow slot's sync event word, which wakes the host; the host reads every descriptor the wake covers),
E descriptor events (the DPA sends each descriptor as a Comch message to the host flow slot's consumer; every descriptor
is one consumer completion). Both DMESH_BUSY_POLL=1; DPU -> host only (host -> DPU is the same in both).
Validity: no failed call, >= 90% of the offered rate completed, p99 < 1 s. Every axis linear and from 0."""
import csv, glob, json, os, sys

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.ticker
from matplotlib import font_manager as fm

RES_ROOT = os.path.expanduser('~/microservices-demo/mesh-bench/results')
NAME = {'Mbp': 'DPUMesh (ring + wake)', 'E': 'Descriptor events'}
COL = {'Mbp': '#c2399a', 'E': '#1f8a70'}
MODES = ['Mbp', 'E']
GRID = [500] + list(range(2000, 40001, 2000))      # the p50 figure's loads, as measurement/no-dpa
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
            tag = d.rsplit('-', 1)[-1]
            rnd, part = (tag[1:], 'limit') if tag.startswith('f') else (tag, 'sweep')
            cdir = f'{res}/{d}/D3-l7/'
            meta = json.load(open(f'{cdir}meta.json')) if os.path.exists(f'{cdir}meta.json') else {}
            rates = sorted(int(os.path.basename(p)[1:]) for p in glob.glob(f'{cdir}r*') if os.path.basename(p)[1:].isdigit())
            for rate in rates:
                p = f'{cdir}r{rate}'
                r = dict(mode=mode, configuration=NAME[mode], round=rnd, part=part, offered=rate,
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
    cols = ['mode', 'configuration', 'round', 'part', 'offered', 'valid', 'invalid_reason', 'achieved', 'errors', 'p50_ms',
            'p90_ms', 'p99_ms', 'host_cores', 'login_cores', 'server_cores', 'client_cores', 'proxy_cores',
            'worker_cpu_busy', 'cpu0_busy', 'dpu_window_s', 'host_window_s', 'dpu_proxy_env', 'source']
    write(f'{raw}/desc_event_points.csv', rows, cols)
    return rows


def maxima(rows):
    """{mode: {round: highest valid offered load of the round's sweep and limit points}}"""
    out = {}
    for r in rows:
        if r['valid'] == 'yes':
            m = out.setdefault(r['mode'], {})
            m[r['round']] = max(m.get(r['round'], 0), int(r['offered']))
    return out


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
    """round 1's sweep: valid points on the figure's loads, up to the first invalid one"""
    pts = {int(r['offered']): r for r in rows if r['mode'] == mode and r['round'] == '1' and r['part'] == 'sweep'}
    out = []
    for x in GRID:
        r = pts.get(x)
        if r is None or r.get('valid') != 'yes':
            break
        out.append((x, float(r[col])))
    return out


def save(fig, out):
    fig.tight_layout()
    for ext in ('png', 'pdf'):
        fig.savefig(f'{out}.{ext}', dpi=200, bbox_inches='tight')
    plt.close(fig)


def fig_curve(rows, out, data, col, ylabel):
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
    save(fig, out)
    write(data, [dict(configuration=a, offered_calls_per_s=b, **{col: c}) for a, b, c in drawn],
          ['configuration', 'offered_calls_per_s', col])


def fig_max(rows, out, data):
    """the highest valid offered load of round 1 (sweep at 500 and every 2,000)"""
    mx = maxima([r for r in rows if r['round'] == '1'])
    fig, ax = plt.subplots(figsize=(2.6, 2.5))
    drawn = []
    for i, mode in enumerate(MODES):
        v = (mx.get(mode) or {}).get('1')
        if v is None:
            continue
        ax.bar(i, v, width=0.6, color=COL[mode])
        ax.text(i, v, f'{v:,}', ha='center', va='bottom', fontsize=8)
        drawn.append(dict(configuration=NAME[mode], max_valid_calls_per_s=v))
    ax.set_xticks(range(len(MODES)))
    ax.set_xticklabels([{'Mbp': 'DPUMesh\n(ring + wake)', 'E': 'Descriptor\nevents'}[m] for m in MODES])
    ax.set_xlim(-0.6, len(MODES) - 0.4)
    ax.set_ylim(0, 25000)
    ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f'{v:,.0f}'))
    ax.set_ylabel('max throughput (calls/s)')
    ax.grid(axis='x', visible=False)
    save(fig, out)
    write(data, drawn, ['configuration', 'max_valid_calls_per_s'])


if __name__ == '__main__':
    res, raw, fig = sys.argv[1:4]
    os.makedirs(fig, exist_ok=True)
    os.makedirs(raw, exist_ok=True)
    rows = list(csv.DictReader(open(f'{raw}/desc_event_points.csv'))) if res == '-' else export(res, raw)
    print(len(rows), 'rows')
    print(json.dumps(maxima(rows), indent=1))
    style()
    fig_max(rows, f'{fig}/fig_desc_event_max', f'{raw}/fig_desc_event_max.csv')
    fig_curve(rows, f'{fig}/fig_desc_event_p50', f'{raw}/fig_desc_event_p50.csv', 'p50_ms', 'p50 latency (ms)')
    fig_curve(rows, f'{fig}/fig_desc_event_p99', f'{raw}/fig_desc_event_p99.csv', 'p99_ms', 'p99 latency (ms)')
    fig_curve(rows, f'{fig}/fig_desc_event_host', f'{raw}/fig_desc_event_host.csv', 'host_cores', 'host CPU (cores)')
