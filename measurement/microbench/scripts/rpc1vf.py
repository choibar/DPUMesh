#!/usr/bin/env python3
"""rpc1vf.py SOURCES RAW_DIR FIG_DIR: the one-DPU-core Go gRPC microbench (rpc-size 64 B unary echo, open loop, the proxy on DPU
CPU 1): raw rpc1vf_points.csv / rpc1vf_dpu_cpu.csv (one row per measured point; invalid points kept with the reason) and the
figures. SOURCES = comma-separated <results dir>[:<config>+<config>...] (relative to mesh-bench/results). As measured:
  rpc1vf-asis-20261125-noc6:L1-l7+L1p-l7+L1d-l7+L1pd-l7,rpc1vf-load-s2-20261122-noc6:S2-l7,rpc1vf-aligned-20261123-noc6:D3-l7,rpc1vf-20261120-noc6:N0
rpc1vf.py - RAW_DIR FIG_DIR draws the figures from raw/ only. Each figure's drawn values go to RAW_DIR/<figure>.csv.
  fig_rpc1vf_max, fig_rpc1vf_load    the three designs (Linkerd as is per-node and per-pod, optimized proxy, optimized transport)
  fig_rpc1vf_dma_asis_max, _load     Linkerd as is over TCP against over DMA, per-node and per-pod
  *_max   max throughput: the highest offered load each configuration serves (no failed call, >= 90% of the offered rate,
          p99 < 1 s)
  *_load  (a) p99 latency, (b) the DPU core's busy share, (c) its kernel share, (d) host cores, against achieved calls/s
Configurations (N0 no sidecar stays in raw only): L1-l7 / L1p-l7 Linkerd as is per-node / per-pod (TCP, dedicated VFs); L1d-l7 /
L1pd-l7 Linkerd as is over DMA per-node / per-pod; S2-l7 Optimized proxy (TCP, dedicated VFs); D3-l7 Optimized transport
(DPUMesh, DMA). Names as the measurement/ glossary: NAME in the raw CSVs and under the bars, LEGEND in the curve legends."""
import csv, glob, json, os, sys

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.ticker  # noqa: F401
from matplotlib import font_manager as fm

NAME = {'N0': 'No sidecar', 'L1-l7': 'Linkerd as is per-node', 'L1p-l7': 'Linkerd as is per-pod',
        'L1d-l7': 'Linkerd as is over DMA per-node', 'L1pd-l7': 'Linkerd as is over DMA per-pod', 'S2-l7': 'Optimized proxy',
        'D3-l7': 'Optimized transport (DPUMesh)'}
LEGEND = {'N0': 'No sidecar', 'L1-l7': 'Strawman: Linkerd as is (per-node)', 'L1p-l7': 'Strawman: Linkerd as is (per-pod)',
          'L1d-l7': 'Strawman: Linkerd as is over DMA (per-node)', 'L1pd-l7': 'Strawman: Linkerd as is over DMA (per-pod)',
          'S2-l7': 'Strawman: optimized proxy', 'D3-l7': 'DPUMesh: optimized transport'}
COL = {'N0': '#52514e', 'L1-l7': '#13896f', 'L1p-l7': '#7fc8b3', 'L1d-l7': '#c76b14', 'L1pd-l7': '#eeb26a', 'S2-l7': '#7a5bc4',
       'D3-l7': '#c2399a'}
RES_ROOT = os.path.expanduser('~/microservices-demo/mesh-bench/results')
# the two figure sets, as measurement/strawman-cores: the three designs, and Linkerd as is over TCP against DMA
STEPS = ['L1-l7', 'L1p-l7', 'S2-l7', 'D3-l7']
# The DPU kernel counts /proc/stat time by 1 ms ticks (CONFIG_HZ=1000, no nohz_full); at exactly 1,000 calls/s the call period
# equals the tick and CPU 1's busy varied 0.48-0.64 from point to point against a steady proxy CPU 0.55-0.57, while at 999 and
# 1,001 calls/s it agreed with the proxy CPU within 0.03 (raw/tick_check.csv). The DPU CPU panels leave that rate out.
TICK_RATES = {1000}
DMA_ASIS = ['L1-l7', 'L1d-l7', 'L1p-l7', 'L1pd-l7']


def write(path, rows, cols):
    with open(path, 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for r in rows:
            w.writerow({k: ('' if r.get(k) is None else r.get(k)) for k in cols})


def export(spec, raw):
    """spec: comma-separated <results dir>[:<config>+<config>...]; each directory's <rep>/<config>/r<rate> points, only the
    listed configurations when a list is given"""
    rows, cpus = [], []
    cdirs = []
    for item in spec.split(','):
        res, _, only = item.partition(':')
        only = set(only.split('+')) if only else None
        res = res if os.path.isabs(res) else os.path.join(RES_ROOT, res)
        cdirs += [c for c in sorted(glob.glob(f'{res}/*/*/'))
                  if os.path.basename(c.rstrip('/')) in NAME and (not only or os.path.basename(c.rstrip('/')) in only)]
    for cdir in cdirs:
        cfg = os.path.basename(cdir.rstrip('/'))
        ev = {}
        if os.path.exists(f'{cdir}evidence.json'):
            ev = json.load(open(f'{cdir}evidence.json')).get('evidence', {})
        rates = sorted(int(os.path.basename(d)[1:]) for d in glob.glob(f'{cdir}r*') if os.path.basename(d)[1:].isdigit())
        for rate in rates:
            d = f'{cdir}r{rate}'
            r = dict(config=cfg, configuration=NAME[cfg], offered=rate, source=os.path.relpath(d, RES_ROOT))
            if not os.path.exists(f'{d}/summary.json'):
                r.update(valid='no', invalid_reason='no summary')
                rows.append(r)
                continue
            s = json.load(open(f'{d}/summary.json'))
            bad = []
            if s['errors']:
                bad.append(f"{s['errors']} failed calls")
            if s['achieved'] < 0.9 * rate:
                bad.append(f"{s['achieved']:.0f} of {rate} calls/s completed")
            if s['p99_ms'] >= 1000:
                bad.append('p99 at or above 1 s')
            if (s.get('user_slice') or 0) > 1.0:
                bad.append(f"login sessions {s['user_slice']} cores in the CPU window")
            w = s.get('dpu') or {}
            wc = (w.get('per_cpu') or {}).get('1', {})
            r.update(valid='no' if bad else 'yes', invalid_reason='; '.join(bad), achieved=s['achieved'], errors=s['errors'],
                     p50_ms=s['p50_ms'], p90_ms=s['p90_ms'], p99_ms=s['p99_ms'], host_cores=s.get('host'),
                     login_cores=s.get('user_slice'), server_cores=s.get('server_cores'), client_cores=s.get('client_cores'),
                     dpu_busy_cores=s.get('dpu_busy'), worker_cpu_busy_share=s.get('worker_cpu_busy'),
                     worker_cpu_user_cores=wc.get('user'), worker_cpu_system_cores=wc.get('system'), worker_cpu_irq_cores=wc.get('irq'),
                     worker_cpu_softirq_cores=wc.get('softirq'), worker_cpu_kernel_cores=s.get('worker_cpu_kernel'),
                     cpu0_busy_share=s.get('cpu0_busy'), dpu_window_s=w.get('dt'), host_window_s=s.get('host_window_s'),
                     evidence='; '.join(f'{k}={v}' for k, v in ev.items())[:600])
            rows.append(r)
            for c, v in sorted((w.get('per_cpu') or {}).items(), key=lambda x: (x[0] != 'all', int(x[0]) if x[0].isdigit() else -1)):
                cpus.append(dict(config=cfg, offered=rate, cpu=c, busy_share=v['busy'], user_cores=v['user'],
                                 system_cores=v['system'], irq_cores=v['irq'], softirq_cores=v['softirq']))
    cols = ['config', 'configuration', 'offered', 'valid', 'invalid_reason', 'achieved', 'errors', 'p50_ms', 'p90_ms', 'p99_ms',
            'host_cores', 'login_cores', 'server_cores', 'client_cores', 'dpu_busy_cores', 'worker_cpu_busy_share',
            'worker_cpu_user_cores', 'worker_cpu_system_cores', 'worker_cpu_irq_cores', 'worker_cpu_softirq_cores',
            'worker_cpu_kernel_cores', 'cpu0_busy_share', 'dpu_window_s', 'host_window_s', 'evidence', 'source']
    write(f'{raw}/rpc1vf_points.csv', rows, cols)
    write(f'{raw}/rpc1vf_dpu_cpu.csv', cpus, ['config', 'offered', 'cpu', 'busy_share', 'user_cores', 'system_cores', 'irq_cores',
                                              'softirq_cores'])
    return rows


def plot(rows, out, raw):
    for f in ('NotoSans-Regular.ttf', 'NotoSans-Bold.ttf'):
        p = f'/usr/share/fonts/truetype/noto/{f}'
        if os.path.exists(p):
            fm.fontManager.addfont(p)
    plt.rcParams.update({'font.family': 'Noto Sans', 'font.size': 8.5, 'axes.spines.top': False, 'axes.spines.right': False,
                         'axes.edgecolor': '#52514e', 'axes.labelcolor': '#0b0b0b', 'xtick.color': '#52514e',
                         'ytick.color': '#52514e', 'axes.grid': True, 'grid.color': '#e4e3df', 'grid.linewidth': 0.6,
                         'axes.axisbelow': True})
    num = lambda v: float(v) if v not in ('', None) else None
    ok = {c: sorted((r for r in rows if r['config'] == c and r.get('valid') == 'yes'), key=lambda r: int(r['offered']))
          for c in set(STEPS + DMA_ASIS)}
    for order, tag, xmax, xstep in ((STEPS, 'rpc1vf', 15000, 5000), (DMA_ASIS, 'rpc1vf_dma_asis', 10000, 2500)):
        draw_load(order, ok, num, f'{out}/fig_{tag}_load', f'{raw}/fig_{tag}_load.csv', xmax, xstep)
        draw_max(order, ok, num, f'{out}/fig_{tag}_max', f'{raw}/fig_{tag}_max.csv')


def draw_load(order, ok, num, out, data, xmax, xstep):
    fig, axs = plt.subplots(1, 4, figsize=(13.2, 3.2))
    for ax, t in zip(axs, ['(a) p99 latency', '(b) DPU core: busy share', '(c) DPU core: kernel share', '(d) host CPU']):
        ax.set_title(t, loc='left', fontsize=9.5)
        ax.set_xlabel('achieved throughput (calls/s)')
    axs[0].set_ylabel('ms'); axs[1].set_ylabel('share of the core'); axs[2].set_ylabel('share of the core')
    axs[3].set_ylabel('host busy cores (of 16)')
    for c in order:
        v = ok[c]
        if not v:
            continue
        x = [num(r['achieved']) for r in v]
        kw = dict(color=COL[c], ms=2.8, lw=1.4, marker='o')
        axs[0].plot(x, [num(r['p99_ms']) for r in v], label=LEGEND[c], **kw)
        cv = [r for r in v if int(r['offered']) not in TICK_RATES]
        axs[1].plot([num(r['achieved']) for r in cv], [num(r['worker_cpu_busy_share']) for r in cv], **kw)
        axs[2].plot([num(r['achieved']) for r in cv], [num(r['worker_cpu_kernel_cores']) for r in cv], **kw)
        axs[3].plot(x, [num(r['host_cores']) for r in v], **kw)
    axs[1].set_ylim(0, 1)
    axs[2].set_ylim(0, 1)
    axs[3].set_ylim(0, 16)
    axs[3].set_yticks([0, 4, 8, 12, 16])
    for ax in axs:
        ax.set_xlim(0, xmax)
        ax.set_xticks(range(0, xmax + 1, xstep))
        ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f'{v:,.0f}'))
    axs[0].set_ylim(bottom=0)
    with open(data, 'w', newline='') as f:     # every drawn point, one row each
        w = csv.writer(f)
        w.writerow(['configuration', 'offered_calls_per_s', 'achieved_calls_per_s', 'p99_ms', 'dpu_core_busy_share',
                    'dpu_core_kernel_share', 'host_cores'])
        for c in order:
            for r in ok[c]:
                tick = int(r['offered']) in TICK_RATES     # not drawn in (b), (c)
                w.writerow([LEGEND[c], r['offered'], r['achieved'], r['p99_ms'], '' if tick else r['worker_cpu_busy_share'],
                            '' if tick else r['worker_cpu_kernel_cores'], r['host_cores']])
    fig.legend(*axs[0].get_legend_handles_labels(), loc='upper center', ncol=4, frameon=False, bbox_to_anchor=(0.5, 1.08))
    fig.tight_layout()
    for ext in ('png', 'pdf'):
        fig.savefig(f'{out}.{ext}', dpi=200, bbox_inches='tight')
    plt.close(fig)


def draw_max(order, ok, num, out, data):
    fig, ax = plt.subplots(figsize=(5.6, 2.9))
    top = 0
    bars = []
    steps = [c for c in order if ok[c]]
    for i, c in enumerate(steps):
        best = max(ok[c], key=lambda r: int(r['offered']))     # achieved is within 0.2% of it at every bar
        v = int(best['offered'])
        bars.append([NAME[c], v, best['achieved'], best['p50_ms'], best['p99_ms']])
        ax.bar(i, v, color=COL[c], width=0.6, edgecolor='white')
        ax.text(i, v * 0.97, f'{v:,}', ha='center', va='top', fontsize=8, color='white')
        top = max(top, v)
    # the names broken over two lines: the placement, or the DPUMesh tag, on the second
    ax.set_xticks(range(len(steps)), [NAME[c].replace(' per-', '\nper-').replace(' (DPUMesh)', '\n(DPUMesh)') for c in steps],
                  fontsize=7.6)
    ax.set_ylabel('max throughput (calls/s)')
    ax.set_ylim(0, top * 1.08)
    ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda y, _: f'{y:,.0f}'))
    ax.grid(axis='x', visible=False)
    fig.tight_layout()
    for ext in ('png', 'pdf'):
        fig.savefig(f'{out}.{ext}', dpi=200, bbox_inches='tight')
    plt.close(fig)
    with open(data, 'w', newline='') as f:     # one row per bar (the bar = max_offered_calls_per_s)
        w = csv.writer(f)
        w.writerow(['configuration', 'max_offered_calls_per_s', 'achieved_calls_per_s_at_max', 'p50_ms_at_max', 'p99_ms_at_max'])
        w.writerows(bars)


if __name__ == '__main__':
    res, raw, fig = sys.argv[1:4]
    os.makedirs(fig, exist_ok=True)
    if res == '-':
        rows = list(csv.DictReader(open(f'{raw}/rpc1vf_points.csv')))
    else:
        os.makedirs(raw, exist_ok=True)
        rows = export(res, raw)
    print(len(rows), 'rows')
    plot(rows, fig, raw)
