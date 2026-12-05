#!/usr/bin/env python3
"""plot_gap_by_workload.py GAP_CSV OUT_PREFIX (drawn values -> <GAP_CSV dir>/<OUT name>.csv): fig_gap_by_workload - for four workloads, the DPU CPU one request takes and the
packets one request sends through the DPU, as the load rises, for Optimized proxy (TCP) and Optimized transport (DPUMesh, DMA).
  columns: OB (4 DPU cores), DSB (4 DPU cores), microbench (1 DPU core, Go gRPC, open loop), closed loop (4 DPU cores,
           h2load, k requests outstanding per connection)
  row 1:   DPU CPU per request (mesh CPUs' busy / achieved per second)
  row 2:   packets per request on the DPU's PF1 SF (the TCP path)
x: achieved req/s (calls/s) for the open-loop workloads, k for the closed loop. Points with failed or dropped requests are
left out (raw keeps them)."""
import csv, os, sys

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib import font_manager as fm
from matplotlib.lines import Line2D
from matplotlib.ticker import FuncFormatter

for f in ('NotoSans-Regular.ttf', 'NotoSans-Bold.ttf'):
    try:
        fm.fontManager.addfont(f'/usr/share/fonts/truetype/noto/{f}')
    except Exception:
        pass
plt.rcParams.update({'font.family': 'Noto Sans', 'font.size': 8.5, 'axes.spines.top': False, 'axes.spines.right': False,
                     'axes.edgecolor': '#52514e', 'axes.labelcolor': '#0b0b0b', 'xtick.color': '#52514e',
                     'ytick.color': '#52514e', 'axes.grid': True, 'axes.grid.axis': 'y', 'grid.color': '#e4e3df',
                     'grid.linewidth': 0.6, 'axes.axisbelow': True})
INK = '#0b0b0b'
# the two configurations' names as the other strawman figures' legends show them (measurement/ glossary)
SIDE = [('tcp', 'Strawman: optimized proxy', '#7a5bc4'), ('dma', 'DPUMesh: optimized transport', '#c2399a')]
COLS = [('OB', 'OB, 4 DPU cores', 'achieved throughput (req/s)'),
        ('DSB', 'DSB, 4 DPU cores', 'achieved throughput (req/s)'),
        ('microbench', 'microbench, 1 DPU core', 'achieved throughput (calls/s)'),
        ('closed loop', 'closed loop, 4 DPU cores', 'requests outstanding per connection')]


def ok(r):
    f = str(r['failed']).strip()
    return f in ('0', '0.0', '')


def main():
    rows = [r for r in csv.DictReader(open(sys.argv[1])) if ok(r)]
    fig, axs = plt.subplots(2, 4, figsize=(12.4, 5.6))
    drawn = []      # one row per drawn point: row 1's and row 2's value at that x
    for j, (wl, title, xl) in enumerate(COLS):
        closed = wl == 'closed loop'
        for side, name, col in SIDE:
            v = sorted((r for r in rows if r['workload'] == wl and r['side'] == side),
                       key=lambda r: float(r['load'] if closed else r['achieved_per_s']))
            if not v:
                continue
            ks = [float(r['load']) for r in v]
            # microbench at exactly 1,000 calls/s: the DPU's /proc/stat busy (1 ms ticks) is not usable there, see
            # measurement/microbench/raw/tick_check.csv; row 1 leaves that point out, row 2 (NIC counters) keeps it
            cpu_ok = [not (wl == 'microbench' and float(r['load']) == 1000) for r in v]
            x = list(range(len(ks))) if closed else [float(r['achieved_per_s']) for r in v]
            y1 = [float(r['busy_us_per_req']) for r in v]
            y2 = [float(r['pkts_per_req']) if r['pkts_per_req'] not in ('', None) else None for r in v]
            axs[0][j].plot([p for p, k in zip(x, cpu_ok) if k], [p for p, k in zip(y1, cpu_ok) if k], color=col, marker='o', ms=3,
                           lw=1.5, zorder=3)
            for r, a, b, k in zip(v, y1, y2, cpu_ok):
                drawn.append({'workload': wl, 'configuration': name, 'x': xl,
                              'x_value': r['load'] if closed else r['achieved_per_s'],
                              'dpu_cpu_per_request_core_us': a if k else '', 'packets_per_request_dpu_port': '' if b is None else b})
            axs[1][j].plot(x, y2, color=col, marker='o', ms=3, lw=1.5, zorder=3)
            if closed:
                for a in (axs[0][j], axs[1][j]):
                    a.set_xticks(range(len(ks)))
                    a.set_xticklabels([f'{k:.0f}' for k in ks])
        axs[0][j].set_title(f'({"abcd"[j]}) {title}', loc='left', fontsize=8.8, color=INK)
        axs[1][j].set_title(f'({"efgh"[j]}) {title}', loc='left', fontsize=8.8, color=INK)
        for a in (axs[0][j], axs[1][j]):
            a.set_xlabel(xl)
            a.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f'{v:,g}'))
            if not closed:
                a.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f'{v:,g}'))
            a.set_ylim(bottom=0)
            if not closed:
                a.set_xlim(left=0)
    axs[0][0].set_ylabel('DPU CPU per request (core-µs)')
    axs[1][0].set_ylabel('packets per request on the DPU port')
    hs = [Line2D([0], [0], color=c, marker='o', ms=3, lw=1.5) for _, _, c in SIDE]
    fig.legend(hs, [n for _, n, _ in SIDE], loc='upper center', bbox_to_anchor=(0.5, 1.04), ncol=2, frameon=False)
    fig.tight_layout()
    for ext in ('png', 'pdf'):
        fig.savefig(f'{sys.argv[2]}.{ext}', dpi=200, bbox_inches='tight')
    data = os.path.join(os.path.dirname(os.path.abspath(sys.argv[1])), os.path.basename(sys.argv[2]) + '.csv')
    with open(data, 'w', newline='') as f:
        w = csv.DictWriter(f, list(drawn[0])); w.writeheader(); w.writerows(drawn)
    print('wrote', sys.argv[2], data)


if __name__ == '__main__':
    main()
