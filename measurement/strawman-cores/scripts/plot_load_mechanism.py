#!/usr/bin/env python3
"""plot_load_mechanism.py MECH_CSV OUT_PREFIX (drawn values -> <MECH_CSV dir>/<OUT name>.csv): fig_load_mechanism - why the two optimized configurations use about the same DPU
cores at one load but reach very different maxima (OB, 4 DPU cores, W=4; load_mechanism.py's rows).
  (a) Optimized proxy, (b) Optimized transport: the DPU CPU (CPUs 0-3) one request takes at each load, split by what it is
      spent on (dpu_split.py's categories, the colors of fig_dpu_split), against the achieved req/s
  (c) how often a worker thread went to sleep (voluntary context switches) per request
  (d) packets per request through the DPU's PF1 SF (the TCP configurations' path to the pods)
Points with dropped requests are left out (raw keeps them)."""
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
CATS = [('Kernel: networking', ['k_net'], '#eda100'),
        ('Kernel: scheduling, syscalls, memory, other', ['k_sched', 'k_syscall', 'k_mem', 'k_other'], '#f6d38a'),
        ('L7 protocol parsing', ['p_parsing'], '#e87ba4'),
        ('Policy enforcement', ['p_policy'], '#008300'),
        ('Telemetry (metrics, tracing, access log)', ['p_telemetry'], '#8fd18f'),
        ('mTLS', ['p_mtls'], '#6250d6'),
        ('DMA transport', ['p_transport'], '#1f9fb4'),
        ('Proxy runtime', ['p_runtime'], '#e34948'),
        ('Not split (proxy frames without symbols, other processes)', ['p_unknown', 'other_procs'], '#f4b6b5')]
# the two configurations' names as the other strawman figures' legends show them (measurement/ glossary)
CFG = [('S2-l7', 'Strawman: optimized proxy', '#7a5bc4'), ('D2-l7', 'DPUMesh: optimized transport', '#c2399a')]
XMAX, W = 3400, 150


def main():
    src, out = sys.argv[1], sys.argv[2]
    rows = [r for r in csv.DictReader(open(src)) if int(float(r['dropped'] or 0)) == 0]
    by = {c: sorted((r for r in rows if r['cfg'] == c), key=lambda r: float(r['achieved_rps'])) for c, _, _ in CFG}
    fig, axs = plt.subplots(2, 2, figsize=(10.4, 6.6))
    drawn = {}      # (configuration, achieved) -> the bar segments (core-us per request) and the two line values
    for k, (ax, (cfg, name, _)) in enumerate(zip(axs[0], CFG)):
        for r in by[cfg]:
            x, y = float(r['achieved_rps']), 0.0
            d = drawn.setdefault((name, x), {'configuration': name, 'rate_rps': r['rate'], 'achieved_rps': x})
            for cname, cols, col in CATS:
                h = sum(float(r[f'{c}_us_per_req'] or 0) for c in cols)
                d[f'{cname} (core-us per request)'] = h
                if h > 0:
                    ax.bar(x, h, W, bottom=y, color=col, edgecolor='white', linewidth=0.5, zorder=3)
                    y += h
        ax.set_title(f'({"ab"[k]}) {name}', loc='left', fontsize=9, color=INK)
        ax.set_ylim(0, 8000)
        ax.set_ylabel('DPU CPU per request (core-µs)')
    for ax, (key, title, ylab, ymax) in zip(axs[1], (('worker_sleeps_per_req', '(c) Worker sleeps per request', 'sleeps per request', 22),
                                                      ('sf_pkts_per_req', '(d) Packets per request on the DPU\'s network port',
                                                       'packets per request', 110))):
        for cfg, name, col in CFG:
            v = by[cfg]
            ax.plot([float(r['achieved_rps']) for r in v], [float(r[key]) for r in v], color=col, marker='o', ms=3.5, lw=1.6, zorder=3)
            for r in v:
                drawn[(name, float(r['achieved_rps']))][ylab] = float(r[key])
        ax.set_title(title, loc='left', fontsize=9, color=INK)
        ax.set_ylim(0, ymax)
        ax.set_ylabel(ylab)
    for ax in axs.flat:
        ax.set_xlim(0, XMAX)
        ax.set_xticks(range(0, XMAX + 1, 500))
        ax.set_xlabel('achieved throughput (req/s)')
        ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f'{v:,g}'))
        ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f'{v:,g}'))
    # the legend lists the categories with a non-zero value in this figure
    shown = [(n, c) for n, cols, c in CATS if any(float(r[f'{k}_us_per_req'] or 0) > 0 for v in by.values() for r in v for k in cols)]
    hs = [plt.Rectangle((0, 0), 1, 1, facecolor=c, edgecolor=c) for _, c in shown]
    fig.legend(hs[::-1], [n for n, _ in shown][::-1], loc='center left', bbox_to_anchor=(1.0, 0.74), frameon=False, fontsize=7.4)
    ls = [Line2D([0], [0], color=c, marker='o', ms=3.5, lw=1.6) for _, _, c in CFG]
    fig.legend(ls, [n for _, n, _ in CFG], loc='center left', bbox_to_anchor=(1.0, 0.26), frameon=False, fontsize=7.4)
    fig.tight_layout()
    for ext in ('png', 'pdf'):
        fig.savefig(f'{out}.{ext}', dpi=200, bbox_inches='tight')
    data = os.path.join(os.path.dirname(os.path.abspath(src)), os.path.basename(out) + '.csv')
    names = [n for _, n, _ in CFG]     # Optimized proxy first, then Optimized transport; each by achieved req/s
    rows = [drawn[k] for k in sorted(drawn, key=lambda k: (names.index(k[0]), k[1]))]
    with open(data, 'w', newline='') as f:
        w = csv.DictWriter(f, list(rows[0])); w.writeheader(); w.writerows(rows)
    print('wrote', out, data)


if __name__ == '__main__':
    main()
