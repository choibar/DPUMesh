#!/usr/bin/env python3
"""plot_dpu8.py RAW_DIR FIG_DIR: the strawman load curves from raw/ (matplotlib).
  fig_steps_ob, fig_steps_dsb          Linkerd as is (per-node, per-pod), optimized proxy and optimized transport:
                                       what each design reaches on the DPU's cores
  fig_dma_asis_ob, fig_dma_asis_dsb    Linkerd as is over TCP and over DMA, per-node and per-pod: what the transport alone
                                       changes
Each figure's drawn values go to RAW_DIR/<figure>.csv (one row per drawn point).
Panels: (a) p99 latency (a curve ends at the first load whose p99 reaches 1 s: the maximum is the load before), (b) DPU CPU
(the mesh's cores: the limit), (c) host CPU (not the limit), each against the achieved throughput.
What every mark means is in ../fig/README.md (the figures carry no notes)."""
import csv, os, sys
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib import font_manager as fm
from matplotlib.lines import Line2D
from matplotlib.ticker import FuncFormatter

for f in ('NotoSans-Regular.ttf', 'NotoSans-Bold.ttf'):
    p = f'/usr/share/fonts/truetype/noto/{f}'
    if os.path.exists(p):
        fm.fontManager.addfont(p)
plt.rcParams.update({'font.family': 'Noto Sans', 'font.size': 8.5, 'axes.spines.top': False, 'axes.spines.right': False,
                     'axes.edgecolor': '#52514e', 'axes.labelcolor': '#0b0b0b', 'xtick.color': '#52514e',
                     'ytick.color': '#52514e', 'axes.grid': True, 'grid.color': '#e4e3df', 'grid.linewidth': 0.6,
                     'axes.axisbelow': True})
INK, GREY = '#0b0b0b', '#52514e'
# The configurations as curves_*.csv's `mesh` column names them (export_dpu8.py LABEL): the names the figures show.
S1, S2, S3 = 'Strawman: Linkerd as is (per-node)', 'Strawman: optimized proxy', 'DPUMesh: optimized transport'
S1P = 'Strawman: Linkerd as is (per-pod)'     # chain-dpu8.sh (2026-11-20): Linkerd as is per-pod
# chain-dmaasis.sh (2026-11-22): Linkerd as is over DPUMesh's DMA transport, per-node and per-pod
S1D, S1PD = 'Strawman: Linkerd as is over DMA (per-node)', 'Strawman: Linkerd as is over DMA (per-pod)'
LABEL = {m: m for m in (S1, S1P, S1D, S1PD, S2, S3)}
COL = {S1: '#13896f', S1P: '#7fc8b3', S1D: '#c76b14', S1PD: '#eeb26a', S2: '#7a5bc4', S3: '#c2399a'}
NCPU = int(os.environ.get('DPU_NCPU', '4'))


def num(v):
    return float(v) if v not in ('', None) else None


def load(path):
    """(mesh, run) -> points"""
    curves = {}
    for r in csv.DictReader(open(path)):
        curves.setdefault((r['mesh'], r.get('run') or 'final'), []).append(
            dict(rate=float(r['rate_rps']), x=num(r['achieved_rps']), host=num(r['host_cores']), dpu=num(r['dpu_cores']),
                 user=num(r.get('dpu_user_cores')), kern=num(r.get('dpu_kernel_cores')), p50=num(r['p50_ms']),
                 p99=num(r['p99_ms']), bad=r['status'] != 'clean'))
    for v in curves.values():
        v.sort(key=lambda p: p['rate'])
    return curves


def upto_max(pts):
    """the points up to the maximum: the last load whose p99 is below 1,000 ms"""
    sel = []
    for p in pts:
        if (p['p99'] or 0) >= 1000:
            break
        sel.append(p)
    return sel


def ended(pts, key, cut):
    """the points up to the first that reaches the latency cut"""
    sel = []
    for p in pts:
        if p[key] is None:
            break
        sel.append(p)
        if cut and p[key] >= cut:
            break
    return sel


def save(fig, out):
    fig.tight_layout()
    for ext in ('png', 'pdf'):
        fig.savefig(f'{out}.{ext}', dpi=160, bbox_inches='tight')
    plt.close(fig)


STEPS = [S1, S1P, S2, S3]           # fig_steps: the three designs (Linkerd as is placed per-node and per-pod)
DMA_ASIS = [S1, S1D, S1P, S1PD]     # fig_dma_asis: Linkerd as is, TCP against DMA


def draw_curves(curves, wl, order, xmax, out, data_out):
    panels = [('p99', '(a) p99 latency', 'ms', 1000, 1000), ('dpu', '(b) DPU CPU', f'busy cores (of {NCPU})', NCPU, None),
              ('host', '(c) host CPU', 'host busy cores (of 16)', 16, None)]
    fig, axs = plt.subplots(1, 3, figsize=(10.2, 3.2))
    dropped = False
    drawn = {}      # (mesh, rate) -> the values this figure draws for that point, one row of data_out
    for mesh in order:
        pts = [p for p in curves.get((mesh, 'final'), []) if p['rate'] >= 250]
        for ax, (key, _, _, _, cut) in zip(axs, panels):
            sel = ended(upto_max(pts) if key in ('host', 'dpu') else pts, key, cut)
            if not sel:
                continue
            ax.plot([p['x'] for p in sel], [p[key] for p in sel], color=COL[mesh], lw=2, marker='o', markersize=3,
                    label=LABEL[mesh], zorder=3)
            for p in sel:
                d = drawn.setdefault((mesh, p['rate']), {'configuration': LABEL[mesh], 'rate_rps': p['rate'],
                                                         'achieved_rps': p['x'], 'dropped_requests': 'yes' if p['bad'] else 'no'})
                d[{'p99': 'p99_ms', 'dpu': 'dpu_cores_cpus0_3', 'host': 'host_cores'}[key]] = p[key]
            bad = [p for p in sel if p['bad']]
            dropped = dropped or bool(bad)
            ax.plot([p['x'] for p in bad], [p[key] for p in bad], linestyle='none', marker='o', markersize=4.5, color=COL[mesh],
                    markerfacecolor='white', markeredgewidth=1.2, zorder=4)
    step = 500 if xmax <= 2000 else 1000 if xmax <= 4000 else 2000 if xmax <= 8000 else 3000
    for ax, (key, t, ylabel, top, _) in zip(axs, panels):
        ax.set_title(t, loc='left', fontsize=9, color=INK)
        ax.set_ylabel(ylabel)
        ax.set_ylim(0, top)
        if top == 16:
            ax.set_yticks([0, 4, 8, 12, 16])
        ax.set_xlim(0, xmax)
        ax.set_xticks(list(range(0, xmax + 1, step)))
        ax.set_xlabel('achieved throughput (req/s)')
        ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f'{v:,g}'))
        ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _, t=top: f'{v:,g}' if t != NCPU else f'{v:,.1f}'))
    h, l = axs[0].get_legend_handles_labels()
    if dropped:
        h.append(Line2D([], [], linestyle='none', marker='o', markersize=4.5, color=GREY, markerfacecolor='white',
                        markeredgewidth=1.2))
        l.append('point with dropped requests')
    # two rows: a column per pair (per-node / per-pod), the dropped-point marker in a column of its own
    fig.legend(h, l, loc='upper center', bbox_to_anchor=(0.5, 1.12), ncol=(len(h) + 1) // 2, frameon=False)
    save(fig, out)
    # every drawn point: (a) has the points up to the first p99 >= 1 s, (b) and (c) the points up to the maximum
    with open(data_out, 'w', newline='') as f:
        w = csv.DictWriter(f, ['configuration', 'rate_rps', 'achieved_rps', 'p99_ms', 'dpu_cores_cpus0_3', 'host_cores',
                               'dropped_requests'], restval='')
        w.writeheader()
        w.writerows(drawn[k] for k in sorted(drawn, key=lambda k: (order.index(k[0]), k[1])))


def main():
    raw, figdir = sys.argv[1], sys.argv[2]
    ob, dsb = load(f'{raw}/curves_ob.csv'), load(f'{raw}/curves_dsb.csv')
    for wl, cur, order, xmax, name in (('ob', ob, STEPS, 4000, 'fig_steps_ob'), ('dsb', dsb, STEPS, 12000, 'fig_steps_dsb'),
                                        ('ob', ob, DMA_ASIS, 2000, 'fig_dma_asis_ob'), ('dsb', dsb, DMA_ASIS, 5000, 'fig_dma_asis_dsb')):
        draw_curves(cur, wl, order, xmax, f'{figdir}/{name}', f'{raw}/{name}.csv')
    print('figures ->', figdir)


if __name__ == '__main__':
    main()
