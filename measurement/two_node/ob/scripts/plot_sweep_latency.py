#!/usr/bin/env python3
"""Plot OB sweep latency against successful throughput."""

import argparse
import json
from pathlib import Path
from typing import NamedTuple

import matplotlib

matplotlib.use('Agg')

import matplotlib.pyplot as plt
from matplotlib.backends.backend_pdf import PdfPages
from matplotlib.lines import Line2D
from matplotlib.ticker import FixedLocator, FuncFormatter, MaxNLocator, NullLocator


LATENCY_TICKS_MS = (1, 10, 100, 1000)
STYLES = {
    'Linkerd': ('#087F76', 'o'),
    'DPUMesh': ('#7045AB', 's'),
}


class Point(NamedTuple):
    offered_rps: int
    success_rps: float
    p50_ms: float
    p99_ms: float
    dropped: bool
    remeasured: bool = False


def read_sweep(run):
    provenance = run / 'point-provenance.json'
    replaced = set(json.loads(provenance.read_text())['replaced_rps']) if provenance.is_file() else set()
    points = []
    for path in (run / 'points').glob('*/summary.json'):
        row = json.loads(path.read_text())
        if row.get('usable', True):
            rate = row['offered_rps']
            points.append(Point(rate, row['success_rps'], row['p50_ms'], row['p99_ms'],
                                bool(row.get('dropped_iterations', row.get('dropped'))), rate in replaced))
    if not points:
        raise ValueError(f'{run}: no usable point summaries')
    return sorted(points)


def draw_curve(ax, points, metric, color, marker):
    for previous, current in zip(points, points[1:]):
        ax.plot([previous.success_rps / 1000, current.success_rps / 1000],
                [getattr(previous, metric), getattr(current, metric)],
                '--' if current.dropped else '-', color=color, lw=1.7, zorder=2)
    groups = (
        ([p for p in points if not p.dropped and not p.remeasured], marker, color, 'white', .45),
        ([p for p in points if p.remeasured and not p.dropped], 'D', 'white', color, 1.4),
        ([p for p in points if p.dropped], 'x', 'none', color, 1.35),
    )
    for group, symbol, face, edge, width in groups:
        ax.plot([p.success_rps / 1000 for p in group], [getattr(p, metric) for p in group],
                ls='none', marker=symbol, ms=4 if symbol == marker else 6,
                mfc=face, mec=edge, mew=width, color=color, zorder=3)


def make_figure(series, footer):
    points = [p for curve in series.values() for p in curve]
    x_max = max(p.success_rps for p in points) / 1000
    fig, axes = plt.subplots(1, 2, figsize=(11.6, 5.2), sharex=True, sharey=True)
    fig.subplots_adjust(left=.082, right=.978, top=.75, bottom=.215, wspace=.155)
    fig.text(.08, .944, 'Online Boutique sweep latency', fontsize=18, fontweight='semibold')
    fig.text(.08, .893, 'Points follow increasing offered load · Values above 1,000 ms are clipped',
             color='#475467')

    for ax, metric, label in zip(axes, ('p50_ms', 'p99_ms'), ('Median latency (p50)', 'Tail latency (p99)')):
        ax.set_title(label, loc='left', fontweight='semibold', pad=8)
        ax.set_yscale('log')
        ax.set_ylim(LATENCY_TICKS_MS[0], LATENCY_TICKS_MS[-1])
        ax.set_xlim(0, x_max * 1.05 if x_max else 1)
        ax.xaxis.set_major_locator(MaxNLocator(nbins=7))
        ax.yaxis.set_major_locator(FixedLocator(LATENCY_TICKS_MS))
        ax.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f'{value:,g}'))
        ax.yaxis.set_minor_locator(NullLocator())
        ax.grid(axis='y', which='major', color='#DFE5EB', lw=.7)
        ax.grid(axis='x', which='major', color='#EEF1F4', lw=.55)
        ax.tick_params(axis='both', length=0, pad=6)
        for spine in ('top', 'right'):
            ax.spines[spine].set_visible(False)
        for spine in ('bottom', 'left'):
            ax.spines[spine].set_color('#C2CAD4')
        ax.set_xlabel('Successful throughput (kRPS)', labelpad=8)
        for mesh, curve in series.items():
            draw_curve(ax, curve, metric, *STYLES[mesh])
    axes[0].set_ylabel('End-to-end HTTP latency (ms, log scale)', labelpad=8)

    handles = [Line2D([], [], color=color, marker=marker, lw=1.7, label=mesh)
               for mesh in series for color, marker in [STYLES[mesh]]]
    fig.legend(handles=handles, loc='lower left', bbox_to_anchor=(.08, .802), ncol=len(handles),
               frameon=False, handlelength=2.15, columnspacing=1.6, borderaxespad=0)
    keys = [Line2D([], [], color='#475467', ls='--', marker='x', label='Point with k6 drops')]
    if any(p.remeasured for p in points):
        keys.append(Line2D([], [], color='#475467', ls='none', marker='D', mfc='white',
                           label='Remeasured point'))
    fig.legend(handles=keys, loc='lower left', bbox_to_anchor=(.08, .08), ncol=len(keys),
               frameon=False, borderaxespad=0, fontsize=8.8)
    fig.text(.08, .039, footer, fontsize=8, color='#475467')
    return fig


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--linkerd', type=Path, required=True, help='Linkerd sweep result directory')
    parser.add_argument('--dpumesh', type=Path, required=True, help='DPUMesh sweep result directory')
    parser.add_argument('--output', type=Path, required=True, help='Output directory for PNG and PDF')
    args = parser.parse_args()
    plt.rcParams.update({'pdf.fonttype': 42, 'savefig.facecolor': 'white'})

    try:
        series = {'Linkerd': read_sweep(args.linkerd), 'DPUMesh': read_sweep(args.dpumesh)}
    except (OSError, ValueError, KeyError) as error:
        parser.error(str(error))

    fig = make_figure(series, f'Linkerd   {args.linkerd.name}\nDPUMesh   {args.dpumesh.name}')
    args.output.mkdir(parents=True, exist_ok=True)
    fig.savefig(args.output / 'latency-current.png', dpi=190)
    with PdfPages(args.output / 'latency-curves.pdf') as pdf:
        pdf.savefig(fig)
    plt.close(fig)
    print(args.output / 'latency-curves.pdf')


if __name__ == '__main__':
    main()
