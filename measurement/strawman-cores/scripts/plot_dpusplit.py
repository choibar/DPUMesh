#!/usr/bin/env python3
"""plot_dpusplit.py SPLIT_CSV OUT_PREFIX (drawn values -> <SPLIT_CSV dir>/<OUT name>.csv): fig_dpu_split - the DPU's CPUs 0-3 (the mesh's 4 cores) of each configuration,
split by what they are spent on (dpu_split.py), at two loads per application (the second shows how the split moves
with load). One panel per application; per configuration a bar per load. Stack, bottom up: kernel networking, other kernel
(scheduling, syscalls, memory, rest), L7 protocol parsing, policy enforcement, telemetry, mTLS, DMA transport, proxy
runtime, not split (proxy frames without symbols and the other processes on CPUs 0-3)."""
import csv, os, sys

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib import font_manager as fm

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
# the policy-split figure's colors for the same parts (measurement/policy-split)
CATS = [('Kernel: networking', ['k_net'], '#eda100'),
        ('Kernel: scheduling, syscalls, memory, other', ['k_sched', 'k_syscall', 'k_mem', 'k_other'], '#f6d38a'),
        ('L7 protocol parsing', ['p_parsing'], '#e87ba4'),
        ('Policy enforcement', ['p_policy'], '#008300'),
        ('Telemetry (metrics, tracing, access log)', ['p_telemetry'], '#8fd18f'),
        ('mTLS', ['p_mtls'], '#6250d6'),
        ('DMA transport', ['p_transport'], '#1f9fb4'),
        ('Proxy runtime', ['p_runtime'], '#e34948'),
        ('Not split (proxy frames without symbols, other processes)', ['p_unknown', 'other_procs'], '#f4b6b5')]
# the configurations' names (measurement/ glossary), broken over lines under the bars
CFGS = [('L2-l7', 'Linkerd as is\nper-node'), ('L2p-l7', 'Linkerd as is\nper-pod'),
        ('L2d-l7', 'Linkerd as is\nover DMA\nper-node'), ('L2pd-l7', 'Linkerd as is\nover DMA\nper-pod'),
        ('S2-l7', 'Optimized\nproxy'), ('D2-l7', 'Optimized\ntransport\n(DPUMesh)')]
APPS = [('ob', 'Online Boutique'), ('dsb', 'DeathStarBench hotelReservation')]


def main():
    src, out = sys.argv[1], sys.argv[2]
    rows = list(csv.DictReader(open(src)))
    drawn = []      # one row per drawn bar: its segments' heights (cores) and total
    fig, axes = plt.subplots(1, 2, figsize=(14.5, 3.5), sharey=True)
    for k, (ax, (app, title)) in enumerate(zip(axes, APPS)):
        rs = [r for r in rows if r['app'] == app]
        rates = sorted({int(r['rate']) for r in rs})
        x = 0.0
        ticks, labels, centers = [], [], []
        for cfg, name in CFGS:
            xs = []
            for rate in rates:
                r = next((r for r in rs if r['cfg'] == cfg and int(r['rate']) == rate), None)
                if r:
                    y = 0.0
                    bar = {'application': title, 'configuration': name.replace('\n', ' '), 'rate_rps': rate}
                    for cname, cols, col in CATS:
                        h = sum(float(r[c] or 0) for c in cols)
                        bar[cname] = h
                        if h > 0:
                            ax.bar(x, h, 0.8, bottom=y, color=col, edgecolor='white', linewidth=0.5, zorder=3)
                            y += h
                    bar['total_dpu_cores_cpus0_3'] = y
                    drawn.append(bar)
                ticks.append(x)
                labels.append(f'{rate:,}')
                xs.append(x)
                x += 1
            centers.append((sum(xs) / len(xs), name))
            x += 0.6
        ax.set_xticks(ticks)
        ax.set_xticklabels(labels, fontsize=7)
        ax.tick_params(axis='x', length=0)
        for cx, name in centers:
            ax.text(cx, -0.42, name, ha='center', va='top', fontsize=7.6, color=INK, clip_on=False)
        ax.set_ylim(0, 4.3)
        ax.set_yticks([0, 1, 2, 3, 4])
        ax.set_title(f'({"ab"[k]}) {title}', loc='left', fontsize=9, color=INK)
        ax.set_xlim(-0.7, x - 0.9)
        ax.set_xlabel('offered load (req/s)', labelpad=40)
    axes[0].set_ylabel('DPU busy cores (CPU 0–3, of 4)')
    hs = [plt.Rectangle((0, 0), 1, 1, facecolor=c, edgecolor=c) for _, _, c in CATS]
    fig.legend(hs[::-1], [n for n, _, _ in CATS][::-1], loc='center left', bbox_to_anchor=(1.0, 0.55), frameon=False, fontsize=7.4)
    fig.tight_layout()
    for ext in ('png', 'pdf'):
        fig.savefig(f'{out}.{ext}', dpi=200, bbox_inches='tight')
    data = os.path.join(os.path.dirname(os.path.abspath(src)), os.path.basename(out) + '.csv')
    with open(data, 'w', newline='') as f:
        w = csv.DictWriter(f, ['application', 'configuration', 'rate_rps'] + [n for n, _, _ in CATS] + ['total_dpu_cores_cpus0_3'])
        w.writeheader(); w.writerows(drawn)
    print('wrote', out, data)


if __name__ == '__main__':
    main()
