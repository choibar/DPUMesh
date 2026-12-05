#!/usr/bin/env python3
"""plot_pcost.py SPLIT_CSV OUT_PREFIX APP_NAME [RATES]: fig_policy_split - host CPU of each configuration split by what it is
spent on (pcost_split_2n.py: SERVER=both, the default, is the two servers' sum; SERVER=jet1 or jet2 one server), one panel
per load (drawn values -> <SPLIT_CSV dir>/<OUT name>.csv, one row per bar). Bars per panel: no sidecar; per mesh L7 proxy
path only (L7) and every supported policy (All).
Stack, bottom up: host application, RPC library, host kernel (networking), mesh networking + kernel, L7 protocol parsing,
policy enforcement, telemetry, mTLS, proxy runtime, kernel outside any process, management (incl. mesh agents)."""
import csv, os, sys

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib import font_manager as fm

for f in ('NotoSans-Regular.ttf', 'NotoSans-Bold.ttf'):
    p = f'/usr/share/fonts/truetype/noto/{f}'
    try:
        fm.fontManager.addfont(p)
    except Exception:
        pass
plt.rcParams.update({'font.family': 'Noto Sans', 'font.size': 8.5, 'axes.spines.top': False, 'axes.spines.right': False,
                     'axes.edgecolor': '#52514e', 'axes.labelcolor': '#0b0b0b', 'xtick.color': '#52514e',
                     'ytick.color': '#52514e', 'axes.grid': True, 'axes.grid.axis': 'y', 'grid.color': '#e4e3df',
                     'grid.linewidth': 0.6, 'axes.axisbelow': True})
INK, MUTED = '#0b0b0b', '#52514e'
# (label, csv columns summed, color); host side neutral steps, the mesh's parts the palette's slots 4-8 in order
CATS = [('Host application', ['host_app'], '#d9d8d3'),
        ('RPC library', ['rpc'], '#b4b3ae'),
        ('Host kernel (networking)', ['host_kernel'], '#8e8d88'),
        ('Mesh networking + kernel', ['mesh_kernel'], '#eda100'),
        ('L7 protocol parsing', ['l7_parsing'], '#e87ba4'),
        ('Policy enforcement', ['policy'], '#008300'),
        ('Telemetry (metrics, tracing, access log)', ['telemetry'], '#8fd18f'),
        ('mTLS', ['mtls'], '#6250d6'),
        ('Proxy runtime', ['proxy_runtime'], '#e34948'),
        ('Proxy, not split (binary without symbols)', ['proxy_nosym'], '#f4b6b5'),
        ('Kernel outside processes', ['kernel_nocg'], '#5f5e5a'),
        ('Management', ['mesh_agents', 'mgmt_other'], '#efeeea')]
# a point at or past the load curve's knee (p99 from about 200 ms on: two_node/DESIGN.md 6) is not a steady-state cost
KNEE_P99_MS = 200
BARS = [('No sidecar', 'N0-nosidecar', 'No sidecar'), ('Linkerd', 'L2-l7', 'L7'), ('Linkerd', 'L2all-all', 'All'),
        ('Istio sidecar', 'I2-l7', 'L7'), ('Istio sidecar', 'I2all-all', 'All'), ('Istio ambient', 'A2-l7', 'L7'),
        ('Istio ambient', 'A2all-all', 'All'), ('Cilium', 'C2-l7', 'L7'), ('Cilium', 'C2all-all', 'All')]


def main():
    src, out, app = sys.argv[1], sys.argv[2], sys.argv[3]
    server = os.environ.get('SERVER', 'both')
    rows = [r for r in csv.DictReader(open(src)) if r.get('server', 'both') == server]
    rates = [int(x) for x in sys.argv[4].split(',')] if len(sys.argv) > 4 else sorted({int(r['rate_rps']) for r in rows if int(r['rate_rps']) >= 500})
    get = {(r['config'], int(r['rate_rps'])): r for r in rows}
    def drawn(cfg, rate):
        """the point, or None when it is left out: dropped requests, restarted containers or past the knee"""
        r = get.get((cfg, rate))
        if not r or float(r['dropped'] or 0) > 0 or float(r.get('restarted_containers') or 0) > 0 \
                or float(r.get('p99_ms') or 0) >= KNEE_P99_MS:
            return None
        return r

    ymax = max(float(r['host']) for r in rows if int(r['rate_rps']) in rates) * 1.12
    fig, axes = plt.subplots(1, len(rates), figsize=(3.55 * len(rates), 3.6), sharey=True)
    axes = axes if len(rates) > 1 else [axes]
    bar_rows = []      # one row per drawn bar: its segments (cores), its top and the label above it
    for ax, rate in zip(axes, rates):
        n0 = get.get(('N0-nosidecar', rate))
        # only the bars drawn get a slot: a configuration left out at this load leaves no empty place
        bars = [(mesh, cfg, short, drawn(cfg, rate)) for mesh, cfg, short in BARS]
        bars = [b for b in bars if b[3]]
        xs, x = [], 0.0
        for i, b in enumerate(bars):
            if i and bars[i - 1][0] != b[0]:
                x += 0.45
            xs.append(x)
            x += 1
        for xi, (mesh, cfg, short, r) in zip(xs, bars):
            y = 0.0
            row = {'rate_rps': rate, 'mesh': mesh, 'bar': short, 'config': cfg}
            for name, cols, col in CATS:
                h = sum(float(r[c] or 0) for c in cols)
                row[name] = h
                if h <= 0:
                    continue
                ax.bar(xi, h, 0.78, bottom=y, color=col, edgecolor='white', linewidth=0.6, zorder=3)
                y += h
            top = float(r['host'])
            row['host_cores (bar top)'] = top
            row['label above the bar (host / no sidecar host)'] = top / float(n0['host']) if n0 and cfg != 'N0-nosidecar' else ''
            bar_rows.append(row)
            if n0 and cfg != 'N0-nosidecar':
                ax.text(xi, top + ymax * 0.012, f'{top / float(n0["host"]):.2f}x', ha='center', va='bottom', fontsize=6.3, color=INK)
        ax.set_xticks(xs)
        ax.set_xticklabels([b[2] for b in bars], fontsize=7)
        ax.tick_params(axis='x', length=0)
        for mesh in dict.fromkeys(b[0] for b in bars if b[0] != 'No sidecar'):
            ids = [xi for xi, b in zip(xs, bars) if b[0] == mesh]
            ax.text(sum(ids) / len(ids), -ymax * 0.105, mesh.replace('Istio ', 'Istio\n'), ha='center', va='top', fontsize=7.4,
                    color=INK, transform=ax.transData, clip_on=False)
        ax.set_ylim(0, ymax)
        # every panel spans the width of a full one, so a bar is as wide in every panel
        full = len(BARS) - 1 + 0.45 * (len(dict.fromkeys(m for m, _, _ in BARS)) - 1) + 1.4
        mid = (xs[0] + xs[-1]) / 2
        ax.set_xlim(mid - full / 2, mid + full / 2)
        ax.set_title(f'({"abcdef"[rates.index(rate)]}) {rate:,} req/s', fontsize=9, loc='left', color=INK)
    axes[0].set_ylabel('host busy cores (both servers)' if server == 'both' else f'host busy cores ({server})')
    hs = [plt.Rectangle((0, 0), 1, 1, facecolor=c, edgecolor='#c9c8c3' if c == '#efeeea' else c, linewidth=0.6) for _, _, c in CATS]
    fig.legend(hs[::-1], [n for n, _, _ in CATS][::-1], loc='center left', bbox_to_anchor=(1.0, 0.55), frameon=False, fontsize=7.4)
    fig.tight_layout(rect=(0, 0.04, 1, 0.97))
    for ext in ('png', 'pdf'):
        fig.savefig(f'{out}.{ext}', dpi=200, bbox_inches='tight')
    data = os.path.join(os.path.dirname(os.path.abspath(src)), os.path.basename(out) + '.csv')
    with open(data, 'w', newline='') as f:
        w = csv.DictWriter(f, list(bar_rows[0])); w.writeheader(); w.writerows(bar_rows)
    print('wrote', out, data)


if __name__ == '__main__':
    main()
