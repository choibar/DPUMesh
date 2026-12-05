#!/usr/bin/env python3
"""plot_figs_cs2n.py RAW_DIR OUT_DIR: the figures of the two-node client/server set (measurement/two_node/rpc/raw, written
by export_cs2n.py), drawn as plot_figs_2n.py draws the two-node Online Boutique set (English only, Noto Sans, linear axes
from 0, the same mesh colors):

  figure            input read (written by export_cs2n.py)   drawn values written
  fig_policy_all    host_policy_all_r5000.csv                fig_policy_all.csv   Fig. A: the host CPU each mesh adds over no
                                                                                  sidecar at 5,000 calls/s, each bar split by
                                                                                  server; row 1 L7 proxy path only (a-c), row 2
                                                                                  every supported policy (d-f), one panel per
                                                                                  message size
  fig_nodes         host_added_by_node_r5000.csv             fig_nodes.csv        Fig. E: where the L7 proxy path's added host
                                                                                  CPU lands on each server at 5,000 calls/s
                                                                                  (proxies, application containers, node
                                                                                  agents and mesh control plane, the rest of
                                                                                  the host); one panel per size and server (a-f)
  fig_load          load_curve.csv                           fig_load.csv         Fig. L: the host CPU each mesh adds from 1,000
                                                                                  to 10,000 calls/s; row 1 L7 proxy path only
                                                                                  (a-c), row 2 every supported policy (d-f), one
                                                                                  panel per message size

What each figure draws of its input (RAW_DIR/README.md names the columns): every row of host_policy_all_r5000.csv and
host_added_by_node_r5000.csv; of load_curve.csv the rows of a mesh configuration (not N0-nosidecar) at a numeric rate_cps
(not 'one') with in_figures = yes. Every figure also writes RAW_DIR/fig_<figure>.csv: exactly what it draws, one row per
bar segment, line or point, in drawing order, values unrounded; text drawn in place (above a bar, in a panel title) is a
column of the row it labels, as drawn and as the unrounded value.
The figures hold no caption or note text: what each element means, why it is there and the setup are in
OUT_DIR/README.md (written by hand). A hollow marker means, in every figure of measurement/, a load with dropped or failed
requests or under 95% of the offered rate served; a point with a failed call or under 99% of the offered rate has
in_figures = no and no added value here, and this set has none, so no figure has a hollow marker."""
import csv, os, sys
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib import font_manager as fm
from matplotlib.colors import to_rgb
from matplotlib.legend_handler import HandlerTuple
from matplotlib.lines import Line2D
from matplotlib.patches import Patch

RAW, OUT = sys.argv[1], sys.argv[2]
for f in ('NotoSans-Regular.ttf', 'NotoSans-Bold.ttf'):
    p = f'/usr/share/fonts/truetype/noto/{f}'
    if os.path.exists(p):
        fm.fontManager.addfont(p)
plt.rcParams.update({'font.family': 'Noto Sans', 'font.size': 8.5, 'axes.spines.top': False, 'axes.spines.right': False,
                     'axes.edgecolor': '#52514e', 'axes.labelcolor': '#0b0b0b', 'xtick.color': '#52514e',
                     'ytick.color': '#52514e', 'axes.grid': True, 'grid.color': '#e4e3df', 'grid.linewidth': 0.6,
                     'axes.axisbelow': True})
INK, GREY = '#0b0b0b', '#52514e'
COLORS = {'No sidecar': '#52514e', 'Linkerd': '#2a78d6', 'Istio sidecar': '#eb6834', 'Istio ambient': '#1baf7a', 'Cilium': '#eda100'}
MESHES = ['Linkerd', 'Istio sidecar', 'Istio ambient', 'Cilium']
CONFIGS = {'Linkerd': ('L2-l7', 'L2all-all'), 'Istio sidecar': ('I2-l7', 'I2all-all'), 'Istio ambient': ('A2-l7', 'A2all-all'),
           'Cilium': ('C2-l7', 'C2all-all')}
SIZE = {64: '64 B', 1024: '1 KiB', 16384: '16 KiB'}
ROWS = (('l7', 'L7 proxy path only'), ('all', 'Every supported policy'))      # (key, row heading)
APP = 'Fortio gRPC ping'
JET1_LIGHT = 0.45       # jet1's (client pods) part: the mesh color lightened by this much (plot_figs_2n.py's frontend server)
SERVERS = (('jet1', 'jet1 (client pods)', JET1_LIGHT), ('jet2', 'jet2 (server pods)', 0.0))


def read(name):
    return list(csv.DictReader(open(f'{RAW}/{name}')))


def shade(c, k):
    """the color lightened by k (0 = as is, 1 = white); opaque, so grid lines do not show through"""
    r, g, b = to_rgb(c)
    return (r + (1 - r) * k, g + (1 - g) * k, b + (1 - b) * k)


def mesh_key(k=0.0):
    """a legend key showing the four mesh colors side by side (a part's meaning is its lightness, its color is the mesh)"""
    return tuple(Patch(facecolor=shade(COLORS[m], k), edgecolor='white') for m in MESHES)


TUPLE = {tuple: HandlerTuple(ndivide=None, pad=0)}


def save(fig, name):
    os.makedirs(OUT, exist_ok=True)
    for ext in ('png', 'pdf'):
        fig.savefig(f'{OUT}/{name}.{ext}', dpi=200, bbox_inches='tight')
    plt.close(fig)


def F(x):
    """a drawn number as computed, no rounding"""
    return repr(float(x))


def drawn(name, cols, rows):
    """RAW_DIR/<name>.csv: the values the figure <name> draws, one row per drawn element"""
    with open(f'{RAW}/{name}.csv', 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(cols)
        w.writerows(rows)


def hexc(c):
    """a fill color as #rrggbb"""
    return '#{:02x}{:02x}{:02x}'.format(*(round(255 * v) for v in to_rgb(c)))


def stack(ax, x, w, parts):
    """one bar of signed parts [(value, color)]: positive parts stacked up from 0, negative ones down from 0;
    returns the top of the positive stack and each part's bottom"""
    pos = neg = 0.0
    bottoms = []
    for v, col in parts:
        base = pos if v >= 0 else neg
        ax.bar(x, v, w, bottom=base, color=col, edgecolor='white', linewidth=0.6, zorder=3)
        bottoms.append(base)
        if v >= 0:
            pos += v
        else:
            neg += v
    return pos, bottoms


def signed_extent(rows, keys):
    """the highest positive stack and the lowest negative stack of the bars made of the columns keys"""
    hi = max(sum(max(0.0, float(r[k])) for k in keys) for r in rows)
    lo = min(sum(min(0.0, float(r[k])) for k in keys) for r in rows)
    return lo, hi


def row_headings(fig, axes, dy):
    for ri, (_, name) in enumerate(ROWS):
        box = axes[ri][0].get_position()
        fig.text(box.x0 - 0.07, box.y1 + dy, name, fontsize=9.5, fontweight='bold', color=INK, va='bottom')


# ---- Fig. A: the host CPU each mesh adds over no sidecar at 5,000 calls/s, split by server
def fig_policy_all():
    rows = read('host_policy_all_r5000.csv')
    sizes = sorted({int(r['size_bytes']) for r in rows})
    rate = int(rows[0]['rate_cps'])
    fig, axes = plt.subplots(2, len(sizes), figsize=(2.75 * len(sizes) + 0.7, 5.5), sharey=True, squeeze=False)
    lo, hi = 0.0, 0.0
    for kind, _ in ROWS:
        a, b = signed_extent(rows, [f'{kind}_added_{n}' for n, _, _ in SERVERS])
        lo, hi = min(lo, a), max(hi, b)
    span = hi - lo
    letters = iter('abcdefghijkl')
    out = []      # drawn: one row per bar segment; the label above a bar on its last segment
    for ri, (kind, row_name) in enumerate(ROWS):
        for ax, size in zip(axes[ri], sizes):
            rs = {r['mesh']: r for r in rows if int(r['size_bytes']) == size}
            n0 = float(next(iter(rs.values()))['no_sidecar_host_both'])
            letter = f'({next(letters)})'
            title = f'{letter} {SIZE.get(size, size)} messages (no sidecar: {n0:.2f} cores = 100%)'
            for i, m in enumerate(MESHES):
                r = rs.get(m)
                if not r or r[f'{kind}_host_both'] == '':
                    continue
                parts = [(float(r[f'{kind}_added_{n}']), shade(COLORS[m], k)) for n, _, k in SERVERS]
                top, bottoms = stack(ax, i, 0.62, parts)
                added = float(r[f'{kind}_host_both']) - n0         # both servers: the bar's parts summed
                ax.text(i, top + 0.025 * span, f'{added:+.2f}\n{100 * added / n0:+.0f}%', ha='center', va='bottom',
                        fontsize=6.6, color=INK, linespacing=1.05)
                for (v, col), b0, (_, label, _) in zip(parts, bottoms, SERVERS):
                    out.append([letter, row_name, size, title, F(n0), m, rate, label, f'solid {hexc(col)}', F(b0), F(v), F(b0 + v),
                                '', '', ''])
                out[-1][-3:] = [f'{added:+.2f} {100 * added / n0:+.0f}%', F(added), F(100 * added / n0)]
            ax.axhline(0, color=GREY, linewidth=0.6, zorder=2)     # the bars' base: negative parts hang below it
            ax.set_xticks(range(len(MESHES)))
            ax.set_xticklabels([m.replace(' ', '\n') for m in MESHES], fontsize=7.5)
            ax.grid(axis='x', visible=False)
            ax.set_title(title, fontsize=7.8, loc='left')
        axes[ri][0].set_ylabel('host CPU added over no sidecar\n(cores, both servers)', fontsize=8)
    axes[0][0].set_ylim(lo - 0.06 * span, hi + 0.2 * span)
    fig.subplots_adjust(left=0.1, right=0.99, top=0.84, bottom=0.07, wspace=0.16, hspace=0.62)
    row_headings(fig, axes, 0.045)
    box = axes[0][0].get_position()
    fig.text(box.x0 - 0.07, 0.975, f'{APP} at {rate:,} calls/s', fontsize=9.5, color=INK, va='top')
    fig.legend([mesh_key(k) for _, _, k in SERVERS], [label for _, label, _ in SERVERS], handler_map=TUPLE, handlelength=3.2,
               frameon=False, fontsize=7.5, loc='upper right', bbox_to_anchor=(0.99, 0.99), ncol=2, columnspacing=1.6)
    save(fig, 'fig_policy_all')
    drawn('fig_policy_all', ['panel', 'row', 'size_bytes', 'panel_title', 'panel_title_no_sidecar_host_both_cores', 'mesh',
                             'rate_cps', 'segment', 'fill', 'bottom_cores', 'height_cores', 'top_cores', 'label_above_bar',
                             'label_above_bar_added_both_cores', 'label_above_bar_added_pct_of_no_sidecar'], out)


# ---- Fig. E: where the L7 proxy path's added CPU lands on each server
NODE_PARTS = [('added_proxy', 'proxies (sidecars, ztunnel, waypoint, cilium-envoy)', None),
              ('added_app', 'application containers (Fortio client, server)', '#b9b8b3'),
              ('added_agents_control_plane', 'mesh node agents and control plane', '#6b6a66'),
              ('added_rest', 'rest of the host (kernel outside containers, containerd, kubelet, Kubernetes pods)', '#dddcd7')]


def fig_nodes():
    rows = read('host_added_by_node_r5000.csv')
    sizes = sorted({int(r['size_bytes']) for r in rows})
    rate = int(rows[0]['rate_cps'])
    H = 1.95 * len(sizes) + 1.35
    fig, axes = plt.subplots(len(sizes), 2, figsize=(6.6, H), sharey=True, squeeze=False)
    lo, hi = signed_extent(rows, [k for k, _, _ in NODE_PARTS])
    span = hi - lo
    letters = iter('abcdefghijkl')
    out = []      # drawn: one row per bar segment, then the bar's summed line with the label above the bar
    for ri, size in enumerate(sizes):
        for ci, (n, label, _) in enumerate(SERVERS):
            ax = axes[ri][ci]
            letter = f'({next(letters)})'
            rs = {r['mesh']: r for r in rows if int(r['size_bytes']) == size and r['node'] == n}
            for i, m in enumerate(MESHES):
                r = rs.get(m)
                if not r:
                    continue
                parts = [(float(r[k]), COLORS[m] if c is None else c) for k, _, c in NODE_PARTS]
                top, bottoms = stack(ax, i, 0.6, parts)
                tot = float(r['added_host'])
                ax.plot([i - 0.36, i + 0.36], [tot, tot], color=INK, linewidth=1.2, zorder=4)
                ax.text(i, max(top, tot) + 0.03 * span, f'{tot:+.2f}', ha='center', va='bottom', fontsize=6.6, color=INK)
                common = [letter, size, n, label, m, int(r['rate_cps'])]
                out += [common + [name, f'solid {hexc(col)}', F(b0), F(v), F(b0 + v), ''] for (v, col), b0, (_, name, _)
                        in zip(parts, bottoms, NODE_PARTS)]
                out.append(common + ['host CPU added: all parts summed (black line)', f'line {INK}', '', '', F(tot),
                                     f'{tot:+.2f}'])
            ax.axhline(0, color=GREY, linewidth=0.6, zorder=2)     # the bars' base: negative parts hang below it
            ax.set_xticks(range(len(MESHES)))
            ax.set_xticklabels([m.replace(' ', '\n') for m in MESHES] if ri == len(sizes) - 1 else [''] * len(MESHES),
                               fontsize=7.5)
            ax.grid(axis='x', visible=False)
            ax.set_title(f'{letter} {label}, {SIZE.get(size, size)} messages', fontsize=8, loc='left')
        axes[ri][0].set_ylabel('host CPU added over\nno sidecar (cores)', fontsize=8)
    axes[0][0].set_ylim(lo - 0.08 * span, hi + 0.14 * span)
    fig.subplots_adjust(left=0.11, right=0.99, top=1 - 1.3 / H, bottom=0.07, wspace=0.1, hspace=0.36)
    handles = [mesh_key()] + [Patch(facecolor=c, edgecolor='white') for _, _, c in NODE_PARTS[1:]] + \
              [Line2D([], [], color=INK, linewidth=1.2)]
    labels = [l for _, l, _ in NODE_PARTS] + ['host CPU added: all parts summed (value above the bar)']
    order = [0, 1, 2, 4, 3]     # column 1: the three container groups; column 2: the summed line, then the long label
    fig.legend([handles[i] for i in order], [labels[i] for i in order], handler_map=TUPLE, handlelength=3.2, frameon=False,
               fontsize=7.2, loc='upper left', bbox_to_anchor=(0.02, 1 - 0.3 / H), ncol=2,
               columnspacing=1.4)
    fig.text(0.02, 0.995, f"{APP} at {rate:,} calls/s: where the L7 proxy path's added host CPU lands", fontsize=9.5,
             color=INK, va='top')
    save(fig, 'fig_nodes')
    drawn('fig_nodes', ['panel', 'size_bytes', 'node', 'server', 'mesh', 'rate_cps', 'segment', 'fill', 'bottom_cores',
                        'height_cores', 'top_cores', 'label_above_bar'], out)


# ---- Fig. L: the host CPU each mesh adds over no sidecar, per load
WP_MARK = {'1x2': 'o', '1x4': 's', '2x4': 'D'}     # Istio ambient's waypoint (replicas x workers): marker shape
MARK_NAME = {'o': 'circle', 's': 'square', 'D': 'diamond'}
MS = 3.8


def wp_label(w):
    rep, wk = w.split('x')
    return f"Istio ambient, waypoint {rep} replica{'' if rep == '1' else 's'} × {wk} workers"


def fig_load():
    rows = [r for r in read('load_curve.csv') if r['rate_cps'] != 'one' and r['config'] != 'N0-nosidecar'
            and r['in_figures'] == 'yes']
    sizes = sorted({int(r['size_bytes']) for r in rows})
    fig, axes = plt.subplots(2, len(sizes), figsize=(2.55 * len(sizes) + 0.7, 5.6), sharex=True, sharey=True, squeeze=False)
    ymax = max(float(r['added_both']) for r in rows)
    letters = iter('abcdefghijkl')
    wps = []
    out = []      # drawn: one row per point (a mesh's points of a panel are joined by its line)
    for ri, (kind, row_name) in enumerate(ROWS):
        for ax, size in zip(axes[ri], sizes):
            letter = f'({next(letters)})'
            for m in MESHES:
                cfg = CONFIGS[m][0 if kind == 'l7' else 1]
                pts = sorted((int(r['rate_cps']), float(r['added_both']), r['waypoint']) for r in rows
                             if r['config'] == cfg and int(r['size_bytes']) == size)
                if not pts:
                    continue
                col = COLORS[m]
                ax.plot([p[0] for p in pts], [p[1] for p in pts], color=col, linewidth=1.6, zorder=3)
                for x, y, w in pts:
                    mk = WP_MARK[w] if m == 'Istio ambient' else 'o'
                    ax.plot(x, y, linestyle='none', marker=mk, markersize=MS - (0.5 if mk == 'D' else 0), color=col, zorder=4)
                    if m == 'Istio ambient' and w not in wps:
                        wps.append(w)
                    out.append([letter, row_name, size, m, cfg, x, F(y), MARK_NAME[mk], w if m == 'Istio ambient' else ''])
            ax.set_title(f'{letter} {SIZE.get(size, size)} messages', fontsize=8, loc='left')
            ax.set_xlim(0, 10600)
            ax.set_xticks([1000, 2500, 5000, 10000])
            ax.set_xticklabels(['1,000', '2,500', '5,000', '10,000'], fontsize=7.5)
            ax.tick_params(labelbottom=True)
        axes[ri][0].set_ylabel('host CPU added over no sidecar\n(cores, both servers)', fontsize=8)
    for ax in axes[-1]:
        ax.set_xlabel('offered load (calls/s)')
    axes[0][0].set_ylim(0, ymax * 1.06)
    fig.subplots_adjust(left=0.1, right=0.99, top=0.8, bottom=0.08, wspace=0.12, hspace=0.5)
    row_headings(fig, axes, 0.04)
    handles = [Line2D([], [], color=COLORS[m], linewidth=1.6, marker='o', markersize=MS) for m in MESHES if m != 'Istio ambient']
    labels = [m for m in MESHES if m != 'Istio ambient']
    wps.sort(key=lambda w: (int(w.split('x')[0]), int(w.split('x')[1])))
    handles += [Line2D([], [], color=COLORS['Istio ambient'], linewidth=1.6, marker=WP_MARK[w],
                       markersize=MS - (0.5 if WP_MARK[w] == 'D' else 0)) for w in wps]
    labels += [wp_label(w) for w in wps]
    fig.legend(handles, labels, frameon=False, fontsize=7.5, loc='upper left', ncol=2, columnspacing=1.6,
               bbox_to_anchor=(0.02, 0.995))
    save(fig, 'fig_load')
    drawn('fig_load', ['panel', 'row', 'size_bytes', 'mesh', 'config', 'x_rate_cps', 'y_added_both_cores', 'marker',
                       'waypoint'], out)


if __name__ == '__main__':
    fig_policy_all()
    fig_nodes()
    fig_load()
