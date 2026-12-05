#!/usr/bin/env python3
"""plot_figs_2n.py RAW_DIR OUT_DIR: the figures of a two-node set (measurement/two_node/<app>/raw, export_2n.py) drawn as
plot_figs.py draws the one-node sets, with what two nodes change (English only):

  figure            inputs read (written by export_2n.py)                  drawn values written
  fig_policy_all    host_policy_all_r500.csv                               fig_policy_all.csv    Fig. A: host = both nodes
  fig_load          load_curve.csv                                         fig_load.csv          Fig. C: one row per policy
                                                                                                 set (L7 proxy path only, every
                                                                                                 supported policy);
                                                                                                 host CPU per node, p50, p99
  fig_added         host_added_over_no_sidecar.csv, load_curve.csv (status) fig_added.csv       host = both nodes
  fig_alternatives  proxy_cpu_r500.csv                                     fig_alternatives.csv  Fig. D: proxy containers of
                                                                                                 both nodes
  fig_nodes         host_policy_all_r500.csv                               fig_nodes.csv         Fig. E: the CPU the L7 proxy
                                                                                                 path adds on each node, 500 req/s
Every figure also writes RAW_DIR/fig_<figure>.csv: exactly what it draws, one row per bar segment or point, in drawing
order, values unrounded; text drawn in place (a label in or above a bar, at a bar's end) is a column of the row of the
segment it labels, as drawn and as the unrounded value (RAW_DIR/README.md describes the columns). The settings a figure
needs (app_name, load_curve_p50_end_ms, load_curve_p99_end_ms, fig_alternatives_xmax) are in RAW_DIR/plot_settings.csv.
No Fig. B (the per-policy cost is not measured on two nodes). Needs matplotlib; latency axes are linear and start at 0.

The figures hold no caption or note text: what each element means, why it is there and the setup they were measured
in are in OUT_DIR/README.md (written by hand). One meaning per mark in every figure: hollow = a load that dropped or
failed requests or served under 95% of the offered rate (load_curve.csv status other than clean)."""
import csv, os, sys
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib import font_manager as fm
from matplotlib.colors import to_rgb
from matplotlib.legend_handler import HandlerTuple
from matplotlib.lines import Line2D
from matplotlib.patches import Patch
from matplotlib.ticker import StrMethodFormatter
THOUSANDS = StrMethodFormatter('{x:,.0f}')      # tick labels with a thousands comma (7,500)

RAW, OUT = sys.argv[1], sys.argv[2]
for f in ('NotoSans-Regular.ttf', 'NotoSans-Bold.ttf'):
    p = f'/usr/share/fonts/truetype/noto/{f}'
    if os.path.exists(p):
        fm.fontManager.addfont(p)
plt.rcParams.update({'font.family': 'Noto Sans', 'font.size': 8.5, 'axes.spines.top': False, 'axes.spines.right': False,
                     'axes.edgecolor': '#52514e', 'axes.labelcolor': '#0b0b0b', 'xtick.color': '#52514e',
                     'ytick.color': '#52514e', 'axes.grid': True, 'grid.color': '#e4e3df', 'grid.linewidth': 0.6,
                     'axes.axisbelow': True})
INK, MUTED, GREY = '#0b0b0b', '#8a8984', '#52514e'
COLORS = {'No sidecar': '#52514e', 'Linkerd': '#2a78d6', 'Istio sidecar': '#eb6834', 'Istio ambient': '#1baf7a', 'Cilium': '#eda100'}
MESHES = ['Linkerd', 'Istio sidecar', 'Istio ambient', 'Cilium']
HOLLOW_LABEL = 'dropped or failed requests, or < 95% served'     # the one meaning of a hollow marker in every figure


def read(name):
    return list(csv.DictReader(open(f'{RAW}/{name}')))


def num(x):
    return float(x) if x != '' else None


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


def mesh_key(**style):
    """a legend key showing the four mesh colors side by side in one fill style (a bar's meaning is the fill, its
    color is the mesh), so no stand-in grey swatch has to be read as 'the mesh color'"""
    return tuple(Patch(**{k: (COLORS[m] if v == 'MESH' else v) for k, v in style.items()}) for m in MESHES)


TUPLE = {tuple: HandlerTuple(ndivide=None, pad=0)}

CONDITIONS = {r['key']: r['value'] for r in read('conditions.csv')}
if os.path.exists(f'{RAW}/plot_settings.csv'):      # the figures' strings and settings, when kept apart from the conditions
    CONDITIONS.update({r['key']: r['value'] for r in read('plot_settings.csv')})
APP_NAME = CONDITIONS.get('app_name', 'Online Boutique')


# ---- Fig. A: host CPU at 500 req/s: no sidecar, + the L7 proxy path, up to the measured host with every supported policy
NO_SIDECAR_FILL = '#c9c8c3'
HATCH = dict(facecolor='white', hatch='////', linewidth=0.8)     # + every supported policy: the mesh color as hatch only


def fig_policy_all():
    rows = read('host_policy_all_r500.csv')
    rate, n0 = int(rows[0]['rate_rps']), float(rows[0]['no_sidecar_host_cores'])
    fig, ax = plt.subplots(figsize=(5.4, 3.0))
    names = [r['mesh'] for r in rows]
    ymax = max(float(r['all_policies_host_cores']) for r in rows)
    out = []      # drawn: one row per bar segment
    for i, r in enumerate(rows):
        m, path, top = r['mesh'], float(r['l7_path_added_cores']), float(r['all_policies_host_cores'])
        ax.bar(i, n0, 0.6, color=NO_SIDECAR_FILL, edgecolor='white', linewidth=0.8, zorder=3)
        out.append([m, rate, 'No sidecar', 'grey', F(0), F(n0), F(n0), '', '', '', ''])
        if r['ambient_waypoint_cores'] != '':     # ambient: ztunnel (the path minus the waypoint pods), then waypoint
            y = n0
            for name, col, key in (('ztunnel', '#0e7a53', 'ambient_ztunnel_cores'), ('waypoint', '#1baf7a', 'ambient_waypoint_cores')):
                h = float(r[key])
                ax.bar(i, h, 0.6, bottom=y, color=col, edgecolor='white', linewidth=0.8, zorder=3)
                ax.text(i, y + h / 2, f'{name}\n{100 * h / n0:+.0f}%', ha='center', va='center', fontsize=6.5, color='white', zorder=4,
                        linespacing=1.1)
                out.append([m, rate, f'+ L7 proxy path: {name}', f'solid {col}', F(y), F(h), F(y + h), f'{name} {100 * h / n0:+.0f}%',
                            F(100 * h / n0), '', ''])
                y += h
        else:
            ax.bar(i, path, 0.6, bottom=n0, color=COLORS[m], edgecolor='white', linewidth=0.8, zorder=3)
            out.append([m, rate, '+ L7 proxy path', f'solid {COLORS[m]}', F(n0), F(path), F(n0 + path), '', '', '', ''])
        ax.bar(i, top - (n0 + path), 0.6, bottom=n0 + path, edgecolor=COLORS[m], zorder=3, **HATCH)
        ax.text(i, top + 0.018 * ymax, f'{top / n0:.2f}x', ha='center', fontsize=7.5, color=INK)
        out.append([m, rate, '+ every supported policy', f'hatch {COLORS[m]}', F(n0 + path), F(top - (n0 + path)), F(top), '', '',
                    f'{top / n0:.2f}x', F(top / n0)])
    drawn('fig_policy_all', ['mesh', 'rate_rps', 'segment', 'fill', 'bottom_cores', 'height_cores', 'top_cores',
                             'label_in_segment', 'label_in_segment_pct_of_no_sidecar', 'label_above_bar',
                             'label_above_bar_x_no_sidecar'], out)
    ax.set_ylim(0, 1.12 * ymax)     # room for the labels under the legend
    ax.set_xticks(range(len(names)))
    ax.set_xticklabels(names)
    ax.set_ylabel('host busy cores (both servers)')
    ax.grid(axis='x', visible=False)
    handles = [Patch(facecolor=NO_SIDECAR_FILL), mesh_key(facecolor='MESH', edgecolor='white'),
               mesh_key(edgecolor='MESH', **HATCH)]
    ax.legend(handles, ['No sidecar', '+ L7 proxy path', '+ every supported policy'], handler_map=TUPLE, handlelength=3.2,
              frameon=False, fontsize=7, loc='upper right', ncol=3, bbox_to_anchor=(1.0, 1.12), columnspacing=1.4)
    ax.set_title(f'{APP_NAME} at {rate:,} req/s', fontsize=9, loc='left', y=1.1)
    save(fig, 'fig_policy_all')


# ---- Fig. C: the load curve up to where the 16 cores are full
PAST = 'status' in read('load_curve.csv')[0]     # the file also holds the loads past the overload (achieved RPS, drops)
P99_END = float(CONDITIONS.get('load_curve_p99_end_ms') or 0)
P50_END = float(CONDITIONS.get('load_curve_p50_end_ms') or 0)


def load_series():
    """{(mesh, policies): {'cpu': [(rate, host)], 'lat': [(rate, p50, p99)]}} in the file's order.
    With PAST, the p50 panel runs up to its first load whose p50 reaches P50_END, the p99 panel up to its first load whose
    p99 reaches P99_END (the loads of each: s['end'][1], s['end'][2]), the CPU panel over both; each also holds 'past': the loads in it
    that dropped or failed requests or served under 95% of the offered rate (drawn hollow)."""
    out = {}
    for r in read('load_curve.csv'):
        s = out.setdefault((r['mesh'], r['policies']), {'cpu': [], 'lat': [], 'past': set(), 'ach': {}, 'config': r['config']})
        if PAST and r['status'] != 'clean':
            s['past'].add(int(r['rate_rps']))
        if PAST:
            s['ach'][int(r['rate_rps'])] = float(r['achieved_rps'])
        if r['host_cores'] != '':
            s['cpu'].append((int(r['rate_rps']), float(r['host_cores_jet2']), float(r['host_cores_jet1'])))
        if r['p50_ms'] != '':
            s['lat'].append((int(r['rate_rps']), float(r['p50_ms']), float(r['p99_ms'])))
    if PAST:
        failed = {(r['mesh'], r['policies'], int(r['rate_rps'])) for r in read('load_curve.csv') if r['status'] == 'failed'}
        for key, s in out.items():
            # each latency panel's end: the first load whose value reaches the panel's level (so every curve gets at
            # least that far; the axis is cut at that level, so every curve leaves through its top), or the last load before the first that stops the
            # curve, whichever comes first. A load stops it when 5% or more of its requests failed (that latency is
            # mostly of error responses) or when it collapsed: it served 5% or more fewer successful requests than the
            # load below it (Linkerd L7 at 3,750: a few % of the requests stall for 10 s or more)
            def ends(stop):
                before = [p[0] for p in s['lat'] if stop is not None and p[0] < stop]
                res = {}
                for k, level in ((1, P50_END), (2, P99_END)):
                    reach = next((p[0] for p in s['lat'] if level and p[k] >= level), None)
                    e = [x for x in (reach, before[-1] if before else None) if x is not None]
                    res[k] = min(e) if e else None
                return res
            fail = next((p[0] for p in s['lat'] if (key[0], key[1], p[0]) in failed), None)
            s['end'] = ends(fail)
            last = max((x for x in s['end'].values() if x is not None), default=None)
            s['collapse'] = next((b[0] for a, b in zip(s['lat'], s['lat'][1:]) if s['ach'][b[0]] <= 0.95 * s['ach'][a[0]]
                                  and (last is None or b[0] <= last) and (fail is None or b[0] < fail)), None)
            if s['collapse'] is not None:
                s['end'] = ends(s['collapse'])
            if None not in s['end'].values():
                end = max(s['end'].values())
                s['cpu'] = [p for p in s['cpu'] if p[0] <= end]
                s['lat'] = [p for p in s['lat'] if p[0] <= end]
    return out


# marker sizes of Fig. C: a point, a hollow point (PAST: 250 req/s steps, smaller)
MS = (2.4, 3.4) if PAST else (3.5, 4.5)
CPU_TOP = 16      # cores per server: the CPU axes end at the capacity


def X(s, pts):
    """x of a series' points: with PAST the achieved throughput (k6's completed req/s), else the offered load"""
    return [s['ach'].get(p[0], p[0]) if PAST else p[0] for p in pts]


def LAT(s, k):
    """the latency points of panel k (1 p50, 2 p99): with PAST up to that panel's end"""
    end = s.get('end', {}).get(k) if PAST else None
    return [p for p in s['lat'] if end is None or p[0] <= end]


def hollow(ax, s, pts, k, col, size):
    """the past-overload points of a series: white-filled markers over its line"""
    xs = [p for p in pts if p[0] in s['past']]
    if xs:
        ax.plot(X(s, xs), [p[k] for p in xs], linestyle='none', marker='o', markersize=size, color=col,
                markerfacecolor='white', markeredgewidth=1.2, zorder=4)


def hollow_key(size):
    return Line2D([], [], color=MUTED, linewidth=0, marker='o', markersize=size, markerfacecolor='white',
                  markeredgewidth=1.2, label=HOLLOW_LABEL)


ROWS = (('base', 'L7 proxy path only'), ('all', 'Every supported policy'))


def fig_load():
    """one row per policy set, so each panel answers one question: per server CPU (a, b / e, f), p50 (c / g), p99 (d / h)"""
    S = load_series()
    fig, axes = plt.subplots(2, 4, figsize=(14.4, 6.5), sharex=True)
    letters = iter('abcdefgh')
    out = []      # drawn: one row per point, with its axes (beyond_axis_top is filled once the axes are cut)
    for ri, (pol, row_name) in enumerate(ROWS):
        cpu2, cpu1, p50, p99 = axes[ri]
        panels = [(f'({"ae"[ri]})', 'host CPU, backend server (jet2)', 'cores'),
                  (f'({"bf"[ri]})', 'host CPU, frontend server (jet1)', 'cores'),
                  (f'({"cg"[ri]})', 'p50', 'ms'), (f'({"dh"[ri]})', 'p99', 'ms')]
        for label in dict.fromkeys(m for m, _ in S):
            if (label, pol) not in S:
                continue
            s, col = S[(label, pol)], COLORS[label]
            for (ax, pts, k), (letter, what, unit) in zip(((cpu2, s['cpu'], 1), (cpu1, s['cpu'], 2), (p50, LAT(s, 1), 1),
                                                           (p99, LAT(s, 2), 2)), panels):
                ax.plot(X(s, pts), [p[k] for p in pts], color=col, linewidth=2, marker='o', markersize=MS[0], zorder=3)
                if PAST:
                    hollow(ax, s, pts, k, col, MS[1])
                out += [(ax, [letter, row_name, what, label, pol, s['config'], p[0], F(x), F(p[k]), unit,
                              'yes' if PAST and p[0] in s['past'] else 'no']) for p, x in zip(pts, X(s, pts))]
        for ax, t in ((cpu2, 'backend server (jet2)'), (cpu1, 'frontend server (jet1)')):
            ax.set_ylim(0, CPU_TOP)
            ax.set_yticks(range(0, CPU_TOP + 1, 4))
            ax.set_ylabel('host busy cores')
            ax.set_title(f'({next(letters)}) {t}', fontsize=9, loc='left')
        # cut at the end level: each curve's last point lies past it, so every curve leaves through the top edge
        p50.set_ylim(0, P50_END if (PAST and P50_END) else None)
        p99.set_ylim(0, P99_END if PAST else None)
        for ax, t in ((p50, 'p50'), (p99, 'p99')):
            ax.set_ylabel('latency (ms)')
            ax.yaxis.set_major_formatter(THOUSANDS)
            ax.set_title(f'({next(letters)}) {t}', fontsize=9, loc='left')
    # a point above its panel's top lies past the cut: its line leaves through the top edge, its marker is not shown
    drawn('fig_load', ['panel', 'row', 'quantity', 'mesh', 'policies', 'config', 'offered_rps',
                       'x_achieved_rps' if PAST else 'x_offered_rps', 'y', 'y_unit', 'hollow', 'beyond_axis_top'],
          [r + ['yes' if float(r[8]) > ax.get_ylim()[1] else 'no'] for ax, r in out])
    xmax = max(x for ax in axes.flat for ln in ax.get_lines() for x in ln.get_xdata())
    # 1,000 req/s apart unless that makes more than 12 ticks (then the first of 2,000 / 5,000 / 10,000 giving 8 or fewer;
    # 5 or fewer once the labels have five digits)
    step = 1000 if xmax / 1000 <= 12 else next(st for st in (2000, 5000, 10000) if xmax / st <= (8 if xmax < 10000 else 5))
    for ax in axes.flat:
        ax.set_xlim(0, 1.03 * xmax)
        ax.set_xticks(list(range(step, int(xmax) + 1, step)) if PAST else [1000, 2000, 3000, 4000, 5000, 6000])
        ax.xaxis.set_major_formatter(THOUSANDS)
        ax.tick_params(labelbottom=True)
        ax.tick_params(axis='x', labelsize=7.5)      # seven 5-character labels (7,000) per panel stay apart
    for ax in axes[1]:
        ax.set_xlabel('achieved throughput (req/s)' if PAST else 'offered load (req/s)')
    fig.subplots_adjust(left=0.05, right=0.995, top=0.87, bottom=0.08, wspace=0.28, hspace=0.5)
    # row headings, left above each row's panel titles
    for ri, (_, name) in enumerate(ROWS):
        box = axes[ri][0].get_position()
        fig.text(box.x0 - 0.035, box.y1 + 0.05, name, fontsize=10, fontweight='bold', color=INK, va='bottom')
    handles = [Line2D([], [], color=COLORS[m], linewidth=2, marker='o', markersize=MS[0], label=m)
               for m in dict.fromkeys(m for m, _ in S)]
    if PAST and any(s['past'] for s in S.values()):
        handles.append(hollow_key(MS[1] + 1.6))
    fig.legend(handles=handles, loc='lower right', bbox_to_anchor=(0.995, axes[0][0].get_position().y1 + 0.047),
               ncol=len(handles), frameon=False, fontsize=8, columnspacing=1.6)
    save(fig, 'fig_load')


# ---- fig_added: the host CPU each mesh adds over no sidecar, per load, in %
def fig_added():
    FROM = 500
    rows = read('host_added_over_no_sidecar.csv')
    S = load_series()       # the status of each load (hollow: not clean, as in fig_load)
    fig, axes = plt.subplots(1, 2, figsize=(8.6, 3.3), sharey=True)
    meshes = list(dict.fromkeys(r['mesh'] for r in rows))
    any_hollow = False
    out = []      # drawn: one row per point
    for label in meshes:
        col = COLORS[label]
        for i, pol in enumerate(('base', 'all')):
            pts = [(int(r['rate_rps']), float(r['added_pct_of_no_sidecar'])) for r in rows if r['mesh'] == label and r['policies'] == pol]
            if not pts:
                continue
            past = S[(label, pol)]['past'] if PAST else set()
            cfg = next(r['config'] for r in rows if r['mesh'] == label and r['policies'] == pol)
            ax = axes[i]
            ax.plot([p[0] for p in pts], [p[1] for p in pts], color=col, linewidth=2, zorder=3)
            for rate, add in pts:
                ax.plot(rate, add, marker='o', markersize=4.5, color=col, markeredgewidth=1.4,
                        markerfacecolor='white' if rate in past else col, zorder=4)
                any_hollow |= rate in past
                out.append([f'({"ab"[i]})', ROWS[i][1], label, pol, cfg, rate, F(add), 'yes' if rate in past else 'no'])
    drawn('fig_added', ['panel', 'row', 'mesh', 'policies', 'config', 'x_offered_rps', 'y_added_pct_of_no_sidecar', 'hollow'], out)
    for ax, letter, (_, name) in zip(axes, 'ab', ROWS):
        ax.set_title(f'({letter}) {name}', fontsize=9, loc='left')
    axes[0].set_ylabel('host CPU added over no sidecar (%, both servers)')
    axes[0].set_ylim(0, None)
    xmax = max(x for ax in axes for ln in ax.get_lines() for x in ln.get_xdata())
    for ax in axes:
        ax.set_xlabel('offered load (req/s)')
        ax.set_xlim(FROM - 200, xmax + 200)
        # 500 req/s apart unless that makes more than 12 ticks (then the first of 1,000-10,000 giving 8 or fewer)
        step = 500 if xmax / 500 <= 12 else next(st for st in (1000, 2000, 5000, 10000) if xmax / st <= 8)
        ax.set_xticks(list(range(step, int(xmax) + 1, step)) if PAST else [500, 1000, 1500, 2000, 2500, 3000])
        ax.xaxis.set_major_formatter(THOUSANDS)
    handles = [Line2D([], [], color=COLORS[m], linewidth=2, marker='o', markersize=4.5, label=m) for m in meshes]
    if any_hollow:
        handles.append(Line2D([], [], color=MUTED, linewidth=0, marker='o', markersize=4.5, markerfacecolor='white',
                              markeredgewidth=1.4, label=HOLLOW_LABEL))
    fig.tight_layout(rect=(0, 0, 1, 0.92))
    fig.legend(handles=handles, loc='upper right', bbox_to_anchor=(1.0, 1.0), ncol=len(handles), frameon=False, fontsize=7.5,
               columnspacing=1.4)
    save(fig, 'fig_added')


# ---- Fig. D: the proxy containers' CPU by kind of proxy, user space and kernel
KIND = {'sidecar': 'sidecars', 'ztunnel': 'ztunnel', 'waypoint': 'waypoint', 'cilium-envoy': 'cilium-envoy'}
LIGHT = 0.45        # alpha of the kernel fill


def ink_on(col):
    """label color on a solid fill: white on a dark fill"""
    r, g, b = (c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4 for c in to_rgb(col))
    return 'white' if 0.2126 * r + 0.7152 * g + 0.0722 * b < 0.22 else INK


def fig_alternatives():
    rows = read('proxy_cpu_r500.csv')
    rate = int(rows[0]['rate_rps'])
    meshes = list(dict.fromkeys(r['mesh'] for r in rows))
    BAR = dict(edgecolor='white', linewidth=0.8, zorder=3)
    X = float(CONDITIONS.get('fig_alternatives_xmax', 5.0))    # the x axis' end (cores); labels and gaps scale with it
    fig, b = plt.subplots(figsize=(7.8, 3.2))
    H, tot0 = 0.36, None
    out = []      # drawn: one row per bar segment; the label at the bar's end on its last segment
    for i, m in enumerate(meshes):
        col, x0 = COLORS[m], 0
        for r in (r for r in rows if r['mesh'] == m):
            u, k = float(r['user_cores']), float(r['kernel_cores'])
            b.barh(i, u, H, left=x0, color=col, **BAR)
            b.barh(i, k, H, left=x0 + u, color=col, alpha=LIGHT, **BAR)
            if u >= 0.06 * X:
                b.text(x0 + u / 2, i, f'{u:.2f}', ha='center', va='center', fontsize=7.5, color=ink_on(col))
            if k >= 0.06 * X:
                b.text(x0 + u + k / 2, i, f'{k:.2f}', ha='center', va='center', fontsize=7.5, color=INK)
            b.text(x0 + (u + k) / 2, i - 0.32, KIND[r['proxy']], ha='center', va='center', fontsize=7.5, color=INK)
            for seg, left, w, fill in (('user space', x0, u, f'solid {col}'), ('kernel', x0 + u, k, f'solid {col} alpha {LIGHT}')):
                out.append([m, rate, r['proxy'], KIND[r['proxy']], seg, fill, F(left), F(w), F(left + w),
                            f'{w:.2f}' if w >= 0.06 * X else '', '', '', ''])
            x0 += u + k
        tot0 = tot0 or x0
        b.text(x0 + 0.012 * X, i, f'{x0:.2f}' + (f' ({100 * (x0 / tot0 - 1):+.0f}%)' if i else ''), ha='left', va='center',
               fontsize=8.5, color=INK, fontweight='bold')
        out[-1][-3:] = [f'{x0:.2f}' + (f' ({100 * (x0 / tot0 - 1):+.0f}%)' if i else ''), F(x0),
                        F(100 * (x0 / tot0 - 1)) if i else '']
    drawn('fig_alternatives', ['mesh', 'rate_rps', 'proxy', 'label_above_part', 'segment', 'fill', 'left_cores', 'width_cores',
                               'right_cores', 'label_in_segment', 'label_at_bar_end', 'label_at_bar_end_total_cores',
                               f'label_at_bar_end_change_pct_vs_{meshes[0].lower().replace(" ", "_")}'], out)
    b.set_yticks(range(len(meshes)))
    b.set_yticklabels(meshes, fontsize=8.5, color=INK, fontweight='bold')
    b.set_ylim(len(meshes) - 0.5, -0.6)
    b.set_xlim(0, X)
    b.set_xlabel('proxy container CPU, both servers (cores)')
    b.set_title(f'{APP_NAME} at {rate:,} req/s', fontsize=9, loc='left')
    b.grid(axis='y', visible=False)
    b.tick_params(axis='y', length=0, pad=8)
    b.legend([mesh_key(facecolor='MESH', edgecolor='white'), mesh_key(facecolor='MESH', alpha=LIGHT, edgecolor='white')],
             ['user space', 'kernel'], handler_map=TUPLE, handlelength=3.2, loc='lower right', frameon=False, fontsize=7.5)
    save(fig, 'fig_alternatives')


# ---- Fig. E: where the L7 proxy path's CPU lands, per server, at 500 req/s
FRONT_ALPHA = 0.55      # the frontend server's bar: the mesh color, lighter


def fig_nodes():
    rows = read('host_policy_all_r500.csv')
    rate = int(rows[0]['rate_rps'])
    fig, ax = plt.subplots(figsize=(5.4, 3.0))
    W = 0.36
    ymax = max(float(r[f'l7_path_added_cores_{n}']) for r in rows for n in ('jet1', 'jet2'))
    out = []      # drawn: one row per bar (left of a pair: jet1, right: jet2)
    for i, r in enumerate(rows):
        col = COLORS[r['mesh']]
        for j, n in enumerate(('jet1', 'jet2')):
            v = float(r[f'l7_path_added_cores_{n}'])
            x = i + (j - 0.5) * W
            ax.bar(x, v, W * 0.92, color=col, alpha=1.0 if j else FRONT_ALPHA, edgecolor='white', linewidth=0.8, zorder=3)
            ax.text(x, v + 0.024 * ymax, f'{v:.2f}', ha='center', va='bottom', fontsize=7, color=INK)
            out.append([r['mesh'], rate, 'backend server (jet2)' if j else 'frontend server (jet1)',
                        f'solid {col}' if j else f'solid {col} alpha {FRONT_ALPHA}', F(v), f'{v:.2f}'])
    drawn('fig_nodes', ['mesh', 'rate_rps', 'server', 'fill', 'height_cores', 'label_above_bar'], out)
    ax.set_ylim(0, 1.15 * ymax)     # room for the labels under the legend
    ax.set_xticks(range(len(rows)))
    ax.set_xticklabels([r['mesh'] for r in rows])
    ax.set_ylabel('host CPU the L7 proxy path adds (cores)')
    ax.grid(axis='x', visible=False)
    ax.legend([mesh_key(facecolor='MESH', alpha=FRONT_ALPHA, edgecolor='white'), mesh_key(facecolor='MESH', edgecolor='white')],
              ['frontend server (jet1)', 'backend server (jet2)'], handler_map=TUPLE, handlelength=3.2,
              frameon=False, fontsize=7, loc='upper right', ncol=2, bbox_to_anchor=(1.0, 1.12), columnspacing=1.4)
    ax.set_title(f'{APP_NAME} at {rate:,} req/s: where the L7 proxy path\'s CPU lands', fontsize=9, loc='left', y=1.1)
    save(fig, 'fig_nodes')


if __name__ == '__main__':
    fig_policy_all()
    fig_load()
    fig_added()
    fig_alternatives()
    fig_nodes()
