#!/usr/bin/env python3
"""plot_figs.py RAW_DIR OUT_DIR: draw every figure of a one-node measurement set from its raw CSVs alone (English only).

  python3 plot_figs.py ob/raw ob/fig                 (Online Boutique, 26 pods)
  python3 plot_figs.py dsb-patch/raw dsb-patch/fig   (DeathStarBench hotelReservation, choibar fork, 30 pods)

  figure                 inputs read (written by export_figdata.py)                    drawn values written
  fig_policy_all         host_policy_all_r500.csv                                      fig_policy_all.csv        Fig. A
  fig_policy_cost_r500   policy_cost_r500.csv                                          fig_policy_cost_r500.csv  Fig. B
  fig_load               load_curve.csv                                                fig_load.csv              Fig. C
  fig_added              host_added_over_no_sidecar.csv, load_curve.csv (status)       fig_added.csv (+ status)
  fig_alternatives       proxy_cpu_r500.csv                                            fig_alternatives.csv      Fig. D
Every figure also writes RAW_DIR/fig_<figure>.csv: exactly what it draws, one row per bar segment, table cell or point,
in drawing order, values unrounded (RAW_DIR/README.md describes the columns). Fig. C has one row per policy set (L7
proxy path only, every supported policy) and host CPU, p50, p99 panels. The settings a figure needs (app_name,
load_curve_p50_end_ms, load_curve_p99_end_ms, fig_alternatives_xmax) are in RAW_DIR/plot_settings.csv. Needs
matplotlib; latency axes are linear and start at 0.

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

RAW, OUT = sys.argv[1], sys.argv[2]
for f in ('NotoSans-Regular.ttf', 'NotoSans-Bold.ttf'):
    p = f'/usr/share/fonts/truetype/noto/{f}'
    if os.path.exists(p):
        fm.fontManager.addfont(p)
plt.rcParams.update({'font.family': 'Noto Sans', 'font.size': 8.5, 'axes.spines.top': False, 'axes.spines.right': False,
                     'axes.edgecolor': '#52514e', 'axes.labelcolor': '#0b0b0b', 'xtick.color': '#52514e',
                     'ytick.color': '#52514e', 'axes.grid': True, 'grid.color': '#e4e3df', 'grid.linewidth': 0.6,
                     'axes.axisbelow': True})
INK, MUTED = '#0b0b0b', '#8a8984'
COLORS = {'No sidecar': '#52514e', 'Linkerd': '#2a78d6', 'Istio sidecar': '#eb6834', 'Istio ambient': '#1baf7a', 'Cilium': '#eda100'}
MESHES = ['Linkerd', 'Istio sidecar', 'Istio ambient', 'Cilium']
THOUSANDS = StrMethodFormatter('{x:,.0f}')      # tick labels with a thousands comma (7,500), as in measurement/'s glossary
HOLLOW_LABEL = 'dropped or failed requests, or < 95% served'     # the one meaning of a hollow marker in every figure


def read(name):
    return list(csv.DictReader(open(f'{RAW}/{name}')))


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
TEXT = {r['key']: r['value'] for r in read('plot_settings.csv')}      # the figures' settings
APP_NAME = TEXT['app_name']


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
                pct = 100 * h / n0
                ax.bar(i, h, 0.6, bottom=y, color=col, edgecolor='white', linewidth=0.8, zorder=3)
                ax.text(i, y + h / 2, f'{name}\n{pct:+.0f}%', ha='center', va='center', fontsize=6.5, color='white', zorder=4,
                        linespacing=1.1)
                out.append([m, rate, f'+ L7 proxy path: {name}', f'solid {col}', F(y), F(h), F(y + h), f'{name} {pct:+.0f}%',
                            F(pct), '', ''])
                y += h
        else:
            ax.bar(i, path, 0.6, bottom=n0, color=COLORS[m], edgecolor='white', linewidth=0.8, zorder=3)
            out.append([m, rate, '+ L7 proxy path', f'solid {COLORS[m]}', F(n0), F(path), F(n0 + path), '', '', '', ''])
        x = float(r['all_policies_host_x_no_sidecar'])
        ax.bar(i, top - (n0 + path), 0.6, bottom=n0 + path, edgecolor=COLORS[m], zorder=3, **HATCH)
        ax.text(i, top + 0.018 * ymax, f'{x:.2f}x', ha='center', fontsize=7.5, color=INK)
        out.append([m, rate, '+ every supported policy', f'hatch {COLORS[m]}', F(n0 + path), F(top - (n0 + path)), F(top), '', '',
                    f'{x:.2f}x', F(x)])
    drawn('fig_policy_all', ['mesh', 'rate_rps', 'segment', 'fill', 'bottom_cores', 'height_cores', 'top_cores',
                             'label_in_segment', 'label_in_segment_pct_of_no_sidecar', 'label_above_bar',
                             'label_above_bar_x_no_sidecar'], out)
    ax.set_ylim(0, 1.12 * ymax)     # room for the labels under the legend
    ax.set_xticks(range(len(names)))
    ax.set_xticklabels(names)
    ax.set_ylabel('host busy cores')
    ax.grid(axis='x', visible=False)
    handles = [Patch(facecolor=NO_SIDECAR_FILL), mesh_key(facecolor='MESH', edgecolor='white'),
               mesh_key(edgecolor='MESH', **HATCH)]
    ax.legend(handles, ['No sidecar', '+ L7 proxy path', '+ every supported policy'], handler_map=TUPLE, handlelength=3.2,
              frameon=False, fontsize=7, loc='upper right', ncol=3, bbox_to_anchor=(1.0, 1.12), columnspacing=1.4)
    ax.set_title(f'{APP_NAME} at {rate:,} req/s', fontsize=9, loc='left', y=1.1)
    save(fig, 'fig_policy_all')


# ---- Fig. B: the host CPU each policy adds, per mesh, as % of the no sidecar host CPU
# row groups: (heading or None, rows). The path rows and the every-supported-policy row stand alone; the single policies
# sit under a heading: the L4 ones, then the L7 ones that work on every request, then the L7 ones that only check a rule
# on each request (their spread sets the noise)
ORDER = [(None, ['l4path']),
         ('L4 policies', ['l4mtls', 'l4authz', 'l4metrics', 'l4log']),
         (None, ['l7path']),
         ('L7 policies that work on every request', ['log', 'trace', 'metrics', 'regex50', 'mtls']),
         ('L7 policies that only check a rule', ['authz', 'regex', 'split', 'header', 'retry', 'cb', 'ratelimit']),
         (None, ['all'])]
# the fill of a cell whose cost is above the noise (within_noise = no): a neutral grey, not any mesh's hue, since
# every column is a mesh and a tint of a mesh color would read as that mesh
ABOVE_NOISE = '#dcdbd5'


def fig_policy_cost():
    rows = read('policy_cost_r500.csv')
    rate, n0, nz = int(rows[0]['rate_rps']), float(rows[0]['no_sidecar_host_cores']), float(rows[0]['noise_cores'])
    pct = 100 * nz / n0
    out = []      # drawn: one row per table cell, with the unit line's and the legend's values
    meshes = list(dict.fromkeys(r['mesh'] for r in rows))
    cell = {(r['row'], r['mesh']): r for r in rows}
    label = {r['row']: (r['layer'], r['policy']) for r in rows}
    assert sorted(k for _, ks in ORDER for k in ks) == sorted(label), 'ORDER must list every row once'
    fig, ax = plt.subplots(figsize=(7.0, 7.2))
    ax.set_xlim(0, 1 + len(meshes))
    ax.axis('off')
    W0 = 1.0    # label column width (axis units)
    for j, m in enumerate(meshes):
        ax.text(W0 + j + 0.5, -0.35, m, ha='center', va='center', fontsize=8.5, color=INK, fontweight='bold')
    y = 0
    for gi, (heading, keys) in enumerate(ORDER):
        if gi:
            y += 0.3      # a gap between groups
        if heading:
            ax.text(0.02, y + 0.42, heading, ha='left', va='center', fontsize=7.8, color=INK, fontweight='bold')
            y += 0.6
        for key in keys:
            layer, name = label[key]
            row_label = name if heading or key.endswith('path') else f'{layer}: {name}'
            ax.text(W0 - 0.04, y + 0.5, row_label, ha='right', va='center', fontsize=7.6, color=INK)
            for j, m in enumerate(meshes):
                c, x0 = cell[(key, m)], W0 + j
                common = [key, heading or '', row_label, m]
                tail = [F(n0), F(pct), F(nz)]
                if c['no_value_reason']:      # no number: why, in place
                    ax.text(x0 + 0.5, y + 0.5, c['no_value_reason'], ha='center', va='center', fontsize=6.8, color=INK)
                    out.append(common + [c['no_value_reason'], '', ''] + tail)
                    continue
                if c['within_noise'] == 'no':
                    ax.add_patch(plt.Rectangle((x0 + 0.03, y + 0.06), 0.94, 0.88, color=ABOVE_NOISE, lw=0))
                v = float(c['added_pct_of_no_sidecar'])
                ax.text(x0 + 0.5, y + 0.5, f'{v:+.0f}%', ha='center', va='center', fontsize=7.8, color=INK)
                out.append(common + [f'{v:+.0f}%', F(v), 'yes' if c['within_noise'] == 'no' else 'no'] + tail)
            y += 1
    # above the table, top down: the title, what a cell's number is, the key to the fill
    ax.set_ylim(y + 0.1, -3.3)
    ax.text(0.02, -3.25, f'Host CPU each policy adds, {APP_NAME} at {rate:,} req/s', fontsize=9.5, color=INK, va='top')
    ax.text(0.02, -2.55, f'cells: added host CPU, % of the no sidecar host CPU ({n0:.2f} cores)', fontsize=8, color=INK, va='top')
    for x, face, edge, text in ((0.02, ABOVE_NOISE, ABOVE_NOISE, f'above the noise (+{pct:.1f}% = {nz:.2f} cores)'),
                                (2.0, 'white', '#c9c8c3', 'within the noise, or below 0')):
        ax.add_patch(plt.Rectangle((x, -1.72), 0.16, 0.42, facecolor=face, edgecolor=edge, lw=0.8))
        ax.text(x + 0.22, -1.51, text, ha='left', va='center', fontsize=7.6, color=INK)
    fig.subplots_adjust(left=0.02, right=0.99, top=0.99, bottom=0.01)
    save(fig, f'fig_policy_cost_r{rate}')
    drawn(f'fig_policy_cost_r{rate}', ['row', 'group_heading', 'row_label', 'mesh', 'cell_text', 'cell_pct_of_no_sidecar',
                                       'shaded_above_noise', 'unit_line_no_sidecar_host_cores', 'legend_noise_pct',
                                       'legend_noise_cores'], out)


# ---- Fig. C: the load curve up to where the 16 cores are full
P99_END = float(TEXT['load_curve_p99_end_ms'])
P50_END = float(TEXT['load_curve_p50_end_ms'])


def load_series():
    """{(mesh, policies): {'cpu': [(rate, host)], 'lat': [(rate, p50, p99)], 'past': {rate}, 'ach': {rate: achieved},
    'end': {1: p50 panel's last load, 2: p99 panel's last load}} in the file's order. The p50 panel runs up to its first
    load whose p50 reaches P50_END, the p99 panel up to its first load whose p99 reaches P99_END, the CPU panel over
    both; 'past' holds the loads that dropped or failed requests or served under 95% of the offered rate (hollow)."""
    out = {}
    rows = read('load_curve.csv')
    for r in rows:
        s = out.setdefault((r['mesh'], r['policies']), {'cpu': [], 'lat': [], 'past': set(), 'ach': {}, 'config': r['config']})
        if r['status'] != 'clean':
            s['past'].add(int(r['rate_rps']))
        s['ach'][int(r['rate_rps'])] = float(r['achieved_rps'])
        s['cpu'].append((int(r['rate_rps']), float(r['host_cores'])))
        s['lat'].append((int(r['rate_rps']), float(r['p50_ms']), float(r['p99_ms'])))
    failed = {(r['mesh'], r['policies'], int(r['rate_rps'])) for r in rows if r['status'] == 'failed'}
    for key, s in out.items():
        # each latency panel's end: the first load whose value reaches the panel's level (so every curve gets at
        # least that far; the axis is cut at that level, so every curve leaves through its top), or the last load before the first that stops the
        # curve, whichever comes first. A load stops it when 5% or more of its requests failed (that latency is
        # mostly of error responses) or when it collapsed: it served 5% or more fewer successful requests than the
        # load below it (OB Linkerd L7 at 3,750: a few % of the requests stall for 10 s or more)
        def ends(stop):
            before = [p[0] for p in s['lat'] if stop is not None and p[0] < stop]
            res = {}
            for k, level in ((1, P50_END), (2, P99_END)):
                reach = next((p[0] for p in s['lat'] if p[k] >= level), None)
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


MS = (2.4, 3.4)     # marker sizes of Fig. C: a point, a hollow point (250 / 500 req/s steps: small)
CPU_TOP = 16        # the server's cores: the CPU axes end at the capacity


def X(s, pts):
    """x of a series' points: the achieved throughput (successful requests per second)"""
    return [s['ach'][p[0]] for p in pts]


def LAT(s, k):
    """the latency points of panel k (1 p50, 2 p99), up to that panel's end"""
    end = s['end'][k]
    return [p for p in s['lat'] if end is None or p[0] <= end]


def hollow(ax, s, pts, k, col, size):
    """the not-clean points of a series: white-filled markers over its line"""
    xs = [p for p in pts if p[0] in s['past']]
    if xs:
        ax.plot(X(s, xs), [p[k] for p in xs], linestyle='none', marker='o', markersize=size, color=col,
                markerfacecolor='white', markeredgewidth=1.2, zorder=4)


def hollow_key(size):
    return Line2D([], [], color=MUTED, linewidth=0, marker='o', markersize=size, markerfacecolor='white',
                  markeredgewidth=1.2, label=HOLLOW_LABEL)


ROWS = (('base', 'L7 proxy path only'), ('all', 'Every supported policy'))


def fig_load():
    """one row per policy set, so each panel answers one question: host CPU (a / d), p50 (b / e), p99 (c / f)"""
    S = load_series()
    fig, axes = plt.subplots(2, 3, figsize=(11.0, 6.4), sharex=True)
    letters = iter('abcdef')
    out = []      # drawn: one row per point
    for ri, (pol, row_name) in enumerate(ROWS):
        cpu, p50, p99 = axes[ri]
        panels = [(cpu, f'({"ad"[ri]})', 'host CPU', 'cores'), (p50, f'({"be"[ri]})', 'p50', 'ms'), (p99, f'({"cf"[ri]})', 'p99', 'ms')]
        for label in dict.fromkeys(m for m, _ in S):
            if (label, pol) not in S:
                continue
            s, col = S[(label, pol)], COLORS[label]
            for (ax, letter, what, unit), pts, k in zip(panels, (s['cpu'], LAT(s, 1), LAT(s, 2)), (1, 1, 2)):
                ax.plot(X(s, pts), [p[k] for p in pts], color=col, linewidth=2, marker='o', markersize=MS[0], zorder=3)
                hollow(ax, s, pts, k, col, MS[1])
                out += [[letter, row_name, what, label, pol, s['config'], p[0], F(x), F(p[k]), unit,
                         'yes' if p[0] in s['past'] else 'no'] for p, x in zip(pts, X(s, pts))]
        cpu.set_ylim(0, CPU_TOP)
        cpu.set_yticks(range(0, CPU_TOP + 1, 4))
        cpu.set_ylabel('host busy cores')
        cpu.set_title(f'({next(letters)}) host CPU', fontsize=9, loc='left')
        # cut at the end level: each curve's last point lies past it, so every curve leaves through the top edge
        p50.set_ylim(0, P50_END)
        p99.set_ylim(0, P99_END)
        for ax, t in ((p50, 'p50'), (p99, 'p99')):
            ax.set_ylabel('latency (ms)')
            ax.yaxis.set_major_formatter(THOUSANDS)
            ax.set_title(f'({next(letters)}) {t}', fontsize=9, loc='left')
    xmax = max(x for ax in axes.flat for ln in ax.get_lines() for x in ln.get_xdata())
    # 1,000 req/s apart unless that makes more than 12 ticks (then the first of 2,000 / 5,000 / 10,000 giving 8 or fewer)
    step = 1000 if xmax / 1000 <= 12 else next(st for st in (2000, 5000, 10000) if xmax / st <= 8)
    for ax in axes.flat:
        ax.set_xlim(0, 1.03 * xmax)
        ax.set_xticks(list(range(step, int(xmax) + 1, step)))
        ax.xaxis.set_major_formatter(THOUSANDS)
        ax.tick_params(labelbottom=True)
    for ax in axes[1]:
        ax.set_xlabel('achieved throughput (req/s)')
    fig.subplots_adjust(left=0.06, right=0.995, top=0.86, bottom=0.08, wspace=0.27, hspace=0.52)
    # row headings, left above each row's panel titles
    for ri, (_, name) in enumerate(ROWS):
        box = axes[ri][0].get_position()
        fig.text(box.x0 - 0.045, box.y1 + 0.055, name, fontsize=10, fontweight='bold', color=INK, va='bottom')
    handles = [Line2D([], [], color=COLORS[m], linewidth=2, marker='o', markersize=MS[0], label=m)
               for m in dict.fromkeys(m for m, _ in S)]
    if any(s['past'] for s in S.values()):
        handles.append(hollow_key(MS[1] + 1.6))
    fig.legend(handles=handles, loc='lower right', bbox_to_anchor=(0.995, axes[0][0].get_position().y1 + 0.05),
               ncol=len(handles), frameon=False, fontsize=8, columnspacing=1.6)
    save(fig, 'fig_load')
    drawn('fig_load', ['panel', 'row', 'quantity', 'mesh', 'policies', 'config', 'offered_rps', 'x_achieved_rps', 'y', 'y_unit',
                       'hollow'], out)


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
            pts = [(int(r['rate_rps']), float(r['added_pct_of_no_sidecar']), r['config'], r['status']) for r in rows
                   if r['mesh'] == label and r['policies'] == pol]
            if not pts:
                continue
            past = S[(label, pol)]['past']
            # the input's status (clean, low_rps, some_failed: a few requests failed, none dropped) names why a point is
            # hollow; hollow itself is load_curve.csv's status other than clean, as in fig_load
            assert all((st != 'clean') == (rate in past) for rate, _, _, st in pts), (label, pol)
            ax = axes[i]
            ax.plot([p[0] for p in pts], [p[1] for p in pts], color=col, linewidth=2, zorder=3)
            for rate, add, cfg, st in pts:
                ax.plot(rate, add, marker='o', markersize=4.5, color=col, markeredgewidth=1.4,
                        markerfacecolor='white' if rate in past else col, zorder=4)
                any_hollow |= rate in past
                out.append([f'({"ab"[i]})', ROWS[i][1], label, pol, cfg, rate, F(add), 'yes' if rate in past else 'no', st])
    for ax, letter, (_, name) in zip(axes, 'ab', ROWS):
        ax.set_title(f'({letter}) {name}', fontsize=9, loc='left')
    axes[0].set_ylabel('host CPU added over no sidecar (%)')
    axes[0].set_ylim(0, None)
    xmax = max(x for ax in axes for ln in ax.get_lines() for x in ln.get_xdata())
    for ax in axes:
        ax.set_xlabel('offered load (req/s)')
        ax.set_xlim(FROM - 200, xmax + 200)
        # 500 req/s apart unless that makes more than 12 ticks (then the first of 1,000-10,000 giving 8 or fewer)
        step = 500 if xmax / 500 <= 12 else next(st for st in (1000, 2000, 5000, 10000) if xmax / st <= 8)
        ax.set_xticks(list(range(step, int(xmax) + 1, step)))
        ax.xaxis.set_major_formatter(THOUSANDS)
    handles = [Line2D([], [], color=COLORS[m], linewidth=2, marker='o', markersize=4.5, label=m) for m in meshes]
    if any_hollow:
        handles.append(Line2D([], [], color=MUTED, linewidth=0, marker='o', markersize=4.5, markerfacecolor='white',
                              markeredgewidth=1.4, label=HOLLOW_LABEL))
    fig.tight_layout(rect=(0, 0, 1, 0.92))
    fig.legend(handles=handles, loc='upper right', bbox_to_anchor=(1.0, 1.0), ncol=len(handles), frameon=False, fontsize=7.5,
               columnspacing=1.4)
    save(fig, 'fig_added')
    drawn('fig_added', ['panel', 'row', 'mesh', 'policies', 'config', 'x_offered_rps', 'y_added_pct_of_no_sidecar', 'hollow', 'status'],
          out)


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
    X = float(TEXT['fig_alternatives_xmax'])    # the x axis' end (cores); labels and gaps scale with it
    fig, b = plt.subplots(figsize=(7.8, 3.2))
    H, tot0 = 0.36, None
    out = []      # drawn: one row per bar segment, with its row's end label
    for i, m in enumerate(meshes):
        col, x0, seg = COLORS[m], 0, []
        for r in (r for r in rows if r['mesh'] == m):
            u, k = float(r['user_cores']), float(r['kernel_cores'])
            b.barh(i, u, H, left=x0, color=col, **BAR)
            b.barh(i, k, H, left=x0 + u, color=col, alpha=LIGHT, **BAR)
            if u >= 0.06 * X:
                b.text(x0 + u / 2, i, f'{u:.2f}', ha='center', va='center', fontsize=7.5, color=ink_on(col))
            if k >= 0.06 * X:
                b.text(x0 + u + k / 2, i, f'{k:.2f}', ha='center', va='center', fontsize=7.5, color=INK)
            b.text(x0 + (u + k) / 2, i - 0.32, KIND[r['proxy']], ha='center', va='center', fontsize=7.5, color=INK)
            seg += [[m, rate, KIND[r['proxy']], 'user space', F(x0), F(u), f'{u:.2f}' if u >= 0.06 * X else ''],
                    [m, rate, KIND[r['proxy']], 'kernel', F(x0 + u), F(k), f'{k:.2f}' if k >= 0.06 * X else '']]
            x0 += u + k
        tot0 = tot0 or x0
        end = f'{x0:.2f}' + (f' ({100 * (x0 / tot0 - 1):+.0f}%)' if i else '')
        b.text(x0 + 0.012 * X, i, end, ha='left', va='center', fontsize=8.5, color=INK, fontweight='bold')
        out += [s + [F(x0), F(100 * (x0 / tot0 - 1)) if i else '', end] for s in seg]
    b.set_yticks(range(len(meshes)))
    b.set_yticklabels(meshes, fontsize=8.5, color=INK, fontweight='bold')
    b.set_ylim(len(meshes) - 0.5, -0.6)
    b.set_xlim(0, X)
    b.set_xlabel('proxy container CPU (cores)')
    b.set_title(f'{APP_NAME} at {rate:,} req/s', fontsize=9, loc='left')
    b.grid(axis='y', visible=False)
    b.tick_params(axis='y', length=0, pad=8)
    b.legend([mesh_key(facecolor='MESH', edgecolor='white'), mesh_key(facecolor='MESH', alpha=LIGHT, edgecolor='white')],
             ['user space', 'kernel'], handler_map=TUPLE, handlelength=3.2, loc='lower right', frameon=False, fontsize=7.5)
    save(fig, 'fig_alternatives')
    drawn('fig_alternatives', ['mesh', 'rate_rps', 'proxy_label', 'part', 'left_cores', 'width_cores', 'label_in_segment',
                               'mesh_total_cores', 'mesh_total_change_pct_vs_istio_sidecar', 'row_end_label'], out)


if __name__ == '__main__':
    fig_policy_all()
    fig_policy_cost()
    fig_load()
    fig_added()
    fig_alternatives()
