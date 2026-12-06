#!/usr/bin/env python3
"""nodpa.py SOURCES RAW_DIR FIG_DIR: DPUMesh without the DPA on the one-DPU-core Go gRPC microbench of measurement/microbench
(rpc-size 64 B unary echo, 4 connections, open loop, 500 calls/s steps, 5 s warm-up + 10 s measured per point, the DPUMesh
proxy's worker on DPU CPU 1). Raw nodpa_points.csv / nodpa_dpu_cpu.csv (one row per measured point; invalid points kept with
the reason) and the figures.
SOURCES = comma-separated <results dir>:<run dir>=<mode>+<run dir>=<mode>... (results dirs relative to mesh-bench/results).
A run dir's trailing -<n> is its run (1: modes in the order M Mbp A B M2 A2, 2: the reverse order, 2b: a run 2 measured
again, i: the instruction pass; As: 1 and 2 around c, the check of M with As's binaries, and ci its instruction pass); a
trailing ~ on an item marks a run measured again (kept in raw, not drawn). Runs c and ci are kept in raw and not drawn.
As measured:
  nodpa-20261206-noc6:m-1=M+mbp-1=Mbp+a-1=A+b-1=B+m2-1=M2+a2-1=A2+a2-2=A2+m2-2=M2~+b-2=B+a-2=A+mbp-2=Mbp+m-2=M+m2-2b=M2,
  nodpa-inst-20261206-noc6:m-i=M+b-i=B+a-i=A+mbp-i=Mbp,
  nodpa-sleep-20261206-noc6:as-1=As+m-c=M+as-2=As,nodpa-sleep-inst-20261206-noc6:as-i=As+m-ci=M,
  nodpa-a0-20261206-noc6:a0-1=A0+a0-2=A0,nodpa-a0-inst-20261206-noc6:a0-i=A0,nodpa-a02-20261206-noc6:a02-1=A02+a02-2=A02
nodpa.py - RAW_DIR FIG_DIR draws the figures from raw/ only. Each figure's drawn values go to RAW_DIR/<figure>.csv.
Modes (mesh-bench/nodpa-20261206/chain-nodpa.sh), DPUMesh's worker setting (no busy-poll) unless named: M DPUMesh (main +
PR; the DPA moves both directions), As "Arm transfers": every transfer by the worker's Arm core (the DPA threads' steps),
whose tail poller sleeps after 50 us of still tails and is woken by the host post that finds it asleep (DMESH_ARM_SLEEP),
A0 the same without the sleep ("always polling"), B host -> DPU by the host CPU and DPU -> host by the Arm core, M2 / A02 M
and A0 with two DPU workers (CPUs 1-2); busy-poll: Mbp M, A A0, A2 A with two workers. The figures draw M, B and As, one DPU
core (fig_nodpa_transport, fig_nodpa_p99; p99's y axis log, every other axis linear). Validity as measurement/microbench: no failed call, >= 90% of the offered rate
completed, p99 < 1 s, login sessions under 1 core in the CPU window."""
import csv, glob, json, os, sys

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.ticker  # noqa: F401
from matplotlib import font_manager as fm

RES_ROOT = os.path.expanduser('~/microservices-demo/mesh-bench/results')
WORKERS = {'M': 1, 'Mbp': 1, 'A0': 1, 'A': 1, 'As': 1, 'B': 1, 'M2': 2, 'A02': 2, 'A2': 2}
# DPUMesh's worker does not busy-poll (DMESH_BUSY_POLL=0): the configurations that do carry ', busy-poll' in their name
# The Arm design drawn is As (its core sleeps when idle, like DPUMesh's worker); A0, which never sleeps, is 'always polling'
NAME = {'M': 'DPUMesh (DPA)', 'Mbp': 'DPUMesh (DPA), busy-poll', 'As': 'Arm transfers', 'A0': 'Arm transfers, always polling',
        'A': 'Arm transfers, busy-poll', 'B': 'Host-driven forward', 'M2': 'DPUMesh (DPA)',
        'A02': 'Arm transfers, always polling', 'A2': 'Arm transfers, busy-poll'}
# DPUMesh keeps the measurement/ magenta; its busy-poll control a lighter magenta; the two designs without the DPA their own hues
COL = {'M': '#c2399a', 'Mbp': '#e59acb', 'As': '#2f6db5', 'A0': '#7fb2e5', 'A': '#6b7f99', 'B': '#c76b14', 'M2': '#c2399a',
       'A02': '#7fb2e5', 'A2': '#6b7f99'}
# Runs kept in raw and not drawn: 'c' and 'ci' re-measure M with the binaries of the As set (a check that they did not change M)
CHECK = {'c', 'ci'}
# Panel (a) of both figures: the worker core's busy share at the sweep's lowest rate, where the worker has the most idle
# time. (1,000 calls/s is unreliable: the DPU kernel counts /proc/stat by 1 ms ticks, measurement/microbench
# raw/tick_check.csv; from 1,500 calls/s DPUMesh's worker is full too.)
IDLE_RATE = 500
# fig_nodpa_transport and fig_nodpa_p99: DPUMesh, then the two ways without the DPA, the host-side one first
TRANSPORT = ['M', 'B', 'As']


def write(path, rows, cols):
    with open(path, 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for r in rows:
            w.writerow({k: ('' if r.get(k) is None else r.get(k)) for k in cols})


def export(spec, raw):
    rows, cpus = [], []
    for item in spec.split(','):
        res, _, runs = item.partition(':')
        res = res if os.path.isabs(res) else os.path.join(RES_ROOT, res)
        for run in runs.split('+'):
            d, _, mode = run.partition('=')
            superseded = mode.endswith('~')
            mode = mode.rstrip('~')
            rep = d.rsplit('-', 1)[-1]
            cdir = f'{res}/{d}/D3-l7/'
            ev = json.load(open(f'{cdir}evidence.json')).get('evidence', {}) if os.path.exists(f'{cdir}evidence.json') else {}
            meta = json.load(open(f'{cdir}meta.json')) if os.path.exists(f'{cdir}meta.json') else {}
            rates = sorted(int(os.path.basename(p)[1:]) for p in glob.glob(f'{cdir}r*') if os.path.basename(p)[1:].isdigit())
            wcpus = [str(1 + i) for i in range(WORKERS[mode])]
            for rate in rates:
                p = f'{cdir}r{rate}'
                r = dict(mode=mode, configuration=NAME[mode], workers=WORKERS[mode], run=rep,
                         superseded='yes' if superseded else '', offered=rate,
                         source=os.path.relpath(p, RES_ROOT), dpu_proxy_env=(meta.get('dpu') or {}).get('proxy_env', ''))
                if not os.path.exists(f'{p}/summary.json'):
                    r.update(valid='no', invalid_reason='no result (the load generator exited without one)')
                    rows.append(r)
                    continue
                s = json.load(open(f'{p}/summary.json'))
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
                pc = w.get('per_cpu') or {}
                busy = sum(pc[c]['busy'] for c in wcpus if c in pc) if pc else None
                kern = sum(pc[c]['system'] + pc[c]['irq'] + pc[c]['softirq'] for c in wcpus if c in pc) if pc else None
                r.update(valid='no' if bad else 'yes', invalid_reason='; '.join(bad), achieved=s['achieved'],
                         errors=s['errors'], p50_ms=s['p50_ms'], p90_ms=s['p90_ms'], p99_ms=s['p99_ms'],
                         host_cores=s.get('host'), login_cores=s.get('user_slice'), server_cores=s.get('server_cores'),
                         client_cores=s.get('client_cores'), dpu_busy_cores=s.get('dpu_busy'), proxy_cores=s.get('dpu_proxy'),
                         worker_cpus=','.join(wcpus), worker_cpus_busy_cores=busy, worker_cpus_kernel_cores=kern,
                         worker_sleeps_per_s=s.get('dpu_worker_sleeps_per_s'), cpu0_busy_share=s.get('cpu0_busy'),
                         dpu_window_s=w.get('dt'), host_window_s=s.get('host_window_s'),
                         evidence='; '.join(f'{k}={v}' for k, v in ev.items())[:600])
                if os.path.exists(f'{p}/dpu_inst.json'):     # the instruction pass (DPU_INST=1)
                    q = json.load(open(f'{p}/dpu_inst.json'))
                    ins = sum(q['cpus'].get(c, {}).get('instructions', 0) for c in wcpus)
                    cyc = sum(q['cpus'].get(c, {}).get('cycles', 0) for c in wcpus)
                    r.update(inst_client_calls_per_s=q.get('rps'), inst_client_errors=q.get('errors'), inst_count_s=q['count_s'],
                             worker_instructions_per_s=ins / q['count_s'], worker_cycles_per_s=cyc / q['count_s'],
                             worker_instructions_per_call=ins / q['count_s'] / q['rps'] if q.get('rps') else None)
                rows.append(r)
                for c, v in sorted(pc.items(), key=lambda x: (x[0] != 'all', int(x[0]) if x[0].isdigit() else -1)):
                    cpus.append(dict(mode=mode, run=rep, offered=rate, cpu=c, busy_share=v['busy'], user_cores=v['user'],
                                     system_cores=v['system'], irq_cores=v['irq'], softirq_cores=v['softirq']))
    cols = ['mode', 'configuration', 'workers', 'run', 'superseded', 'offered', 'valid', 'invalid_reason', 'achieved', 'errors', 'p50_ms',
            'p90_ms', 'p99_ms', 'host_cores', 'login_cores', 'server_cores', 'client_cores', 'dpu_busy_cores', 'proxy_cores',
            'worker_cpus', 'worker_cpus_busy_cores', 'worker_cpus_kernel_cores', 'worker_sleeps_per_s', 'cpu0_busy_share',
            'inst_client_calls_per_s', 'inst_client_errors', 'inst_count_s', 'worker_instructions_per_s', 'worker_cycles_per_s',
            'worker_instructions_per_call', 'dpu_window_s', 'host_window_s', 'dpu_proxy_env', 'evidence', 'source']
    write(f'{raw}/nodpa_points.csv', rows, cols)
    write(f'{raw}/nodpa_dpu_cpu.csv', cpus, ['mode', 'run', 'offered', 'cpu', 'busy_share', 'user_cores', 'system_cores',
                                             'irq_cores', 'softirq_cores'])
    return rows


def style():
    for f in ('NotoSans-Regular.ttf', 'NotoSans-Bold.ttf'):
        p = f'/usr/share/fonts/truetype/noto/{f}'
        if os.path.exists(p):
            fm.fontManager.addfont(p)
    plt.rcParams.update({'font.family': 'Noto Sans', 'font.size': 8.5, 'axes.spines.top': False, 'axes.spines.right': False,
                         'axes.edgecolor': '#52514e', 'axes.labelcolor': '#0b0b0b', 'xtick.color': '#52514e',
                         'ytick.color': '#52514e', 'axes.grid': True, 'grid.color': '#e4e3df', 'grid.linewidth': 0.6,
                         'axes.axisbelow': True})


def num(v):
    return float(v) if v not in ('', None) else None


def save(fig, out):
    fig.tight_layout()
    for ext in ('png', 'pdf'):
        fig.savefig(f'{out}.{ext}', dpi=200, bbox_inches='tight')
    plt.close(fig)


def sweep(rows, mode, run):
    """the rate sweep's valid points of one run (not the instruction pass, not a run measured again)"""
    return sorted((r for r in rows if r['mode'] == mode and r['run'] == run and r.get('valid') == 'yes'
                   and r['run'] != 'i' and r['run'] not in CHECK and not r.get('superseded')), key=lambda r: int(r['offered']))


def runs(rows, mode):
    """the sweep runs of a mode: '1' and '2' ('2b' stands for run 2 when run 2 was measured again)"""
    return sorted({r['run'] for r in rows if r['mode'] == mode and r['run'] != 'i' and r['run'] not in CHECK
                   and not r.get('superseded')})


def plot(rows, out, raw):
    style()
    fig_transport(rows, f'{out}/fig_nodpa_transport', f'{raw}/fig_nodpa_transport.csv')
    fig_p99(rows, f'{out}/fig_nodpa_p99', f'{raw}/fig_nodpa_p99.csv')


def max_runs(rows, mode):
    """each sweep run's max throughput: its highest valid offered rate"""
    out = []
    for run in runs(rows, mode):
        v = sweep(rows, mode, run)
        if v:
            out.append((run, max(int(r['offered']) for r in v)))
    return out


def mean_curve(rows, mode, col):
    """per offered rate, the mean of col over the sweep runs, at rates every run measured as valid"""
    rs = runs(rows, mode)
    by = {}
    for run in rs:
        for r in sweep(rows, mode, run):
            by.setdefault(int(r['offered']), []).append(num(r[col]))
    return [(x, sum(v) / len(v)) for x, v in sorted(by.items()) if len(v) == len(rs)]


def max_bars(ax, rows, modes, ticks, drawn, panel):
    for i, mode in enumerate(modes):
        mx = max_runs(rows, mode)
        mean = sum(m for _, m in mx) / len(mx)
        ax.bar(i, mean, color=COL[mode], width=0.6)
        ax.text(i, mean, f'{mean:,.0f}', ha='center', va='bottom', fontsize=8)
        drawn += [[panel, NAME[mode], 'max throughput (calls/s)', 'mean of runs', '', mean]]
        drawn += [[panel, NAME[mode], 'max throughput (calls/s)', f'run {run}', '', m] for run, m in mx]
    ax.set_xticks(range(len(modes)), ticks, fontsize=7.8)
    ax.set_ylim(0, 16000)
    ax.set_yticks(range(0, 16001, 4000))
    ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda y, _: f'{y:,.0f}'))
    ax.set_ylabel('max throughput (calls/s)')
    ax.grid(axis='x', visible=False)


def p50_lines(ax, rows, modes, drawn, panel, col='p50_ms', what='p50'):
    for mode in modes:
        c = mean_curve(rows, mode, col)
        ax.plot([x for x, _ in c], [y for _, y in c], color=COL[mode], lw=1.6, marker='o', ms=2.2, label=NAME[mode])
        drawn += [[panel, NAME[mode], f'{what} (ms), mean of runs', '', x, y] for x, y in c]
    ax.set_xlabel('offered load (calls/s)')
    ax.set_ylabel(f'{what} latency (ms)')
    ax.set_xlim(0, 14500)
    ax.set_xticks(range(0, 14001, 2000))
    ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f'{v:,.0f}'))
    ax.set_ylim(bottom=0)


def write_drawn(data, drawn):
    with open(data, 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(['panel', 'configuration', 'value', 'over', 'offered_calls_per_s', 'y'])
        w.writerows(drawn)


def host_lines(ax, rows, modes, drawn, panel):
    for mode in modes:
        c = mean_curve(rows, mode, 'host_cores')
        ax.plot([x for x, _ in c], [y for _, y in c], color=COL[mode], lw=1.6, marker='o', ms=2.2, label=NAME[mode])
        drawn += [[panel, NAME[mode], 'host CPU (cores), mean of runs', '', x, y] for x, y in c]
    ax.set_xlabel('offered load (calls/s)')
    ax.set_ylabel('host CPU (cores)')
    ax.set_xlim(0, 14500)
    ax.set_xticks(range(0, 14001, 2000))
    ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f'{v:,.0f}'))
    ax.set_ylim(0, 2.0)


def fig_three(rows, modes, ticks, out, data, width, host=False):
    """one DPU core, DPUMesh's worker setting (no busy-poll): (a) the worker core's busy share at IDLE_RATE, (b) max
    throughput, (c) p50 against the offered load; with host, (d) the host CPU against the offered load"""
    ratios = [len(modes), len(modes), 5] + ([5] if host else [])
    fig, axs = plt.subplots(1, len(ratios), figsize=(width, 2.5), gridspec_kw={'width_ratios': ratios})
    drawn = []
    ax = axs[0]
    ax.set_title(f'(a) DPU core at {IDLE_RATE:,} calls/s', loc='left', fontsize=9.5)
    for i, mode in enumerate(modes):
        v = [num(r['worker_cpus_busy_cores']) for run in runs(rows, mode) for r in sweep(rows, mode, run)
             if int(r['offered']) == IDLE_RATE]
        mean = sum(v) / len(v)
        ax.bar(i, mean, color=COL[mode], width=0.6)
        ax.text(i, mean, f'{mean:.2f}', ha='center', va='bottom', fontsize=8)
        drawn.append(['a', NAME[mode], 'worker core busy share', 'mean of runs', IDLE_RATE, mean])
    ax.set_xticks(range(len(modes)), ticks, fontsize=7.8)
    ax.set_ylim(0, 1.15)
    ax.set_yticks([0, 0.25, 0.5, 0.75, 1.0])
    ax.set_ylabel('busy share of the core')
    ax.grid(axis='x', visible=False)
    axs[1].set_title('(b) max throughput', loc='left', fontsize=9.5)
    max_bars(axs[1], rows, modes, ticks, drawn, 'b')
    axs[2].set_title('(c) p50 latency', loc='left', fontsize=9.5)
    p50_lines(axs[2], rows, modes, drawn, 'c')
    axs[2].legend(frameon=False, loc='upper left')
    if host:
        axs[3].set_title('(d) host CPU', loc='left', fontsize=9.5)
        host_lines(axs[3], rows, modes, drawn, 'd')
    save(fig, out)
    write_drawn(data, drawn)


def fig_transport(rows, out, data):
    """only the transport differs: DPUMesh (DPA), Host-driven forward (each sender's own CPU submits its DMA: host -> DPU
    the host, DPU -> host the Arm core) and Arm transfers (the DPA threads' steps on the worker's Arm core, asleep when idle)"""
    fig_three(rows, TRANSPORT, ['DPUMesh\n(DPA)', 'Host-driven\nforward', 'Arm\ntransfers'], out, data, 13.0, host=True)


def beyond(rows, mode):
    """the configuration's first overload: the lowest rate past the mean curve at which a run failed, and every run's point
    there (valid or not; a run that left no result there is skipped). Later points of a run are not drawn"""
    end = max(x for x, _ in mean_curve(rows, mode, 'p99_ms'))
    pts = [r for r in rows if r['mode'] == mode and r['run'] in runs(rows, mode) and not r.get('superseded')
           and int(r['offered']) > end]
    over = min(int(r['offered']) for r in pts if r.get('valid') != 'yes')
    return [(r['run'], r, r.get('valid') != 'yes') for r in sorted(pts, key=lambda r: r['run'])
            if int(r['offered']) == over and r.get('p99_ms') not in ('', None)]


def fig_p99(rows, out, data):
    """the configurations of fig_nodpa_transport: p99 against the offered load, y axis log (the user's choice, 12-06: the
    valid points' ms and the overload's seconds on one axis, ratios as constant gaps). Lines: the mean of the runs at
    rates where every run is valid, then on to the point of each run that failed at the configuration's first overload
    rate (beyond()), hollow and labeled with the share of the offered calls that completed. A run still valid at that
    rate is not drawn"""
    fig, ax = plt.subplots(figsize=(6.0, 3.2))
    drawn = []
    for mode in TRANSPORT:
        c = mean_curve(rows, mode, 'p99_ms')
        ax.plot([x for x, _ in c], [y for _, y in c], color=COL[mode], lw=1.6, marker='o', ms=2.2, label=NAME[mode])
        drawn += [['', NAME[mode], 'p99 (ms), mean of runs', '', x, y] for x, y in c]
    # label offsets (points): Arm transfers' two runs fail at the same rate, 71 ms apart
    place = {('As', '1'): (-6, 4, 'right'), ('As', '2'): (-6, -5, 'right'), ('B', '2'): (0, 9, 'center'),
             ('M', '1'): (6, 0, 'left')}
    for mode in TRANSPORT:
        ex, ey = mean_curve(rows, mode, 'p99_ms')[-1]
        for run, r, failed in beyond(rows, mode):
            if not failed:      # a run still valid at that rate: in raw, not drawn (the line goes to the failure only)
                continue
            x, y = int(r['offered']), num(r['p99_ms'])
            # the line goes on from the mean curve's last point to the failed run's point at the first overload rate
            ax.plot([ex, x], [ey, y], color=COL[mode], lw=1.6, zorder=3)
            share = num(r['achieved']) / x
            ax.plot([x], [y], marker='o', ms=5, mfc='white', mec=COL[mode], mew=1.3, ls='none', zorder=4)
            dx, dy, ha = place[(mode, run)]
            ax.annotate(f'{share:.0%}', (x, y), xytext=(dx, dy), textcoords='offset points', ha=ha, va='center',
                        fontsize=7.5, color=COL[mode])
            drawn.append(['', NAME[mode], 'p99 (ms), failed calls', f'run {run}', x, y])
            drawn.append(['', NAME[mode], 'share of offered calls completed', f'run {run}', x, share])
    ax.set_yscale('log')
    ax.set_ylim(1, 5000)
    ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f'{v:,.0f}'))
    ax.set_xlim(0, 14500)
    ax.set_xticks(range(0, 14001, 2000))
    ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f'{v:,.0f}'))
    ax.set_xlabel('offered load (calls/s)')
    ax.set_ylabel('p99 latency (ms, log)')
    first = ax.legend(frameon=False, loc='upper left')
    ax.add_artist(first)
    from matplotlib.lines import Line2D
    marks = [Line2D([], [], marker='o', ms=5, mfc='white', mec='#0b0b0b', mew=1.3, ls='none',
                    label='failed calls; label: calls completed')]
    ax.legend(handles=marks, frameon=False, loc='upper left', bbox_to_anchor=(0.0, 0.70), fontsize=7.5)
    save(fig, out)
    write_drawn(data, drawn)


if __name__ == '__main__':
    res, raw, fig = sys.argv[1:4]
    os.makedirs(fig, exist_ok=True)
    if res == '-':
        rows = list(csv.DictReader(open(f'{raw}/nodpa_points.csv')))
    else:
        os.makedirs(raw, exist_ok=True)
        rows = export(res, raw)
    print(len(rows), 'rows')
    plot(rows, fig, raw)
