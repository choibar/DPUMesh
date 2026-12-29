#!/usr/bin/env python3
"""wake.py RAW_DIR FIG_DIR [grpc=SPEC] [prof=SPEC] [stage=SPEC]: does the DPU worker need to take every pending completion in
one pass of its loop? DPUMesh's worker takes up to 8,192 completions per pass and sleeps only when none is left. A
measurement switch (not a mode of DPUMesh) makes it take one at a time:
  W   DPUMesh
  WP  the DPU worker (DMESH_WAKE_EACH=pass): one completion per pass of its loop, the next pass at once, no sleep between
The one-DPU-core Go gRPC microbench of measurement/no-dpa (rpc-size 64 B unary echo, 4 connections, open loop, 500 calls/s
steps), on the shared cluster (control plane rapids4; 12-07). As exported (2026-12-08, from the 12-07 runs):
  grpc=wake-20261207-noc6:w-1=W+w-2=W+wp-1=WP
The profile set (prof=, one run each, 12-07 13:34-13:46): the same configurations with the DPU worker's loop counters
(DMESH_LOOP_STATS=1: once a second the loop's passes, the passes that took no completion, the completions taken and what woke
the worker) and DPU_PERF=1 (after each measured point a second client at the same rate and perf record -a -F 999 for 4.5 s;
the measured window carries no profiler):
  prof=wake-prof-20261207:lw-p=W+lp-p=WP
The stage profile (stage=, one run each, 12-07 14:21-14:30): DPUMesh and one completion per pass with the loop counters
on and DPU_PROF2=1 (run_rpc1_nodpa.py: after each measured point a second client at the same rate; on the worker CPU perf
record of instructions, then of cycles, 4.5 s each, then perf stat of cycles, instructions, L1I/L1D/L2D refills and
front-end/back-end stall cycles for 4 s):
  stage=wake-stage-20261207:ls-w=W+ls-p=WP
The figure fig_wake_max (max throughput) is drawn from RAW_DIR/grpc_points.csv; its drawn values go to
RAW_DIR/fig_wake_max.csv. The profile CSVs are the report's tables. With no SPEC it draws from RAW_DIR only."""
import csv, glob, json, os, re, sys

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.ticker  # noqa: F401
from matplotlib import font_manager as fm

RES_ROOT = os.path.expanduser('~/microservices-demo/mesh-bench/results')
WORKERS = {'W': 1, 'WP': 1}
NAME = {'W': 'DPUMesh', 'WP': 'DPU worker: one completion per pass, no sleep'}
# DPUMesh keeps the measurement/ magenta; the variant its own hue
COL = {'W': '#c2399a', 'WP': '#3a6fb0'}
CHECK = set()
WARM, DUR = 5, 10          # run_rpc1: a client process runs WARM s unmeasured, then DUR s measured
# the DPU worker core's perf samples in four groups; a sample's period is its cycles
GROUPS = ['Linkerd L7', 'tokio scheduling', 'DMA driver + DOCA', 'kernel']
PERF_LINE = re.compile(r'^\s*(.+?)\s+(\d+)/(\d+)\s+\[(\d+)\]\s+([\d.]+):\s+(\d+)\s+([0-9a-f]+)\s+(.*)\s+\((.*)\)\s*$')


def group(comm, sym, dso):
    """a perf sample's group: idle (the idle task), kernel, DMA driver + DOCA (the proxy's DMA driver and shim, the DOCA and
    mlx5 libraries), tokio scheduling (the runtime), or Linkerd L7 (everything else of the proxy: Linkerd's stack, HTTP/2, hyper,
    their futures, the allocator, libc)"""
    d = dso.rsplit('/', 1)[-1]
    if comm == 'swapper' or ('idle' in sym and 'kallsyms' in d):
        return 'idle'
    if 'kallsyms' in d:
        return 'kernel'
    if d.startswith(('libdoca', 'libmlx5', 'libibverbs', 'libflexio')) or 'dmesh' in sym or 'linkerd_doca' in sym:
        return 'DMA driver + DOCA'
    if 'tokio::' in sym or 'mio::' in sym:
        return 'tokio scheduling'
    return 'Linkerd L7'


def perf_cycles(path, cpu):
    """cycles per group on one CPU (its perf samples' periods), idle left out"""
    import gzip
    c = {}
    for line in gzip.open(path, 'rt'):
        m = PERF_LINE.match(line)
        if not m or int(m.group(4)) != int(cpu):
            continue
        g = group(m.group(1), m.group(8), m.group(9))
        if g != 'idle':
            c[g] = c.get(g, 0) + int(m.group(6))
    return c


def prof_export(spec, raw):
    """the profile set: per point the loop counters inside the measured window (the lines whose second lies wholly in it,
    after the DPU clock offset the harness measured) and the worker core's busy time per call and per pass split by the
    cycle shares of the perf pass"""
    rows = []
    for item in spec.split(','):
        res, _, runs = item.partition(':')
        res = res if os.path.isabs(res) else os.path.join(RES_ROOT, res)
        for run in runs.split('+'):
            d, _, mode = run.partition('=')
            base = f'{res}/{d}/D3-l7'
            off = json.load(open(f'{base}/meta.json'))['dpu_clock_offset_s']
            lines = [{k: float(v) for k, v in (x.split('=', 1) for x in l.split()[1:])}
                     for p in glob.glob(f'{base}/proxy-*.log') for l in open(p) if '[dmesh-loop]' in l]
            for p in sorted(glob.glob(f'{base}/r*/summary.json'), key=lambda p: int(p.split('/')[-2][1:])):
                s = json.load(open(p))
                r = s['result']
                t0, t1 = r['start_ns'] / 1e9 + off, r['end_ns'] / 1e9 + off
                w = [x for x in lines if x['t'] - x['ms'] / 1000 >= t0 + 0.3 and x['t'] <= t1 - 0.3]
                sec = sum(x['ms'] for x in w) / 1000
                S = lambda k: sum(x[k] for x in w) / sec
                rps, busy = r['rps'], s['worker_cpu_busy']
                row = dict(mode=mode, configuration=NAME[mode], offered=s['rate'], achieved=rps, errors=r['errors'],
                           p50_ms=s['p50_ms'], worker_cpu_busy=busy, loop_seconds=round(sec, 3),
                           passes_per_s=S('passes'), empty_passes_per_s=S('empty'), completions_per_s=S('completions'),
                           passes_on_at_once_per_s=S('yields'), passes_into_wait_per_s=S('waits'),
                           woken_by_completion_per_s=S('w_data'), woken_by_response_ready_per_s=S('w_ready'),
                           woken_by_timer_per_s=S('w_timer'), woken_by_own_eventfd_per_s=S('w_kick'),
                           passes_per_call=S('passes') / rps, completions_per_call=S('completions') / rps,
                           completions_per_pass=S('completions') / S('passes'),
                           worker_us_per_call=busy * 1e6 / rps, worker_us_per_pass=busy * 1e6 / S('passes'),
                           perf_source=os.path.relpath(p.replace('summary.json', 'dpu_perf.txt.gz'), RES_ROOT))
                c = perf_cycles(p.replace('summary.json', 'dpu_perf.txt.gz'), Q_WORKER_CPU)
                tot = sum(c.values())
                for g in GROUPS:
                    k = g.split()[0].lower() if g != 'DMA driver + DOCA' else 'dma'
                    row[f'{k}_cycles'] = c.get(g, 0)
                    row[f'{k}_share'] = c.get(g, 0) / tot
                    row[f'{k}_us_per_call'] = row['worker_us_per_call'] * c.get(g, 0) / tot
                    row[f'{k}_us_per_pass'] = row['worker_us_per_pass'] * c.get(g, 0) / tot
                rows.append(row)
    cols = list(rows[0].keys())
    cols.remove('perf_source'); cols.append('perf_source')
    write(f'{raw}/loop_points.csv', rows, cols)
    return rows


Q_WORKER_CPU = 1
# the stage profile's groups: the proxy's HTTP/2 apart from the rest of Linkerd
STAGES = ['HTTP/2', 'Linkerd stack', 'tokio scheduling', 'DMA driver + DOCA', 'kernel']


def stage(comm, sym, dso):
    """group() with HTTP/2 (h2::, its HPACK) taken out of Linkerd L7; the rest of it is the Linkerd stack"""
    g = group(comm, sym, dso)
    if g == 'Linkerd L7':
        return 'HTTP/2' if ('h2::' in sym or 'hpack' in sym) else 'Linkerd stack'
    return g


def stage_shares(path):
    """each stage's share of the samples' periods (instructions or cycles) in a perf script file, idle left out"""
    import gzip
    c = {}
    for line in gzip.open(path, 'rt'):
        m = PERF_LINE.match(line)
        if not m:
            continue
        g = stage(m.group(1), m.group(8), m.group(9))
        if g != 'idle':
            c[g] = c.get(g, 0) + int(m.group(6))
    tot = sum(c.values())
    return {g: c.get(g, 0) / tot for g in STAGES}


def stage_export(spec, raw):
    """the stage profile: per point the worker core's counts per call (perf stat over the second client's load, divided by
    its calls) and per stage the instructions and cycles per call (those totals times the stage's share in the instruction
    and cycle samples)"""
    pts, stg = [], []
    for item in spec.split(','):
        res, _, runs = item.partition(':')
        res = res if os.path.isabs(res) else os.path.join(RES_ROOT, res)
        for run in runs.split('+'):
            d, _, mode = run.partition('=')
            for p in sorted(glob.glob(f'{res}/{d}/D3-l7/r*/dpu_prof.json'), key=lambda p: int(p.split('/')[-2][1:])):
                j = json.load(open(p))
                c = j['counts']
                rps = j.get('rps') or j['rate']
                calls = rps * j['stat_s']
                row = dict(mode=mode, configuration=NAME[mode], offered=j['rate'], profile_client_calls_per_s=rps,
                           profile_client_errors=j.get('errors'), stat_seconds=j['stat_s'],
                           **{f'{k}_per_call': v / calls for k, v in c.items()},
                           ipc=c['instructions'] / c['cycles'],
                           frontend_stall_share=c['stall_frontend'] / c['cycles'],
                           backend_stall_share=c['stall_backend'] / c['cycles'],
                           source=os.path.relpath(os.path.dirname(p), RES_ROOT))
                pts.append(row)
                si = stage_shares(p.replace('dpu_prof.json', 'dpu_prof_instructions.txt.gz'))
                sc = stage_shares(p.replace('dpu_prof.json', 'dpu_prof_cycles.txt.gz'))
                for g in STAGES:
                    ins, cyc = row['instructions_per_call'] * si[g], row['cycles_per_call'] * sc[g]
                    stg.append(dict(mode=mode, configuration=NAME[mode], offered=j['rate'], stage=g,
                                    instruction_share=si[g], cycle_share=sc[g], instructions_per_call=ins,
                                    cycles_per_call=cyc, ipc=ins / cyc if cyc else None))
    write(f'{raw}/stage_points.csv', pts, list(pts[0].keys()))
    write(f'{raw}/stage_by_stage.csv', stg, list(stg[0].keys()))
    return pts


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
    write(f'{raw}/grpc_points.csv', rows, cols)
    write(f'{raw}/grpc_dpu_cpu.csv', cpus, ['mode', 'run', 'offered', 'cpu', 'busy_share', 'user_cores', 'system_cores',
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
                         'axes.axisbelow': True, 'axes.unicode_minus': False})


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



def max_runs(rows, mode):
    """each sweep run's max throughput: its highest valid offered rate"""
    out = []
    for run in runs(rows, mode):
        v = sweep(rows, mode, run)
        if v:
            out.append((run, max(int(r['offered']) for r in v)))
    return out


def write_drawn(data, drawn):
    with open(data, 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(['panel', 'configuration', 'value', 'over', 'offered_calls_per_s', 'y'])
        w.writerows(drawn)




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


def fig_max(rows, out, data):
    """one DPU core: the max throughput (the highest valid offered rate of each sweep; the bar is their mean) of DPUMesh
    and of the worker that takes one completion per pass"""
    fig, ax = plt.subplots(figsize=(2.8, 2.6))
    drawn = []
    max_bars(ax, rows, ['W', 'WP'], ['DPUMesh', 'One completion\nper pass'], drawn, '')
    save(fig, out)
    write_drawn(data, drawn)


def plot(raw, out):
    style()
    fig_max(list(csv.DictReader(open(f'{raw}/grpc_points.csv'))), f'{out}/fig_wake_max', f'{raw}/fig_wake_max.csv')


if __name__ == '__main__':
    raw, fig = sys.argv[1:3]
    os.makedirs(raw, exist_ok=True)
    os.makedirs(fig, exist_ok=True)
    for arg in sys.argv[3:]:
        k, _, v = arg.partition('=')
        if k == 'grpc':
            print(len(export(v, raw)), 'gRPC points')
        elif k == 'prof':
            print(len(prof_export(v, raw)), 'profile points')
        elif k == 'stage':
            print(len(stage_export(v, raw)), 'stage points')
    plot(raw, fig)
