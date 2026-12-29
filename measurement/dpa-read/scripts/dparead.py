#!/usr/bin/env python3
"""dparead.py RAW_DIR FIG_DIR [dma=DIR] [cursor=DIR]: how often the DPA reads host memory, and what that costs it
(the paper, section 4.2.2, "Rare reads"). One DPU core, the DMA benchmark pair (apps/dma_bench): one dpumesh_dpu process
on DPU CPU 1 (echo, DMESH_DPA_MUX=64, DMESH_DPA_MUX_STATS=1, DMESH_BUSY_POLL=0), one dpumesh_host process with N
connections (N = 1, 4, 16, 32), 64 B messages, BENCH_WINDOW 64 B (one in flight per connection) or 4096 B (64), 20 s,
three repeats.
  T  DPUMesh: the tail table (host -> DPU) and the cached host cursor (DPU -> host)
  E  per-ring tail reads (DMESH_MUX_TAILS=each): a pass reads each open ring's own producer_tail
  C  cursor read every batch (DMESH_EC_CURSOR=each): the reverse DPA thread reads the host cursor before every batch
DMA_DIR (experiment 1, T and E): mesh-bench/results/dparead-dma-20261206 -> RAW_DIR/dma_runs.csv.
CURSOR_DIR (experiment 3, T and C): mesh-bench/results/dparead-cursor-20261206 -> RAW_DIR/cursor_runs.csv.
Then draws fig_dparead_pass from RAW_DIR (its drawn values go to RAW_DIR/fig_dparead_pass.csv); with no dma= or cursor=
it draws from RAW_DIR only."""
import csv, glob, os, re, sys

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib import font_manager as fm

RES_ROOT = os.path.expanduser('~/microservices-demo/mesh-bench/results')
NAME = {'T': 'Tail table (DPUMesh)', 'E': 'Per-ring tail reads', 'C': 'Cursor read every batch'}
# DPUMesh keeps the measurement/ magenta; the variant without the table its own hue
COL = {'T': '#c2399a', 'E': '#2a9d8f'}


def write(path, rows, cols):
    with open(path, 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for r in rows:
            w.writerow({k: ('' if r.get(k) is None else r.get(k)) for k in cols})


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


# ---------------------------------------------------------------- experiment 1: the DMA benchmark pair
STAT_KEYS = ('user', 'nice', 'system', 'idle', 'iowait', 'irq', 'softirq', 'steal')


def stat_busy(path, cpus):
    """busy cores over a /proc/stat sample file ('T <time>' then the cpu lines, once a second), between its 4th and its
    3rd-last sample (the run's steady part); cpus: names such as 'cpu1', or 'cpu' for the whole machine"""
    if not os.path.exists(path):
        return {}
    samples, cur = [], None
    for line in open(path):
        f = line.split()
        if not f:
            continue
        if f[0] == 'T':
            cur = {'t': float(f[1])}
            samples.append(cur)
        elif cur is not None and f[0].startswith('cpu'):
            cur[f[0]] = [int(x) for x in f[1:9]]
    if len(samples) < 8:
        return {}
    a, b = samples[3], samples[-3]
    dt = b['t'] - a['t']
    out = {}
    for c in cpus:
        if c not in a or c not in b:
            continue
        d = [y - x for x, y in zip(a[c], b[c])]
        tot = sum(d)
        busy = tot - d[3] - d[4]
        n = 1 if c != 'cpu' else len([k for k in a if re.fullmatch(r'cpu\d+', k)])
        out[c] = busy / tot * n if tot else None
    out['window_s'] = dt
    return out


def dma_export(src, raw, fname='dma_runs.csv'):
    rows = []
    for host in sorted(glob.glob(f'{src}/*-n*-w*-r*.host.log')):
        tag = os.path.basename(host)[:-len('.host.log')]
        m = re.fullmatch(r'([TEC])-n(\d+)-w(\d+)-r(\d+)', tag)
        if not m:
            continue
        v, n, win, rep = m.group(1), int(m.group(2)), int(m.group(3)), int(m.group(4))
        r = dict(variant=v, configuration=NAME[v], connections=n, window_bytes=win, in_flight_per_connection=win // 64,
                 repeat=rep, source=os.path.relpath(f'{src}/{tag}', RES_ROOT))
        h = re.search(r'HOST_BENCH_DONE (.*)', open(host).read())
        if h:
            kv = dict(x.split('=', 1) for x in h.group(1).split())
            r.update(duration_s=kv.get('wall_sec'), host_msgs_per_s=kv.get('rx_msg_per_sec'), failed=kv.get('failed'),
                     rtt_avg_us=kv.get('rtt_avg_us'), rtt_p50_us=kv.get('rtt_p50_us'), rtt_p99_us=kv.get('rtt_p99_us'),
                     rtt_max_us=kv.get('rtt_max_us'))
        dl = f'{src}/{tag}.dpu.log'
        if os.path.exists(dl):
            txt = open(dl, errors='ignore').read()
            tot = [float(x) for x in re.findall(rf'TOTAL\({n} conns\): elapsed: [0-9.]+, recv: ([0-9]+) DMA/s', txt)]
            tot = [x for x in tot if x > 0][2:-2]
            r['dpu_recv_per_s'] = sum(tot) / len(tot) if tot else None
            mux = []
            for line in re.findall(rf'DPA mux thread \d+: session \S+ rings={n} .*', txt):
                mux.append({k: float(x) for k, x in re.findall(r'([a-z_/]+)=([0-9.]+)', line)})
            mux = mux[1:-1] if len(mux) > 3 else mux
            if mux:
                for k, col in (('passes/s', 'mux_passes_per_s'), ('tail_reads/s', 'mux_tail_reads_per_s'),
                               ('reads/pass', 'mux_reads_per_pass'), ('visits/pass', 'mux_visits_per_pass'),
                               ('copies/s', 'mux_copies_per_s'), ('credit_waits/s', 'mux_credit_waits_per_s')):
                    r[col] = sum(x.get(k, 0) for x in mux) / len(mux)
                r['mux_pass_us'] = 1e6 / r['mux_passes_per_s'] if r['mux_passes_per_s'] else None
                r['mux_samples'] = len(mux)
            # the reverse DPA thread at each flow's end: its batches, and the thread's host cursor reads so far
            ec = re.findall(r'flow \d+: (\d+) batches \(\d+ bytes\) through the reverse DPA thread, \d+ completed; '
                            r'the thread read host cursors (\d+) times so far', txt)
            if ec:
                r['rev_batches'] = sum(int(b) for b, _ in ec)
                r['rev_cursor_reads'] = max(int(c) for _, c in ec)
                r['rev_cursor_reads_per_batch'] = r['rev_cursor_reads'] / r['rev_batches'] if r['rev_batches'] else None
        ds = stat_busy(f'{src}/{tag}.dpu.stat', ('cpu0', 'cpu1'))
        hs = stat_busy(f'{src}/{tag}.host.stat', ('cpu',))
        r.update(dpu_cpu1_busy=ds.get('cpu1'), dpu_cpu0_busy=ds.get('cpu0'), jet2_busy_cores=hs.get('cpu'),
                 stat_window_s=ds.get('window_s'))
        rows.append(r)
    cols = ['variant', 'configuration', 'connections', 'window_bytes', 'in_flight_per_connection', 'repeat', 'duration_s',
            'host_msgs_per_s', 'failed', 'rtt_avg_us', 'rtt_p50_us', 'rtt_p99_us', 'rtt_max_us', 'dpu_recv_per_s',
            'mux_passes_per_s', 'mux_pass_us', 'mux_tail_reads_per_s', 'mux_reads_per_pass', 'mux_visits_per_pass',
            'mux_copies_per_s', 'mux_credit_waits_per_s', 'mux_samples', 'rev_batches', 'rev_cursor_reads',
            'rev_cursor_reads_per_batch', 'dpu_cpu1_busy', 'dpu_cpu0_busy',
            'jet2_busy_cores', 'stat_window_s', 'source']
    write(f'{raw}/{fname}', rows, cols)
    return rows


def dma_mean(rows, v, win, col):
    """per connection count, the mean of col over the repeats"""
    by = {}
    for r in rows:
        if r['variant'] == v and int(r['window_bytes']) == win and num(r.get(col)) is not None:
            by.setdefault(int(r['connections']), []).append(num(r[col]))
    return [(n, sum(x) / len(x), len(x)) for n, x in sorted(by.items())]


def fig_pass(rows, out, data):
    """experiment 1: the pod mux DPA thread's time per pass (1 s / passes per second) against the rings of one session,
    one message in flight per connection (a pass then mostly searches for new tails), tail table against per-ring reads"""
    fig, ax = plt.subplots(figsize=(3.6, 2.6))
    drawn = []
    for v in ('T', 'E'):
        c = dma_mean(rows, v, 64, 'mux_pass_us')
        ax.plot([n for n, _, _ in c], [y for _, y, _ in c], color=COL[v], lw=1.6, marker='o', ms=3.5, label=NAME[v])
        drawn += [[NAME[v], 'DPA time per pass (us), 1 in flight', f'mean of {k} repeats', n, y] for n, y, k in c]
    ax.set_xlabel('connections (rings of one session)')
    ax.set_xlim(0, 34)
    ax.set_xticks([1, 4, 8, 16, 24, 32])
    ax.set_ylim(bottom=0)
    ax.set_ylabel('DPA time per pass (µs)')
    ax.legend(frameon=False, loc='upper left')
    save(fig, out)
    with open(data, 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(['configuration', 'value', 'over', 'connections', 'y'])
        w.writerows(drawn)


def plot(raw, out):
    style()
    rows = list(csv.DictReader(open(f'{raw}/dma_runs.csv')))
    fig_pass(rows, f'{out}/fig_dparead_pass', f'{raw}/fig_dparead_pass.csv')


if __name__ == '__main__':
    raw, fig = sys.argv[1:3]
    os.makedirs(raw, exist_ok=True)
    os.makedirs(fig, exist_ok=True)
    for arg in sys.argv[3:]:
        k, _, v = arg.partition('=')
        v = v if os.path.isabs(v) else os.path.join(RES_ROOT, v)
        if k == 'dma':
            print(len(dma_export(v, raw)), 'DMA runs')
        elif k == 'cursor':
            print(len(dma_export(v, raw, 'cursor_runs.csv')), 'cursor runs')
    plot(raw, fig)
