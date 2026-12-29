#!/usr/bin/env python3
"""rtt_export.py RESULTS_DIR RAW_DIR FIG_DIR (tcprtt-20261208): the RTT points of chain-rtt.sh (run_rpc1_rtt.py summaries,
one per configuration and message size) to RAW_DIR/rtt_points.csv, and the figure fig_rtt_size (p50 and p99 by size)."""
import csv, json, os, sys

CFG = {'S2-l7': ('tcp', 'Strawman: optimized proxy (TCP/IP)', '#7a5bc4'),
       'D3-l7': ('dma', 'DPUMesh: optimized transport (DMA)', '#c2399a')}
COLS = ['config', 'cfg', 'size_bytes', 'calls', 'calls_per_s', 'p50_us', 'p90_us', 'p99_us', 'errors', 'warm_s', 'measured_s',
        'host_cores', 'server_pod_cores', 'client_pod_cores', 'dpu_cpu1_busy', 'dpu_cpu1_user', 'dpu_cpu1_kernel',
        'dpu_cpu0_busy', 'dpu_proxy_cores', 'dpu_sf_pkts_per_call']


def rows(res):
    out = []
    for cfg, (key, _, _) in CFG.items():
        d0 = f'{res}/{cfg}'
        if not os.path.isdir(d0):
            continue
        meta = json.load(open(f'{d0}/meta.json'))
        for name in sorted(os.listdir(d0), key=lambda n: int(n[1:]) if n[1:].isdigit() else 0):
            f = f'{d0}/{name}/summary.json'
            if not (name.startswith('r') and os.path.exists(f)):
                continue
            s = json.load(open(f))
            r = s['result']
            calls = r.get('calls')
            sf = s.get('dpu_sf_pkts_per_s')
            out.append({'config': key, 'cfg': cfg, 'size_bytes': s['rate'], 'calls': calls, 'calls_per_s': r['rps'],
                        'p50_us': r['p50_us'], 'p90_us': r['p90_us'], 'p99_us': r['p99_us'], 'errors': r['errors'],
                        'warm_s': meta['warm'], 'measured_s': meta['dur'], 'host_cores': s.get('host'),
                        'server_pod_cores': s.get('server_cores'), 'client_pod_cores': s.get('client_cores'),
                        'dpu_cpu1_busy': s.get('worker_cpu_busy'), 'dpu_cpu1_user': s.get('worker_cpu_user'),
                        'dpu_cpu1_kernel': s.get('worker_cpu_kernel'), 'dpu_cpu0_busy': s.get('cpu0_busy'),
                        'dpu_proxy_cores': s.get('dpu_proxy'),
                        'dpu_sf_pkts_per_call': (sf / r['rps']) if (sf is not None and key == 'tcp' and r['rps']) else None})
    return out


def label(b):
    return f'{b // 1024} KiB' if b >= 1024 else f'{b} B'


def plot(pts, fig_dir, raw_dir):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    from matplotlib import font_manager as fm
    for f in ('NotoSans-Regular.ttf', 'NotoSans-Bold.ttf'):
        p = f'/usr/share/fonts/truetype/noto/{f}'
        if os.path.exists(p):
            fm.fontManager.addfont(p)
    plt.rcParams.update({'font.family': 'Noto Sans', 'font.size': 8.5, 'axes.spines.top': False, 'axes.spines.right': False,
                         'axes.edgecolor': '#52514e', 'axes.labelcolor': '#0b0b0b', 'xtick.color': '#52514e',
                         'ytick.color': '#52514e', 'axes.grid': True, 'grid.color': '#e4e3df', 'grid.linewidth': 0.6,
                         'axes.axisbelow': True})
    sizes = sorted({p['size_bytes'] for p in pts})
    fig, axes = plt.subplots(1, 2, figsize=(7.2, 2.7))
    fig_rows = []
    for ax, col, title in zip(axes, ('p50_us', 'p99_us'), ('(a) Median RTT', '(b) 99th-percentile RTT')):
        top = 0
        for cfg, (key, name, color) in CFG.items():
            c = sorted((p['size_bytes'], p[col] / 1000) for p in pts if p['cfg'] == cfg and not p['errors'])
            if not c:
                continue
            ax.plot([x for x, _ in c], [y for _, y in c], color=color, lw=1.6, marker='o', ms=2.8, label=name)
            top = max(top, max(y for _, y in c))
            fig_rows += [{'panel': col, 'config': key, 'size_bytes': x, 'rtt_ms': y} for x, y in c]
        ax.set_xscale('log', base=2)
        ax.set_xticks(sizes[::2])
        ax.set_xticklabels([label(s) for s in sizes[::2]], rotation=35, ha='right')
        ax.minorticks_off()
        ax.set_ylim(0, top * 1.08 if top else 1)
        ax.set_xlabel('Request and response size')
        ax.set_ylabel('RTT (ms)')
        ax.set_title(title, fontsize=9, loc='left')
    axes[0].legend(frameon=False, fontsize=7.5, loc='upper left')
    fig.tight_layout()
    for ext in ('png', 'pdf'):
        fig.savefig(f'{fig_dir}/fig_rtt_size.{ext}', dpi=200)
    with open(f'{raw_dir}/fig_rtt_size.csv', 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=['panel', 'config', 'size_bytes', 'rtt_ms'])
        w.writeheader()
        w.writerows(fig_rows)


def main():
    res, raw_dir, fig_dir = sys.argv[1:4]
    os.makedirs(raw_dir, exist_ok=True)
    os.makedirs(fig_dir, exist_ok=True)
    pts = rows(res)
    with open(f'{raw_dir}/rtt_points.csv', 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=COLS)
        w.writeheader()
        w.writerows(pts)
    for p in pts:
        print(f"{p['config']:4s} {p['size_bytes']:7d} B  p50 {p['p50_us']:9.1f}  p99 {p['p99_us']:9.1f} us  calls {p['calls']}  err {p['errors']}")
    plot(pts, fig_dir, raw_dir)


if __name__ == '__main__':
    main()
