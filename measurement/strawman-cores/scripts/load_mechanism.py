#!/usr/bin/env python3
"""load_mechanism.py OUT_CSV SPLIT_CSV POINT_DIR... : per request, what the DPU's 4 mesh cores do as the load rises (OB, W=4).

For every point (run_dpucp.py; the CPU window has no profiler) it takes from the point's summary.json
  - the achieved req/s, p50/p99, drops,
  - the DPU's busy cores on CPUs 0..DPU_NCPU-1 (dpu_cpu), and user / system / softirq of the whole DPU (net.dpu),
  - the proxy worker threads' voluntary context switches per second (dpu_proxy_threads: a worker that found no work and
    went to sleep, then was woken again; "sleeps"),
  - the packets per second on the DPU's PF1 SF netdev (net.dpu.netdev_pkts: rx + tx; the TCP configurations' path)
and from SPLIT_CSV (dpu_split.py on the same points: perf over a later window of the same load) the DPU cores per category.
Writes one row per point with every value per second and per request (core-us per request = cores / req/s * 1e6)."""
import csv, json, os, sys

NCPU = int(os.environ.get('DPU_NCPU', '4'))
CATS = ['k_net', 'k_sched', 'k_syscall', 'k_mem', 'k_other', 'p_parsing', 'p_policy', 'p_telemetry', 'p_mtls', 'p_transport', 'p_runtime',
        'p_unknown', 'other_procs']


def main():
    out, split_csv, dirs = sys.argv[1], sys.argv[2], sys.argv[3:]
    split = {}
    if os.path.exists(split_csv):
        for r in csv.DictReader(open(split_csv)):
            split[os.path.realpath(r['dir'])] = r
    rows = []
    for d in dirs:
        s = json.load(open(os.path.join(d, 'summary.json')))
        rps = s.get('rps') or 0
        if not rps:
            continue
        thr = s.get('dpu_proxy_threads') or {}
        workers = {k: v for k, v in thr.items() if k.startswith('dmesh-shard')}
        net = (s.get('net') or {}).get('dpu') or {}
        pk = sum((net.get('netdev_pkts') or {}).values())
        mesh = sum((s.get('dpu_cpu') or [])[:NCPU])
        r = dict(dir=d, cfg=s['cfg'], rate=s['rate'], achieved_rps=rps, p50_ms=s['p50_ms'], p99_ms=s['p99_ms'],
                 dropped=s.get('dropped', 0), dpu_mesh_cores=mesh, dpu_user_cores=net.get('user'), dpu_system_cores=net.get('system'),
                 dpu_softirq_cores=net.get('softirq'), workers=len(workers),
                 worker_cores=sum(v[0] for v in workers.values()), worker_sleeps_per_s=sum(v[1] for v in workers.values()),
                 sf_pkts_per_s=pk, dpu_ctxsw_per_s=net.get('ctxsw'), dpu_intr_per_s=net.get('intr'))
        r['mesh_core_us_per_req'] = mesh / rps * 1e6
        r['worker_sleeps_per_req'] = r['worker_sleeps_per_s'] / rps
        r['sf_pkts_per_req'] = pk / rps
        sp = split.get(os.path.realpath(d))
        for c in CATS:
            r[f'{c}_cores'] = float(sp[c]) if sp and sp.get(c) not in (None, '') else ''
            r[f'{c}_us_per_req'] = r[f'{c}_cores'] / rps * 1e6 if r[f'{c}_cores'] != '' else ''
        r['perf_achieved_rps'] = sp['achieved_rps'] if sp else ''
        rows.append(r)
    with open(out, 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print('wrote', out, len(rows))


if __name__ == '__main__':
    main()
