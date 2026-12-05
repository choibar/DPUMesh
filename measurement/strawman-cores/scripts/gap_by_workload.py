#!/usr/bin/env python3
"""gap_by_workload.py OUT_CSV: per point of four workloads, what the mesh's DPU CPUs did per request, for the two optimized
configurations (Optimized proxy = TCP, Optimized transport = DMA). Every value is read from the point's own records:
  OB          4 DPU cores (CPUs 0-3), W=4, open loop (k6)          results/strawman-aligned-pl-20261123-noc6/ob-perf
  DSB         4 DPU cores (CPUs 0-3), W=4, open loop (wrk2)        results/strawman-aligned-pl-dsb-20261123-noc6/dsb-perf
  microbench  1 DPU core (CPU 1), W=1, open loop (rpc-size, 4 conns) results/rpc1vf-load-s2-20261122-noc6 (TCP),
                                                                   results/rpc1vf-aligned-20261123-noc6 (DMA)
  closed loop 4 DPU cores (CPUs 0-3), W=4, h2load k per connection  results/capvf-20261122-noc6 (TCP),
                                                                   results/capvf-aligned-20261123-noc6 (DMA)
  (2026-11-23 aligned: the optimized configurations with the other strawman configurations' settings, the Optimized
  transport in the TCP strawman's network namespace; the microbench's and closed loop's TCP rows were not measured again:
  same application, namespace and path)
Columns: the load (offered req/s or calls/s; k for the closed loop), achieved per second, latency (p50; the closed loop's
h2load mean), failures, the mesh CPUs' busy / user / kernel (system + irq + softirq) cores from /proc/stat over the point's
CPU window, the DPU PF1 SF's packets and bytes per second (read in the proxy's network namespace; the TCP configurations'
path), the proxy worker threads' voluntary context switches per second ("sleeps"), the TCP configuration's connections
into the proxy (OB, DSB: redirected to the proxy, recorded per deployment; microbench: rpc-size's 4; closed loop: h2load's 60), and the per-request values derived from them."""
import csv, glob, json, os, re, sys

RES = os.path.expanduser('~/microservices-demo/mesh-bench/results')


def rnum(d):
    m = re.search(r'(\d+)$', d.rstrip('/'))
    return int(m.group(1)) if m else 0


def split_raw(a, b, cpus):
    """user / kernel / busy cores of the given CPUs between two cpu_raw snapshots ([user nice system idle iowait irq softirq steal])"""
    dt = b['up'] - a['up']
    u = k = busy = 0.0
    for c in cpus:
        x, y = a['cpu_raw'][str(c)], b['cpu_raw'][str(c)]
        d = [q - p for p, q in zip(x, y)]
        u += (d[0] + d[1]) / 100 / dt
        k += (d[2] + d[5] + d[6]) / 100 / dt
        tot = sum(d) or 1
        busy += (tot - d[3] - d[4]) / tot
    return busy, u, k


def conns_of(path):
    try:
        return json.load(open(path)).get('dpu_redirected_conns')
    except Exception:
        return None


def ob(rows):
    base = f'{RES}/strawman-aligned-pl-20261123-noc6/ob-perf'
    conns = conns_of(f'{base}/S2-l7/redirect.json')
    for cfg, side in (('S2-l7', 'tcp'), ('D2-l7', 'dma')):
        for d in sorted(glob.glob(f'{base}/{cfg}/rep1/r*'), key=rnum):
            s = json.load(open(f'{d}/summary.json'))
            j = json.load(open(f'{d}/dpu.json'))
            busy, u, k = split_raw(j['a'], j['b'], range(4))
            net = (s.get('net') or {}).get('dpu') or {}
            thr = s.get('dpu_proxy_threads') or {}
            rows.append(dict(workload='OB', side=side, config=cfg, mesh_cpus='0-3', load_unit='req/s', load=s['rate'],
                             achieved_per_s=s['rps'], latency_ms=s['p50_ms'], latency_kind='p50', failed=s.get('dropped', 0),
                             mesh_busy_cores=busy, mesh_user_cores=u, mesh_kernel_cores=k,
                             sf_pkts_per_s=sum((net.get('netdev_pkts') or {}).values()), sf_bytes_per_s='',
                             worker_sleeps_per_s=sum(v[1] for t, v in thr.items() if t.startswith('dmesh-shard')),
                             tcp_conns=conns, outstanding_per_conn='', source=d.replace(RES + '/', '')))


def dsb(rows):
    for side, cfg, base in (('tcp', 'S2-l7', f'{RES}/strawman-aligned-pl-dsb-20261123-noc6/dsb-perf'),
                            ('dma', 'D2-l7', f'{RES}/strawman-aligned-pl-dsb-20261123-noc6/dsb-perf')):
        conns = conns_of(f'{RES}/strawman-aligned-pl-dsb-20261123-noc6/dsb-perf/S2-l7/redirect.json')
        for d in sorted(glob.glob(f'{base}/{cfg}/rep1/r*'), key=rnum):
            s = json.load(open(f'{d}/summary.json'))
            sp = s['dpu_cpu_split'][:4]
            rows.append(dict(workload='DSB', side=side, config=cfg, mesh_cpus='0-3', load_unit='req/s', load=s['rate'],
                             achieved_per_s=s['rps'], latency_ms=s['p50_ms'], latency_kind='p50', failed=s.get('dropped', 0),
                             mesh_busy_cores=sum(s['dpu_cpu'][:4]), mesh_user_cores=sum(x['user'] for x in sp),
                             mesh_kernel_cores=sum(x['system'] + x['irq'] + x['softirq'] for x in sp),
                             sf_pkts_per_s=s.get('dpu_sf_pkts_per_s', ''), sf_bytes_per_s=s.get('dpu_sf_bytes_per_s', ''),
                             worker_sleeps_per_s=s.get('dpu_worker_sleeps_per_s', ''), tcp_conns=conns, outstanding_per_conn='',
                             source=d.replace(RES + '/', '')))


def micro(rows):
    for side, cfg, base in (('tcp', 'S2-l7', f'{RES}/rpc1vf-load-s2-20261122-noc6/rep1'),
                            ('dma', 'D3-l7', f'{RES}/rpc1vf-aligned-20261123-noc6/rep1')):
        for d in sorted(glob.glob(f'{base}/{cfg}/r*'), key=rnum):
            try:
                s = json.load(open(f'{d}/summary.json'))
            except Exception:
                continue
            w = s.get('dpu') or {}
            c1 = (w.get('per_cpu') or {}).get('1') or {}
            res = s.get('result') or {}
            ok = s.get('errors', 1) == 0 and s['achieved'] >= 0.9 * s['rate'] and s['p99_ms'] < 1000
            rows.append(dict(workload='microbench', side=side, config=cfg, mesh_cpus='1', load_unit='calls/s', load=s['rate'],
                             achieved_per_s=s['achieved'], latency_ms=s['p50_ms'], latency_kind='p50',
                             failed=(s.get('errors', 0) if ok else f"{s.get('errors', 0)} (invalid: errors, <90% done or p99 >= 1 s)"),
                             mesh_busy_cores=c1.get('busy', ''), mesh_user_cores=c1.get('user', ''),
                             mesh_kernel_cores=(c1.get('system', 0) + c1.get('irq', 0) + c1.get('softirq', 0)) if c1 else '',
                             sf_pkts_per_s=w.get('sf_pkts_per_s', ''), sf_bytes_per_s=w.get('sf_bytes_per_s', ''),
                             worker_sleeps_per_s=w.get('worker_sleeps_per_s', ''), tcp_conns=4, outstanding_per_conn='',
                             source=d.replace(RES + '/', '')))


def closed(rows):
    for side, cfg, base in (('tcp', 'S2-l7', f'{RES}/capvf-20261122-noc6/rep1'), ('dma', 'D3-l7', f'{RES}/capvf-aligned-20261123-noc6/rep1')):
        for d in sorted(glob.glob(f'{base}/{cfg}/k*'), key=rnum):
            s = json.load(open(f'{d}/summary.json'))
            sp = [s['dpu_split'][str(c)] for c in range(4)]
            rows.append(dict(workload='closed loop', side=side, config=cfg, mesh_cpus='0-3', load_unit='k', load=s['k'],
                             achieved_per_s=s['rps'], latency_ms=s['req_mean_ms'], latency_kind='mean', failed=s.get('failed', 0),
                             mesh_busy_cores=sum(x['busy'] for x in sp), mesh_user_cores=sum(x['user'] for x in sp),
                             mesh_kernel_cores=sum(x['system'] + x['irq'] + x['softirq'] for x in sp),
                             sf_pkts_per_s=s.get('dpu_sf_pkts_per_s', ''), sf_bytes_per_s='',
                             worker_sleeps_per_s=s.get('dpu_worker_sleeps_per_s', ''), tcp_conns=s.get('conns'),
                             outstanding_per_conn=s['k'], source=d.replace(RES + '/', '')))


def main():
    rows = []
    for f in (ob, dsb, micro, closed):
        f(rows)
    for r in rows:
        a = r['achieved_per_s'] or 0
        per = lambda k: (float(r[k]) / a * 1e6) if a and r[k] not in ('', None) else ''
        r['busy_us_per_req'] = per('mesh_busy_cores')
        r['kernel_us_per_req'] = per('mesh_kernel_cores')
        r['user_us_per_req'] = per('mesh_user_cores')
        r['pkts_per_req'] = float(r['sf_pkts_per_s']) / a if a and r['sf_pkts_per_s'] not in ('', None) else ''
        r['sleeps_per_req'] = float(r['worker_sleeps_per_s']) / a if a and r['worker_sleeps_per_s'] not in ('', None) else ''
        r['kernel_us_per_pkt'] = (float(r['mesh_kernel_cores']) / float(r['sf_pkts_per_s']) * 1e6
                                  if r['side'] == 'tcp' and r['sf_pkts_per_s'] not in ('', None, 0) and float(r['sf_pkts_per_s']) > 0 else '')
    with open(sys.argv[1], 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print('wrote', sys.argv[1], len(rows))


if __name__ == '__main__':
    main()
