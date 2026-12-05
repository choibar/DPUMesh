#!/usr/bin/env python3
"""asis_wake_trend.py OUT.csv: section 3.2 (why DMA raises Linkerd as is per-node's maximum but not per-pod's), OB.

For every curve point of the four Linkerd as is configurations (raw/dpu4/points.csv, run 'final': stock_linkerd,
stock_linkerd_dma, stock_linkerd_pod, stock_linkerd_pod_dma) it reads the point's dpu.json / summary.json and writes:
  dpu_us_per_req       DPU CPUs 0-3 busy (points.csv dpu_busy_mesh_cpus) / achieved req/s, core-us per request
  sleeps_per_req       voluntary context switches of every thread of the proxy processes (dpu.json thr, b - a over the
                       window) / achieved req/s: how often the proxies' threads went to sleep and were woken
  proxy_threads        threads counted
  sf_pkts_per_req      packets on the DPU's PF1 SF (summary.json net.dpu.netdev_pkts, the TCP path) / achieved req/s
  flows, workers       from the configuration's evidence.json: DMA client + backend flows and the proxies' DMA workers
                       (per-node W=4; per-pod one per proxy, 25); TCP: connections the DPU redirected to the proxies
Values are as measured (no rounding). DSB is not included: its sampler counts only DPUMesh's dmesh-shard threads, not
Linkerd's runtime threads."""
import csv, json, os, sys

HERE = os.path.dirname(os.path.abspath(__file__))
RAW = os.path.join(HERE, '..', 'raw', 'dpu4')
MB = '/home/jukebox/microservices-demo/mesh-bench/'
CFGS = ('stock_linkerd', 'stock_linkerd_dma', 'stock_linkerd_pod', 'stock_linkerd_pod_dma')
WORKERS = {'stock_linkerd': '', 'stock_linkerd_dma': 4, 'stock_linkerd_pod': '', 'stock_linkerd_pod_dma': 25}


def evidence_flows(cfg_dir, cfg):
    e = json.load(open(os.path.join(cfg_dir, 'evidence.json')))
    ev = e.get('evidence', e)
    if cfg.endswith('_dma'):
        c = ev.get("DMA client flows served by the proxies (the pods' connections)")
        b = ev.get("DMA backend flows (the proxies' connections to the servers)")
        return f'{c} client + {b} backend DMA flows'
    return f"{ev.get('strawman VF: the DPU redirects the connections to the proxy', '')} redirected (TCP)"


def main():
    out = sys.argv[1]
    rows = []
    for r in csv.DictReader(open(os.path.join(RAW, 'points.csv'))):
        if r['workload'] != 'ob' or r['run'] != 'final' or r['config'] not in CFGS or not r['rate'].isdigit():
            continue
        src = r['source']
        d = MB + src[src.index('results/'):]
        j = json.load(open(f'{d}/dpu.json'))
        s = json.load(open(f'{d}/summary.json'))
        rps = s['rps']
        dt = j['b']['up'] - j['a']['up']
        vcs = sum(j['b']['thr'][t][2] - j['a']['thr'][t][2] for t in j['b']['thr'] if t in j['a']['thr'])
        net = (s.get('net') or {}).get('dpu') or {}
        pkts = sum((net.get('netdev_pkts') or {}).values())
        cfg_dir = os.path.dirname(os.path.dirname(d))
        rows.append(dict(config=r['config'], rate=r['rate'], achieved_rps=rps, p50_ms=r['p50_ms'], p99_ms=r['p99_ms'],
                         dropped=r['dropped'], dpu_cores=r['dpu_busy_mesh_cpus'],
                         dpu_us_per_req=float(r['dpu_busy_mesh_cpus']) * 1e6 / rps, sleeps_per_req=vcs / dt / rps,
                         proxy_threads=len(j['b']['thr']), sf_pkts_per_req=pkts / rps,
                         flows=evidence_flows(cfg_dir, r['config']), dma_workers=WORKERS[r['config']],
                         source=d.replace(MB, '')))
    rows.sort(key=lambda x: (CFGS.index(x['config']), int(x['rate'])))
    with open(out, 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print('wrote', out, len(rows))


if __name__ == '__main__':
    main()
