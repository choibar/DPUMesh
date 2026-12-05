#!/usr/bin/env python3
"""tables_2n.py RES RAW: the report's tables of a two-node set from its campaign (RES) and its export (RAW, export_2n.py).
  lowload   p50 (ms) one request at a time (latency1: the mean over every deployment of the configuration: part 1, the
            load curve and the knee repetitions), at 100, 250 and 500 req/s (part 1)
  rate500   host CPU of both servers and of each at 500 req/s
  curve     each load curve: the highest clean load, its p50 / p99 and host per server; the curve's end (DSB: the highest
            load whose p99 is below 1 s, the ends of panels (b) and (c), jet2's idle cores at the last two loads)
Prints Markdown tables."""
import csv, glob, json, os, sys

RES, RAW = sys.argv[1].rstrip('/'), sys.argv[2]
LOW = [('no mesh', 'N0-nosidecar'), ('Cilium L4', 'C0-base'), ('Linkerd L4', 'L1-opaque'), ('Istio ambient L4', 'A1-l4'),
       ('Istio sidecar L4', 'I1-l4'), ('Cilium L7', 'C2-l7'), ('Linkerd L7', 'L2-l7'), ('Istio ambient L7', 'A2-l7'),
       ('Istio sidecar L7', 'I2-l7')]
load = list(csv.DictReader(open(f'{RAW}/load_curve.csv')))


def lat1(cfg):
    v = []
    for f in glob.glob(f'{RES}/**/{cfg}/latency1/*.json', recursive=True):
        if any(f'/{x}/' in f for x in ('pilot', 'layout', 'check')):
            continue
        if os.path.basename(f) in ('k6.json', 'wrk2.json'):
            # ambient: the deployments at the waypoint of the lowest loads only (1 x 2 on the frontend server); a larger
            # waypoint spread over both servers adds node crossings to a single request (8.3 -> 9.2 ms in OB)
            m = os.path.join(os.path.dirname(f), 'meta.json')
            if cfg.startswith('A2') and os.path.exists(m) and json.load(open(m)).get('waypoint') != '1x2':
                continue
            v.append(json.load(open(f))['dur']['p(50)'])
    return (sum(v) / len(v), len(v)) if v else (None, 0)


def at(cfg, rate):
    return next((r for r in load if r['config'] == cfg and int(r['rate_rps']) == rate), None)


print('| config | one request at a time | 100 req/s | 250 req/s | 500 req/s |\n|---|---|---|---|---|')
for name, cfg in LOW:
    l1, n = lat1(cfg)
    cells = [f'{l1:.2f} ({n})' if l1 is not None else '-']
    for r in (100, 250, 500):
        x = at(cfg, r)
        if not x and cfg in ('C0-base', 'L1-opaque', 'A1-l4', 'I1-l4'):
            pts = [json.load(open(s)) for s in glob.glob(f'{RES}/part1/{cfg}/rep1/r{r}/summary.json') +
                   glob.glob(f'{RES}/part1/amb-*/{cfg}/rep1/r{r}/summary.json')]
            cells.append(f"{pts[0]['p50_ms']:.2f}" if pts else '-')
        else:
            cells.append(f"{float(x['p50_ms']):.2f}" if x else '-')
    print(f'| {name} | ' + ' | '.join(cells) + ' |')

print('\n| config | host both | jet2 | jet1 | p50 ms |\n|---|---|---|---|---|')
for cfg in ('N0-nosidecar', 'L2-l7', 'L2all-all', 'I2-l7', 'I2all-all', 'A2-l7', 'A2all-all', 'C2-l7', 'C2all-all'):
    x = at(cfg, 500)
    if x:
        print(f"| {cfg} | {float(x['host_cores']):.2f} | {float(x['host_cores_jet2']):.2f} | {float(x['host_cores_jet1']):.2f} | {float(x['p50_ms']):.2f} |")

CURVES = ('N0-nosidecar', 'L2-l7', 'I2-l7', 'A2-l7', 'C2-l7', 'L2all-all', 'I2all-all', 'A2all-all', 'C2all-all')
if 'hotelReservation' in open(f'{RAW}/plot_settings.csv').read():
    # DSB (as measurement/dsb-patch): wrk2 keeps its connections, so a point never drops requests, and 1-15 of a point's
    # requests can fail on a socket error; a curve is read at the highest load whose p99 is below 1 s. (b) ends at the
    # first load whose p50 reaches 500 ms, (c) at the first whose p99 reaches 1 s, or before a load where 5% or more failed
    print('\n| config | highest load with p99 < 1 s | p50 / p99 there (ms) | host jet2 / jet1 there | (b) end: load (succeeded, p50 ms) '
          '| (c) end: load (succeeded, p99 ms) | jet2 idle, last two loads | runs at the knee |\n|---|---|---|---|---|---|---|---|')
    for cfg in CURVES:
        rs = sorted((r for r in load if r['config'] == cfg), key=lambda r: int(r['rate_rps']))
        fail = next((i for i, r in enumerate(rs) if r['status'] == 'failed'), len(rs))
        rs = rs[:fail]
        b = next((r for r in rs if float(r['p50_ms']) >= 500), rs[-1])
        c = next((r for r in rs if float(r['p99_ms']) >= 1000), rs[-1])
        top = [r for r in rs if int(r['rate_rps']) < int(c['rate_rps']) and float(r['p99_ms']) < 1000][-1]
        knee = [int(r['runs']) for r in rs if 200 <= float(r['p99_ms']) < 1000 and int(r['rate_rps']) > 1000]
        print(f"| {cfg} | {int(top['rate_rps']):,} | {float(top['p50_ms']):.0f} / {float(top['p99_ms']):.0f} | "
              f"{float(top['host_cores_jet2']):.2f} / {float(top['host_cores_jet1']):.2f} | "
              f"{int(b['rate_rps']):,} ({float(b['achieved_rps']):,.0f}, {float(b['p50_ms']):,.0f}) | "
              f"{int(c['rate_rps']):,} ({float(c['achieved_rps']):,.0f}, {float(c['p99_ms']):,.0f}) | "
              f"{float(rs[-2]['idle_cores_jet2']):.2f}, {float(rs[-1]['idle_cores_jet2']):.2f} | "
              f"{min(knee) if knee else '-'}{'' if not knee or min(knee) == max(knee) else f'-{max(knee)}'} |")
    sys.exit(0)
print('\n| config | highest clean (req/s) | p50 / p99 there (ms) | host jet2 / jet1 there | idle jet2 there | curve end: load (succeeded req/s, p99 ms) | runs at the knee |\n|---|---|---|---|---|---|---|')
for cfg in CURVES:
    rs = sorted((r for r in load if r['config'] == cfg), key=lambda r: int(r['rate_rps']))
    if not rs:
        continue
    clean = [r for r in rs if r['status'] == 'clean']
    c = clean[-1] if clean else None
    end = next((r for r in rs if float(r['p99_ms']) >= 1000), rs[-1])
    runs = max(int(r['runs']) for r in rs)
    print(f"| {cfg} | {int(c['rate_rps']):,} | {float(c['p50_ms']):.0f} / {float(c['p99_ms']):.0f} | {float(c['host_cores_jet2']):.2f} / "
          f"{float(c['host_cores_jet1']):.2f} | {float(c['idle_cores_jet2']):.2f} | {int(end['rate_rps']):,} ({float(end['achieved_rps']):,.0f}, "
          f"{float(end['p99_ms']):,.0f}) | {runs} |" if c else f'| {cfg} | - |')
