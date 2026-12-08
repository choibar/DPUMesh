#!/usr/bin/env python3
"""Summarize OB Linkerd sweep and per-Pod CPU / Prometheus histogram deltas."""
import csv
import json
import math
from pathlib import Path
import sys

from prometheus_client.parser import text_string_to_metric_families


def samples(text):
    return {(s.name, tuple(sorted(s.labels.items()))): s.value
            for family in text_string_to_metric_families(text) for s in family.samples}


def quantile(buckets, q):
    total = buckets.get(float('inf'), 0)
    if not total: return None
    rank, last_bound, last_count = q * total, 0, 0
    for bound, count in sorted(buckets.items()):
        if count >= rank:
            if math.isinf(bound): return last_bound
            return last_bound + (bound - last_bound) * (rank - last_count) / max(count - last_count, 1)
        last_bound, last_count = bound, count


def metric_delta(before, after, elapsed):
    a, b = samples(before), samples(after)
    result = {}
    for (name, labels_tuple), val in b.items():
        labels = dict(labels_tuple)
        if labels.get('target_port') == '4191' or labels.get('srv_port') == '4191': continue
        direction = labels.get('direction')
        if direction not in ('inbound', 'outbound'): continue
        if name not in ('request_total', 'response_total', 'response_latency_ms_count',
                        'response_latency_ms_sum', 'response_latency_ms_bucket'): continue
        target = 'all' if direction == 'inbound' else labels.get('authority', labels.get('target_addr', 'all'))
        key = direction + ':' + target
        r = result.setdefault(key, dict(requests=0, responses=0, latency_count=0, latency_sum_ms=0,
                                        buckets={}, errors=0, tls_requests=0))
        delta = val - a.get((name, labels_tuple), 0)
        if delta < 0: raise ValueError('Counter reset during measurement')
        if name == 'request_total':
            r['requests'] += delta
            if labels.get('tls') == 'true': r['tls_requests'] += delta
        elif name == 'response_total':
            r['responses'] += delta
            if labels.get('classification') == 'failure': r['errors'] += delta
        elif name == 'response_latency_ms_count': r['latency_count'] += delta
        elif name == 'response_latency_ms_sum': r['latency_sum_ms'] += delta
        else:
            le = float(labels['le'])
            r['buckets'][le] = r['buckets'].get(le, 0) + delta
    for r in result.values():
        r['rps'] = r['requests'] / elapsed
        r['mean_ms'] = r['latency_sum_ms'] / r['latency_count'] if r['latency_count'] else None
        r['p50_ms'] = quantile(r['buckets'], .5)
        r['p99_ms'] = quantile(r['buckets'], .99)
        r['tls_fraction'] = r['tls_requests'] / r['requests'] if r['requests'] else None
        del r['buckets']
    return result


def analyze(root):
    rows, points, metric_rows = [], [], []
    for path in sorted((root / 'points').glob('r*/summary.json'), key=lambda p: int(p.parent.name[1:])):
        point = json.loads(path.read_text())
        points.append(point)
        specs = json.loads((path.parent / 'containers.json').read_text())
        for node in specs:
            output = json.loads((path.parent / ('snap-' + node + '.json')).read_text())
            a, b = output['snaps']
            dt = b['t'] - a['t']
            pods = {}
            for cid, spec in specs[node].items():
                if spec['role'] not in ('app', 'sidecar'): continue
                name = spec['pod']
                row = pods.setdefault(name, dict(offered_rps=point['offered_rps'], pod=name, node=node))
                prefix = 'proxy' if spec['role'] == 'sidecar' else 'app'
                if any('usage_usec' not in s['cg'].get(cid, {}) for s in (a, b)):
                    row[prefix + '_cpu_error'] = 'Container CPU counters disappeared during measurement'
                    continue
                row[prefix + '_cores'] = (b['cg'][cid]['usage_usec'] - a['cg'][cid]['usage_usec']) / 1e6 / dt
                threads = [(max(0, ticks - a['thr'].get(cid, {}).get(tid, [None, ticks])[1]) / output['hz'] / dt, comm)
                           for tid, (comm, ticks) in b['thr'].get(cid, {}).items()]
                row[prefix + '_max_thread_cores'], row[prefix + '_max_thread'] = max(threads, default=(0, ''))
                row[prefix + '_throttled_s'] = (b['cg'][cid].get('throttled_usec', 0) - a['cg'][cid].get('throttled_usec', 0)) / 1e6
                if prefix == 'app':
                    aw, bw = a['wait'].get(cid, {}), b['wait'].get(cid, {})
                    row['app_runqueue_wait_cores'] = (bw.get('run_delay_ns', 0) - aw.get('run_delay_ns', 0)) / 1e9 / dt
            for name, row in pods.items():
                if not a['metrics'] and not b['metrics']:
                    rows.append(row)
                    continue
                first, last = a['metrics'][name], b['metrics'][name]
                if row.get('proxy_cpu_error'):
                    row['metrics_error'] = 'Proxy container disappeared; counter delta unavailable'
                    rows.append(row)
                    continue
                if 'error' in first or 'error' in last:
                    row['metrics_error'] = '; '.join(v['error'] for v in (first, last) if 'error' in v)
                    rows.append(row)
                    continue
                try:
                    metrics = metric_delta(first['text'], last['text'], last['start'] - first['start'])
                except ValueError as error:
                    row['metrics_error'] = str(error)
                    rows.append(row)
                    continue
                for key, vals in metrics.items():
                    metric_rows.append(dict(offered_rps=point['offered_rps'], pod=name, node=node, scope=key, **vals))
                for key, val in metrics.get('inbound:all', {}).items():
                    row['inbound_' + key] = val
                rows.append(row)
    root.joinpath('service-metrics.json').write_text(json.dumps(metric_rows, indent=2)+'\n')
    def write_csv(name, data):
        if not data: return
        fields = list(dict.fromkeys(k for row in data for k in row))
        with (root / name).open('w') as f:
            writer = csv.DictWriter(f, fieldnames=fields)
            writer.writeheader()
            writer.writerows(data)
    write_csv('service-cpu-latency.csv', rows)
    write_csv('throughput.csv', [{k:v for k,v in p.items() if k not in ('nodes', 'missing')} for p in points])
    for p in points:
        print(f'R{p["offered_rps"]}: achieved={p["success_rps"]:.1f}, p50={p["p50_ms"]:.2f}ms, p99={p["p99_ms"]:.2f}ms, '
              f'drop={p["dropped"]}, fail={p["failed_rate"]}')
        for r in sorted([r for r in rows if r['offered_rps']==p['offered_rps']], key=lambda r:r.get('app_cores',0), reverse=True)[:6]:
            print(' ',r['pod'], 'app',round(r['app_cores'],3) if 'app_cores' in r else 'unavailable',
                  'proxy',round(r['proxy_cores'],3) if 'proxy_cores' in r else 'unavailable',
                  'app-thread',round(r['app_max_thread_cores'],3) if 'app_max_thread_cores' in r else 'unavailable',r.get('app_max_thread'),
                  'inbound mean/p99',r.get('inbound_mean_ms'),r.get('inbound_p99_ms'))
    return points, rows


if __name__ == '__main__':
    analyze(Path(sys.argv[1]))
