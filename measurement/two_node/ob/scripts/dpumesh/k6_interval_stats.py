"""Aggregate native k6 samples into completion-time buckets."""
from collections import defaultdict
import csv
from statistics import fmean


COUNTERS = {'dropped_iterations', 'iterations'}
METRICS = {'http_req_duration', 'http_req_failed'} | COUNTERS


def read_samples(stream):
    # The reader owns the pipe while draining it. Closing it on a parse error
    # also lets the k6 writer exit instead of blocking on a full pipe.
    with stream:
        reader = csv.reader(stream)
        header = next(reader, [])
        metric, timestamp, value, scenario, extra_tags = (
            header.index(name)
            for name in ('metric_name', 'timestamp', 'metric_value', 'scenario', 'extra_tags')
        )
        samples = []
        for row in reader:
            name = row[metric]
            if row[scenario] != 'load' or name not in METRICS:
                continue
            phase = None
            if name not in COUNTERS:
                phase = next((tag.removeprefix('ob_phase=') for tag in row[extra_tags].split('&')
                              if tag.startswith('ob_phase=')), None)
                if phase == 'tail':
                    continue
                if phase not in ('warm', 'main'):
                    raise ValueError(f'{name}: missing OB request-start phase')
            samples.append((phase, name, int(row[timestamp]), float(row[value])))
        return samples


def classify_counters(samples, start_ms, warmup_s, measurement_s):
    """Use event time for dropped and completed iterations, which have no HTTP phase tag."""
    main_ms = start_ms + warmup_s * 1000
    end_ms = main_ms + measurement_s * 1000
    for phase, name, timestamp, value in samples:
        if phase is None:
            if not start_ms <= timestamp < end_ms:
                continue
            phase = 'warm' if timestamp < main_ms else 'main'
        yield phase, name, timestamp, value


def update_summary(summary, samples, measurement_s):
    main_samples = [(name, value) for phase, name, _, value in samples if phase == 'main']
    requests = sum(name == 'http_req_duration' for name, _ in main_samples)
    if not requests:
        raise ValueError('No completed HTTP requests started during the measurement window')
    if requests != (summary.get('reqs') or {}).get('count'):
        raise ValueError('The request-start sample count differs from the k6 summary')
    summary['reqs']['rate'] = requests / measurement_s
    for key, metric in (('dropped', 'dropped_iterations'), ('iters', 'iterations')):
        count = sum(int(value) for name, value in main_samples if name == metric)
        summary[key] = {'count': count, 'rate': count / measurement_s}


def percentile(sorted_values, fraction):
    position = (len(sorted_values) - 1) * fraction
    lower = int(position)
    upper = min(lower + 1, len(sorted_values) - 1)
    return sorted_values[lower] + (sorted_values[upper] - sorted_values[lower]) * (position - lower)


def write_intervals(stream, samples, start_ms, warmup_s, measurement_s, interval_ms):
    """Write completion-time bins relative to the start of the measurement window."""
    main_ms = start_ms + warmup_s * 1000
    limits = {'warm': (start_ms, main_ms), 'main': (main_ms, main_ms + measurement_s * 1000)}
    buckets = defaultdict(lambda: {'durations': [], 'errors': 0, 'dropped': 0})
    for scenario, metric, timestamp, value in samples:
        if metric == 'iterations':
            continue
        start, end = limits[scenario]
        # Keep late completions in their own bins even when the nominal end
        # falls partway through a configured interval.
        anchor = end if timestamp >= end else start
        bucket_start = anchor + (timestamp - anchor) // interval_ms * interval_ms
        bucket = buckets[scenario, bucket_start]
        if metric == 'http_req_duration':
            bucket['durations'].append(value)
        elif metric == 'http_req_failed':
            bucket['errors'] += int(value)
        else:
            bucket['dropped'] += int(value)

    # Keep empty intervals in the active windows so a completion gap is visible.
    for scenario, (start, end) in limits.items():
        for timestamp in range(start, end, interval_ms):
            buckets[scenario, timestamp]

    writer = csv.writer(stream)
    writer.writerow(('scenario', 'window', 'start_ms', 'end_ms', 'start_unix_ms',
                     'completed_requests', 'completed_rps', 'success_rps', 'http_errors', 'dropped_iterations',
                     'avg_ms', 'p50_ms', 'p99_ms', 'max_ms'))
    for (scenario, start_ms), bucket in sorted(buckets.items(), key=lambda item: item[0][1]):
        start, end = limits[scenario]
        if start_ms < end:
            window = 'before' if start_ms < start else 'active'
        else:
            window = 'carryover' if scenario == 'warm' else 'grace'
        end_ms = min(start_ms + interval_ms, end) if start_ms < end else start_ms + interval_ms
        durations = sorted(bucket['durations'])
        errors = bucket['errors']
        seconds = (end_ms - start_ms) / 1000
        latency = (fmean(durations), percentile(durations, .5), percentile(durations, .99),
                   durations[-1]) if durations else ('', '', '', '')
        writer.writerow((scenario, window, start_ms - main_ms, end_ms - main_ms, start_ms,
                         len(durations), len(durations) / seconds, (len(durations) - errors) / seconds,
                         errors, bucket['dropped'], *latency))
