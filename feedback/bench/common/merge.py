"""merge.py <file.json>...: header-load's results of clients that ran side by side, as one line."""
import collections
import json
import sys

results = [json.loads(line) for path in sys.argv[1:] for line in open(path)]
histogram = collections.Counter()
for result in results:
    for bucket, count in result["histogram"].items():
        histogram[int(bucket)] += count


def percentile(fraction):
    """Buckets are 1 % apart: bucket b holds latencies up to 1.01^b us."""
    seen, wanted = 0, fraction * sum(histogram.values())
    for bucket in sorted(histogram):
        seen += histogram[bucket]
        if seen >= wanted:
            return 1.01**bucket / 1000
    return 0


first = results[0]
print(
    f"{len(results)} clients, {first['conns']} conn x {first['inflight']} calls each, "
    f"{first['header_fields']} fields {first['header_bytes']} B: {sum(r['rps'] for r in results):.0f} RPS, "
    f"p50 {percentile(0.5):.1f} ms, p99 {percentile(0.99):.1f} ms, {sum(r['errors'] for r in results)} errors"
)
