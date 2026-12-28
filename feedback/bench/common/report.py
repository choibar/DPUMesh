"""report.py <file.json>...: one line for each result of rpc-size."""
import json
import sys

for path in sys.argv[1:]:
    for line in open(path):
        r = json.loads(line)
        load = f"offered {r['offered']}/s" if r.get("offered") else f"{r['conns']} conn x {r.get('inflight') or 1} calls"
        print(f"{r['size']} B, {load}: {r['rps']:.0f} RPS, p50 {r['p50_us']:.0f} us, p99 {r['p99_us']:.0f} us, {r['errors']} errors")
