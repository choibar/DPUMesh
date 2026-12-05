"""wrk2rps.py: a wrk2 point's requests per second as the one-node DSB sets compute it (measurement/dsb-patch,
export_raw.py wrk2_reqs): each process's recorded requests over its recorded window (after its calibration: 10 s + 1 ms
per connection of a thread), summed. wrk2's own Requests/sec (k6.json reqs.rate) divides by the whole run, calibration
included, and reads low."""
import glob, re


def wrk2_rps(d):
    """(recorded requests, requests per second) of the point directory d, or None without wrk2 outputs"""
    fs = sorted(glob.glob(f'{d}/wrk2-*.txt'))
    if not fs:
        return None
    n, rps = 0, 0.0
    for f in fs:
        t = open(f).read()
        th, cn = map(int, re.search(r'(\d+) threads and (\d+) connections', t).groups())
        dur = float(re.search(r'requests in ([0-9.]+)s', t).group(1))
        rec = int(re.search(r'Total count\s*=\s*(\d+)', t).group(1))
        n += rec
        rps += rec / (dur - 10 - cn / th / 1000)
    return n, rps
