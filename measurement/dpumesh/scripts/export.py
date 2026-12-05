#!/usr/bin/env python3
"""export.py: DPUMesh's measured points, copied out of the run folders in
~/microservices-demo/mesh-bench/results into measurement/dpumesh/raw in the
columns of measurement/{ob,dsb-patch}/raw/load_curve.csv, so the paper's §6
figures read DPUMesh and the baselines the same way.

  raw/load_curve_ob.csv   OB, dpumesh-allpr-curve-20261118-noc6 (points.csv)
  raw/load_curve_dsb.csv  DSB, dsb-dpu-20261118-noc6/D2-l7 (summary.json + snap.json per load)
  raw/rpcsize.csv         rpcsize-allpr-20261118-noc6/{N0,S2,G1-allpr}/results.json

Definitions are those of measurement/{ob,dsb-patch}/raw/README.md:
  host_cores    = /proc/stat busy - login sessions (user.slice)
  completed_rps = completed requests per second, achieved_rps = completed_rps x (1 - fail_rate)
  status        = clean / low_rps / dropped / some_failed / failed (same rule as the baselines)

Run: python3 measurement/dpumesh/scripts/export.py
"""
import csv
import glob
import json
import os
import re

HERE = os.path.dirname(os.path.abspath(__file__))
RAW = os.path.join(HERE, "..", "raw")
RES = os.path.expanduser("~/microservices-demo/mesh-bench/results")
COLS = ["mesh", "config", "policies", "rate_rps", "host_cores", "p50_ms", "p99_ms", "achieved_rps",
        "completed_rps", "dropped", "fail_rate", "status", "dpu_cores", "dpu_proxy_cores"]


def status(rate, achieved, dropped, fail):
    if fail >= 0.05:
        return "failed"
    if dropped > 0:
        return "dropped"
    if fail > 0:
        return "some_failed"
    if achieved < 0.95 * rate:
        return "low_rps"
    return "clean"


def ob():
    rows = []
    for r in csv.DictReader(open(f"{RES}/dpumesh-allpr-curve-20261118-noc6/points.csv")):
        rate = int(r["rate_rps"])
        fail = float(r["fail_rate"] or 0)
        dropped = float(r["dropped"] or 0)
        completed = float(r["completed_rps"])
        achieved = completed * (1 - fail)
        rows.append({"mesh": "DPUMesh", "config": "D2-l7", "policies": "base", "rate_rps": rate,
                     "host_cores": float(r["host_cores"]), "p50_ms": float(r["p50_ms"]),
                     "p99_ms": float(r["p99_ms"]), "achieved_rps": achieved, "completed_rps": completed,
                     "dropped": dropped, "fail_rate": fail, "status": status(rate, achieved, dropped, fail),
                     "dpu_cores": float(r["dpu_busy_cores"]), "dpu_proxy_cores": float(r["dpu_proxy_cores"])})
    return sorted(rows, key=lambda x: x["rate_rps"])


def wrk2_rps(d):
    """measurement/dsb-patch/scripts/ana/export_points.py's wrk2_rps, unchanged: requests per second over the
    recorded window, i.e. after each thread's calibration (10 s + 1 ms per connection of a thread)"""
    total = 0.0
    for f in sorted(glob.glob(f"{d}/wrk2-*.txt")):
        t = open(f).read()
        th, cn = map(int, re.search(r"(\d+) threads and (\d+) connections", t).groups())
        dur = float(re.search(r"requests in ([0-9.]+)s", t).group(1))
        rec = int(re.search(r"Total count\s*=\s*(\d+)", t).group(1))
        total += rec / (dur - 10 - cn / th / 1000)
    return total


def dsb():
    # as dsb-dpu-20261118-noc6/sum_dsb_dpu.py: host = busy - login (user.slice) over the snapshot window
    rows = []
    for p in glob.glob(f"{RES}/dsb-dpu-20261118-noc6/D2-l7/rep1/r*/summary.json"):
        s = json.load(open(p))
        sn = json.load(open(p.replace("summary.json", "snap.json")))
        a, b = sn["a"], sn["b"]
        dt = b["t"] - a["t"]
        login = (b["user"].get("usage_usec", 0) - a["user"].get("usage_usec", 0)) / 1e6 / dt if "user" in a else 0.0
        rate = int(re.search(r"/r(\d+)/", p).group(1))
        fail = float(s["fail_rate"] or 0)
        dropped = float(s.get("dropped") or 0)
        d = os.path.dirname(p)
        completed = wrk2_rps(d) if glob.glob(f"{d}/wrk2-*.txt") else float(s["rps"])
        achieved = completed * (1 - fail)
        rows.append({"mesh": "DPUMesh", "config": "D2-l7", "policies": "base", "rate_rps": rate,
                     "host_cores": s["host_busy"] - login, "p50_ms": float(s["p50_ms"]),
                     "p99_ms": float(s["p99_ms"] or 0), "achieved_rps": achieved, "completed_rps": completed,
                     "dropped": dropped, "fail_rate": fail, "status": status(rate, achieved, dropped, fail),
                     "dpu_cores": s.get("dpu_busy"), "dpu_proxy_cores": s.get("dpu_proxy")})
    return sorted(rows, key=lambda x: x["rate_rps"])


RPC_NAMES = {"N0": "No sidecar", "S2": "DPU proxy over TCP", "G1-allpr": "DPUMesh"}
RPC_COLS = ["config", "cfg", "phase", "size_bytes", "conns", "inflight", "offered_rps", "rps", "calls", "errors",
            "p50_us", "p90_us", "p99_us", "host_busy_cores", "app_cores", "dpu_busy_cores", "gbps_each_way"]


def rpcsize():
    rows = []
    for cfg, name in RPC_NAMES.items():
        for r in json.load(open(f"{RES}/rpcsize-allpr-20261118-noc6/{cfg}/results.json")):
            rows.append({"config": name, "cfg": cfg, "phase": r["phase"], "size_bytes": r["size"],
                         "conns": r.get("conns"), "inflight": r.get("inflight"), "offered_rps": r.get("offered"),
                         "rps": r["rps"], "calls": r["calls"], "errors": r["errors"], "p50_us": r["p50_us"],
                         "p90_us": r["p90_us"], "p99_us": r["p99_us"], "host_busy_cores": r.get("host_busy"),
                         "app_cores": r.get("app"), "dpu_busy_cores": r.get("dpu_busy"),
                         "gbps_each_way": r["gbps_each_way"]})
    return rows


def write(name, cols, rows):
    with open(os.path.join(RAW, name), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)


if __name__ == "__main__":
    write("load_curve_ob.csv", COLS, ob())
    write("load_curve_dsb.csv", COLS, dsb())
    write("rpcsize.csv", RPC_COLS, rpcsize())
