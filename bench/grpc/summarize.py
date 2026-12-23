#!/usr/bin/env python3
"""Medians of run.py results per label and condition.

  summarize.py [--csv out.csv] <results directory or .json files...>

Prints a Markdown table with a row per (label, transport, L4/L7, connections,
concurrency): the valid runs out of all runs, and the medians of the valid ones.
--csv writes one row per run.
"""

import argparse
import csv
import json
import statistics
from pathlib import Path

CONDITION = ("label", "transport", "l7", "connections", "concurrency")
MEDIANS = ("qps", "p50_us", "p99_us", "client_cpu_pct", "server_cpu_pct", "proxy_cpu_pct")
CORES = ("client_cores_busy_pct", "server_cores_busy_pct")
COLUMNS = ("tag", *CONDITION, "ok", *MEDIANS, *CORES, "problems")


def read_run(path):
    """The columns of one run; None for a file that is not a run.py result."""
    record = json.loads(path.read_text())
    if "tag" not in record:
        return None
    client = record.get("client") or {}
    return {
        **{name: record.get(name) for name in COLUMNS},
        "label": record.get("label", ""),
        "l7": {True: "L7", False: "L4", None: "-"}[record.get("l7")],
        "qps": client.get("qps"),
        "p50_us": client.get("latency_p50_us"),
        "p99_us": client.get("latency_p99_us"),
        "client_cpu_pct": client.get("client_process_cpu_pct"),
        "problems": "; ".join(record["problems"]),
    }


def median(values):
    values = [value for value in values if value is not None]
    return f"{statistics.median(values):,.0f}" if values else "–"


def print_table(runs):
    print(
        "| label | transport | mode | conns | concurrency | valid | RPC/s | p50 µs | p99 µs "
        "| client CPU % | server CPU % | proxy CPU % |"
    )
    print("|---|---|---" + "|---:" * 9 + "|")
    groups = {}
    for run in runs:
        groups.setdefault(tuple(run[name] for name in CONDITION), []).append(run)
    for condition, group in sorted(groups.items()):
        valid = [run for run in group if run["ok"]]
        cells = [*condition, f"{len(valid)}/{len(group)}"]
        cells += [median(run[name] for run in valid) for name in MEDIANS]
        print("| " + " | ".join(map(str, cells)) + " |")


def main():
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--csv")
    p.add_argument("paths", nargs="+", type=Path)
    args = p.parse_args()
    files = []
    for path in args.paths:
        files += sorted(path.glob("*.json")) if path.is_dir() else [path]
    runs = [run for run in map(read_run, files) if run]
    if args.csv:
        with open(args.csv, "w", newline="") as f:
            writer = csv.DictWriter(f, COLUMNS)
            writer.writeheader()
            writer.writerows(runs)
    print_table(runs)


if __name__ == "__main__":
    main()
