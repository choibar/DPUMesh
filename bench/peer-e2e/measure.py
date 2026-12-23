#!/usr/bin/env python3
"""Measure the deployed two-node fixture (pods.py), without redeploying it.

CPU and HTTP responses are counted on both DPUs over the middle of the run: the
measurement without --trim seconds at each end. The client's P50 and P99 cover
the whole measurement.
"""

import argparse
import json
import os
import re
import shlex
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

CLIENT_POD, SERVER_POD, PORT = "native-peer-client", "native-peer-server", 50051

# Runs in the DPU Pod, where the proxy is process 1.
SNAPSHOT = r"""
import json, os, pathlib, time, urllib.request

def stat(path):
    text = path.read_text()
    fields = text[text.rfind(")") + 2:].split()
    return {"ticks": int(fields[11]) + int(fields[12]), "start": int(fields[19])}

proxy = pathlib.Path("/proc/1")
threads = {}
for thread in (proxy / "task").iterdir():
    try:
        threads[thread.name] = dict(stat(thread / "stat"), name=(thread / "comm").read_text().strip())
    except FileNotFoundError:
        pass
with urllib.request.urlopen("http://127.0.0.1:17191/metrics", timeout=5) as response:
    metrics = response.read().decode()
print(json.dumps({
    "mono": time.monotonic(), "wall": time.time(), "hz": os.sysconf("SC_CLK_TCK"),
    "process": stat(proxy / "stat"), "tasks": threads, "metrics": metrics,
    "workers": int(os.environ["DMESH_NUM_WORKERS"]), "sharded": os.environ.get("DMESH_SHARDED"),
}))
"""


class Cluster:
    def __init__(self, args):
        self.kubectl = shlex.split(args.kubectl)
        self.namespace, self.dpu_namespace = args.namespace, args.dpu_namespace
        self.dpus = [args.source_dpu, args.destination_dpu]

    def call(self, *args, stdin=None):
        return subprocess.run(
            self.kubectl + list(args),
            input=stdin,
            text=True,
            capture_output=True,
            check=True,
            timeout=45,
        ).stdout

    def in_client(self, script, *args, flags=()):
        """The kubectl arguments that run a Bash script in the client Pod."""
        command = ["exec", *flags, "-n", self.namespace, CLIENT_POD, "-c", "app", "--"]
        return command + ["bash", "-ec", script, "native-peer", *map(str, args)]

    def server_address(self):
        server = self.call("get", "pod", "-n", self.namespace, SERVER_POD, "-o", "json")
        return json.loads(server)["status"]["podIP"]

    def snapshot(self, dpu):
        command = ["exec", "-n", self.dpu_namespace, dpu, "-c", "runtime", "--"]
        return json.loads(self.call(*command, "python3", "-c", SNAPSHOT))

    def snapshots(self):
        """Of the source and the destination DPU, at the same time."""
        with ThreadPoolExecutor(2) as pool:
            return list(pool.map(self.snapshot, self.dpus))


class Client:
    """channel-bench in the client Pod. It checks the connections, then waits
    for a start time."""

    SCRIPT = (
        'exec env DPUMESH_SERVICE_IP="$1" DPUMESH_SERVICE_PORT="$2" '
        'taskset -c "$HOST_CPUS" /opt/native/bin/channel-bench -mode client '
        '-connections "$3" -concurrency "$4" -warmup "$5" -duration "$6" '
        '-rpc-timeout 30s -timeout 180s -start-file "$7"'
    )

    def __init__(self, cluster, args):
        self.cluster = cluster
        self.start_file = f"/tmp/native-peer-start-{os.getpid()}"
        self.log = args.out / "client.log"
        self.lines = []
        self.is_checked = threading.Event()
        command = cluster.in_client(
            self.SCRIPT,
            cluster.server_address(),
            PORT,
            args.workers,
            args.workers * args.concurrency_per_worker,
            f"{args.warmup}s",
            f"{args.duration}s",
            self.start_file,
        )
        self.process = subprocess.Popen(
            cluster.kubectl + command,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        self.reader = threading.Thread(target=self.collect, daemon=True)
        self.reader.start()

    def collect(self):
        with self.log.open("w") as log:
            for line in self.process.stdout:
                log.write(line)
                log.flush()
                self.lines.append(line)
                if "PREFLIGHT_OK" in line:
                    self.is_checked.set()

    def wait_checked(self):
        limit = time.monotonic() + 90
        while not self.is_checked.wait(0.2):
            if self.process.poll() is not None or time.monotonic() > limit:
                raise RuntimeError("preflight failed or timed out; see client.log")

    def start_at(self, unix_seconds):
        start = datetime.fromtimestamp(unix_seconds, timezone.utc).isoformat()
        write = 'cat > "$1.tmp"\nmv "$1.tmp" "$1"'  # whole, for a client that polls it
        command = self.cluster.in_client(write, self.start_file, flags=["-i"])
        self.cluster.call(*command, stdin=start.replace("+00:00", "Z") + "\n")

    def result(self):
        code = self.process.wait(timeout=70)
        self.reader.join()
        results = [event for event in events(self.lines) if event.get("event") == "result"]
        if code or len(results) != 1 or not results[0].get("ok"):
            raise RuntimeError("client invalid; see client.log")
        return results[0]


def events(lines):
    for line in lines:
        try:
            yield json.loads(line)
        except ValueError:
            pass


def outbound_responses(metrics):
    """{series: count} of the proxy's outbound HTTP responses."""
    counts = {}
    for line in metrics.splitlines():
        match = re.fullmatch(r"(response_total\{(.*)\}) ([0-9.eE+\-]+)", line)
        if match and 'direction="outbound"' in match[2].split(","):
            counts[match[1]] = float(match[3])
    return counts


def summarize(before, after, workers):
    """What one DPU did between two snapshots of it."""
    if before["process"]["start"] != after["process"]["start"]:
        raise RuntimeError("DPU proxy restarted during sampling")
    if before["workers"] != workers or after["workers"] != workers or before["sharded"] != "1":
        raise RuntimeError("unexpected SHARDED/worker configuration")
    seconds = after["mono"] - before["mono"]

    def cores(first, last):
        return (last["ticks"] - first["ticks"]) / before["hz"] / seconds

    worker_cores = {}
    for thread, first in before["tasks"].items():
        if not re.fullmatch(r"dmesh-shard-\d+", first["name"]):
            continue
        last = after["tasks"].get(thread)
        if not last or last["start"] != first["start"]:
            raise RuntimeError("ARM worker restarted")
        worker_cores[first["name"]] = cores(first, last)
    if len(worker_cores) != workers:
        raise RuntimeError("unexpected number of ARM workers")

    first, last = outbound_responses(before["metrics"]), outbound_responses(after["metrics"])
    changes = [last.get(series, 0) - first.get(series, 0) for series in first.keys() | last.keys()]
    if any(change < 0 for change in changes):
        raise RuntimeError("HTTP metric reset")
    responses = sum(changes)
    if responses <= 0:
        raise RuntimeError("no outbound HTTP response counter; L7 E2E not verified")
    return {
        "seconds": seconds,
        "worker_cores": sum(worker_cores.values()),
        "workers": worker_cores,
        "process_cores": cores(before["process"], after["process"]),
        "http_responses": responses,
        "http_rps": responses / seconds,
    }


def parse_args():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--namespace", default="dpumesh-native-peer")
    p.add_argument("--dpu-namespace", default="dpumesh-system")
    p.add_argument("--source-dpu", required=True, help="Pod of the client node's DPU")
    p.add_argument("--destination-dpu", required=True, help="Pod of the server node's DPU")
    p.add_argument("--workers", required=True, type=int, choices=[1, 2, 4, 8, 16])
    p.add_argument(
        "--concurrency-per-worker",
        type=int,
        default=256,
        help="closed-loop in-flight RPCs per worker (default: 256)",
    )
    p.add_argument("--duration", type=int, default=30)
    p.add_argument("--warmup", type=int, default=3)
    p.add_argument("--trim", type=int, default=5)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--kubectl", default="kubectl", help="command prefix, parsed with shlex")
    args = p.parse_args()
    if args.concurrency_per_worker <= 0:
        p.error("concurrency per worker must be positive")
    if args.duration <= 2 * args.trim:
        p.error("duration must exceed twice the trim")
    return args


def sleep_until(unix_seconds):
    time.sleep(max(0, unix_seconds - time.time()))


def main():
    args = parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    cluster = Cluster(args)
    client = Client(cluster, args)
    client.wait_checked()

    start = time.time() + 3
    client.start_at(start)
    sleep_until(start + args.warmup + args.trim)
    before = cluster.snapshots()
    sleep_until(start + args.warmup + args.duration - args.trim)
    after = cluster.snapshots()
    snapshots = {"before": before, "after": after}
    (args.out / "snapshots.json").write_text(json.dumps(snapshots, indent=2))

    result = {
        "client": client.result(),
        "central_window": [args.trim, args.duration - args.trim],
        "source": summarize(before[0], after[0], args.workers),
        "destination": summarize(before[1], after[1], args.workers),
    }
    (args.out / "result.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
