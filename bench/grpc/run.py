#!/usr/bin/env python3
"""One channel-bench run: a fresh DPU proxy (DPUMesh only), the server, then the
client. Writes <out>/<tag>.json, with the CPU of the server, the DPU proxy and
the pinned host cores over the client's measurement, and the raw logs next to
it. Exits nonzero unless the run is valid (README.md says when it is).

The server and the client are any channel-bench implementation: run.py appends
`-mode server|client`, the load flags and, for TCP, `-tcp`.

  run.py --tag go-c1 --server bin/channel-bench --client bin/channel-bench \\
         --connections 1 --concurrency 64
"""

import argparse
import json
import os
import shlex
import subprocess
import sys
import time
from pathlib import Path

HZ = os.sysconf("SC_CLK_TCK")
SERVICE_IP, SERVICE_PORT = "10.99.1.60", 9000
SERVER_POD_IP, CLIENT_POD_IP = "10.99.0.60", "10.99.0.61"
TCP_ADDRESS = "127.0.0.1:19100"
# What makes a run invalid when the proxy's log has it.
PROXY_ERRORS = {
    "err": r"\]\[ERR\]",
    "flexio_crash": "flexio_crash_data",
    "device_error": "device-side error",
    "panics": "panicked",
}


def cpu_list(spec):
    """The CPUs of a list like "1,4-6"."""
    cpus = []
    for part in spec.split(","):
        first, _, last = part.partition("-")
        cpus += range(int(first), int(last or first) + 1)
    return cpus


def parse_stat(text):
    """(name, CPU ticks) of a /proc/<pid>/stat."""
    name, fields = text[text.index("(") + 1 :].rsplit(")", 1)
    fields = fields.split()
    return name, int(fields[11]) + int(fields[12])


def thread_ticks(pid):
    """{thread id: (name, CPU ticks)} of a process."""
    threads = {}
    for stat in Path(f"/proc/{pid}/task").glob("*/stat"):
        try:
            threads[stat.parent.name] = parse_stat(stat.read_text())
        except OSError:  # the thread ended
            pass
    return threads


def core_ticks(cpus):
    """(busy, total) ticks of these CPUs together."""
    busy = total = 0
    for line in Path("/proc/stat").read_text().splitlines():
        name, *values = line.split()
        if name.startswith("cpu") and name != "cpu" and int(name[3:]) in cpus:
            ticks = [int(value) for value in values[:8]]
            idle = ticks[3] + ticks[4]
            busy += sum(ticks) - idle
            total += sum(ticks)
    return busy, total


class Dpu:
    """The proxy and the mocks on the DPU, through the scripts in dpu/."""

    def __init__(self, args):
        self.host, self.dir = args.dpu, f"{args.dpu_dir}/bench/grpc/dpu"
        self.tag = shlex.quote(args.tag)
        self.env = dict(pair.split("=", 1) for pair in args.dpu_env)
        self.env.update(BENCH_L7="1" if args.l7 else "0", DPUMESH_SERVER=args.comch)

    def run(self, command, check=True):
        exports = " ".join(f"{k}={shlex.quote(v)}" for k, v in self.env.items())
        full = f"cd {self.dir} && export {exports} && {command}"
        done = subprocess.run(
            ["ssh", "-n", self.host, full], capture_output=True, text=True, timeout=120
        )
        if check and done.returncode != 0:
            raise RuntimeError(f"dpu: {command}: {done.stdout}{done.stderr}")
        return done.stdout

    def stop(self):
        names = "proxy mock-identity mock-policy mock-destination"
        return self.run(f"bash stop.sh {names}", check=False).strip()

    def start(self):
        self.stop()
        self.run(f"bash start.sh mocks && sleep 2 && bash start.sh proxy {self.tag}")
        time.sleep(1)

    def proxy_ticks(self):
        """(CPU ticks of the proxy, uptime of the DPU), read together."""
        stat, uptime = self.run("cat /proc/$(cat run/proxy.pid)/stat /proc/uptime").splitlines()
        return parse_stat(stat)[1], float(uptime.split()[0])

    def finish(self, log_copy):
        """Stops the proxy; returns {error: lines in its log} and how it ended."""
        log = f"run/proxy-{self.tag}.log"
        counts = [f"grep -c {shlex.quote(p)} {log}" for p in PROXY_ERRORS.values()]
        lines = self.run("; ".join(counts), check=False).split()
        ended = self.stop()
        subprocess.run(["scp", "-q", f"{self.host}:{self.dir}/{log}", log_copy], check=False)
        return dict(zip(PROXY_ERRORS, map(int, lines))), ended


class CpuMeter:
    def __init__(self, server, client, args, dpu):
        self.server, self.client, self.dpu = server, client, dpu
        self.client_cpus = cpu_list(args.client_cpus)
        self.server_cpus = cpu_list(args.server_cpus)

    def read(self):
        reading = {
            "time": time.monotonic(),
            "server": parse_stat(Path(f"/proc/{self.server.pid}/stat").read_text())[1],
            "server_threads": thread_ticks(self.server.pid),
            "client_threads": thread_ticks(self.client.pid),
            "client_cores": core_ticks(self.client_cpus),
            "server_cores": core_ticks(self.server_cpus),
        }
        if self.dpu:
            reading["proxy"] = self.dpu.proxy_ticks()
        return reading


def cpu_between(first, last):
    """CPU use between two readings, in percent; 100 is one core."""
    seconds = last["time"] - first["time"]

    def percent(ticks):
        return 100 * ticks / HZ / seconds

    def busiest(threads):
        before, after = first[threads], last[threads]
        use = [(n, percent(t - before[i][1])) for i, (n, t) in after.items() if i in before]
        return [[n, round(p, 1)] for n, p in sorted(use, key=lambda row: -row[1])[:6]]

    def busy_share(cores):
        busy, total = (b - a for a, b in zip(first[cores], last[cores]))
        return 100 * busy / total if total else None

    use = {
        "host_window_seconds": seconds,
        "server_cpu_pct": percent(last["server"] - first["server"]),
        "server_threads": busiest("server_threads"),
        "client_threads": busiest("client_threads"),
        "client_cores_busy_pct": busy_share("client_cores"),
        "server_cores_busy_pct": busy_share("server_cores"),
    }
    if "proxy" in first:
        ticks, uptime = (b - a for a, b in zip(first["proxy"], last["proxy"]))
        use["proxy_cpu_pct"] = 100 * ticks / HZ / uptime
    return use


def commands(args):
    """The command lines of the server and the client."""
    tcp = ["-tcp", TCP_ADDRESS] if args.transport == "tcp" else []
    server = ["taskset", "-c", args.server_cpus, *shlex.split(args.server), "-mode", "server"]
    client = ["taskset", "-c", args.client_cpus, *shlex.split(args.client), "-mode", "client"]
    client += ["-connections", str(args.connections), "-concurrency", str(args.concurrency)]
    client += ["-warmup", args.warmup, "-duration", args.duration]
    return server + tcp, client + tcp


def environments(args):
    """The environments of the server and the client."""
    env = dict(os.environ)
    if args.lib:
        env["LD_LIBRARY_PATH"] = args.lib
    env.update(pair.split("=", 1) for pair in args.env)
    if args.transport == "dpumesh":
        env.update(DPUMESH_PCI_ADDR=args.pci, DPUMESH_SERVER=args.comch)
    server = {
        "DPUMESH_POD_IP": SERVER_POD_IP,
        "DPUMESH_SERVICE": f"{SERVICE_IP}:{SERVICE_PORT}",
        "DPUMESH_BACKEND_MAX": str(args.pool),
    }
    client = {
        "DPUMESH_POD_IP": CLIENT_POD_IP,
        "DPUMESH_SERVICE_IP": SERVICE_IP,
        "DPUMESH_SERVICE_PORT": str(SERVICE_PORT),
    }
    return {**env, **server}, {**env, **client}


def wait_until_ready(server, log):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline and server.poll() is None:
        if "CHANNEL_BENCH_SERVER_READY" in log.read_text():
            return
        time.sleep(0.05)
    raise RuntimeError("server not ready")


def measure(client, meter, events_log, record):
    """Follows the client's events to its end and records what it measured."""
    readings, result = {}, None
    with events_log.open("w") as log:
        for line in client.stdout:
            log.write(line)
            try:
                event = json.loads(line)
            except ValueError:
                continue
            kind = event.get("event")
            if kind in ("measure_start", "measure_end"):
                readings[kind] = meter.read()
            elif kind == "result":
                result = event
    record["client_exit"] = client.wait()
    record["client"] = result
    if len(readings) == 2:
        record.update(cpu_between(readings["measure_start"], readings["measure_end"]))
    if result is None or not result.get("ok"):
        record["problems"].append("client: " + (result or {}).get("error", "no result"))


def stop_server(server, record):
    if server.poll() is None:
        server.terminate()
    try:
        record["server_exit"] = server.wait(30)
    except subprocess.TimeoutExpired:
        server.kill()
        record["server_exit"] = "killed"
    if record["server_exit"] != 0:
        record["problems"].append(f"server exit {record['server_exit']}")


def stop_dpu(dpu, log_copy, record):
    time.sleep(2)
    record["dpu"], record["dpu_stop"] = dpu.finish(log_copy)
    if any(record["dpu"].values()):
        record["problems"].append(f"dpu: {record['dpu']}")
    if "KILL" in record["dpu_stop"]:
        record["problems"].append("dpu: proxy needed SIGKILL")


def parse_args():
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--tag", required=True, help="name of the run")
    p.add_argument("--label", default="", help="build under test, recorded verbatim")
    p.add_argument("--out", type=Path, default=Path(__file__).resolve().parent / "results")
    p.add_argument("--server", required=True, help="server command")
    p.add_argument("--client", required=True, help="client command")
    p.add_argument("--transport", choices=("dpumesh", "tcp"), default="dpumesh")
    p.add_argument("--connections", type=int, default=1)
    p.add_argument("--concurrency", type=int, default=64, help="total, over all connections")
    p.add_argument("--warmup", default="3s")
    p.add_argument("--duration", default="10s")
    p.add_argument("--lib", default="", help="LD_LIBRARY_PATH for both processes")
    p.add_argument("--env", action="append", default=[], help="KEY=VALUE for both processes")
    p.add_argument("--client-cpus", default="18-25")
    p.add_argument("--server-cpus", default="26-33")
    p.add_argument("--pool", type=int, help="DPUMESH_BACKEND_MAX (default: the connections)")
    p.add_argument("--pci", default="94:00.0", help="host DPUMesh PCI function")
    p.add_argument("--comch", default="DPUMeshBench0", help="Comch server name")
    p.add_argument("--dpu", default="192.168.100.2")
    p.add_argument("--dpu-dir", default="DPUMesh", help="DPUMesh checkout on the DPU")
    p.add_argument("--dpu-env", action="append", default=[], help="KEY=VALUE for the DPU scripts")
    p.add_argument("--l7", action="store_true", help="the proxy terminates HTTP/2")
    args = p.parse_args()
    args.pool = args.pool or args.connections
    return args


def main():
    args = parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    def output(suffix):
        return args.out / (args.tag + suffix)

    is_dpumesh = args.transport == "dpumesh"
    dpu = Dpu(args) if is_dpumesh else None
    server_command, client_command = commands(args)
    server_env, client_env = environments(args)
    record = {
        "tag": args.tag,
        "label": args.label,
        "transport": args.transport,
        "l7": args.l7 if is_dpumesh else None,
        "connections": args.connections,
        "concurrency": args.concurrency,
        "pool": args.pool if is_dpumesh else None,
        "server_cmd": server_command,
        "client_cmd": client_command,
        "started": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "problems": [],
    }
    if dpu:
        record["dpu_env"] = dpu.env
        dpu.start()

    server = client = None
    try:
        with output("-server.log").open("w") as log:
            server = subprocess.Popen(
                server_command, env=server_env, stdout=log, stderr=subprocess.STDOUT
            )
        wait_until_ready(server, output("-server.log"))
        with output("-client.log").open("w") as log:
            client = subprocess.Popen(
                client_command, env=client_env, stdout=subprocess.PIPE, stderr=log, text=True
            )
        meter = CpuMeter(server, client, args, dpu)
        measure(client, meter, output("-client.jsonl"), record)
    except Exception as error:  # noqa: BLE001 - recorded, which makes the run invalid
        record["problems"].append(str(error))
    finally:
        if client and client.poll() is None:
            client.kill()
        if server:
            stop_server(server, record)
        if dpu:
            stop_dpu(dpu, output("-proxy.log"), record)

    record["ok"] = not record["problems"]
    output(".json").write_text(json.dumps(record, indent=1))
    result = record.get("client") or {}
    print(
        f"{args.tag}: ok={record['ok']} qps={result.get('qps', 0):.0f} "
        f"p50={result.get('latency_p50_us', 0):.0f}us p99={result.get('latency_p99_us', 0):.0f}us "
        f"server={record.get('server_cpu_pct', 0):.0f}% proxy={record.get('proxy_cpu_pct', 0):.0f}% "
        + "; ".join(record["problems"])
    )
    sys.exit(0 if record["ok"] else 1)


if __name__ == "__main__":
    main()
