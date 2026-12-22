#!/usr/bin/env python3
"""channel-bench for grpcio: the peer of integrations/grpc/go/cmd/channel-bench.

It speaks the same wire (/dmesh.ChannelBench/Echo, a 64-byte raw request
echoed unchanged, bytes 0-7 the little-endian sequence number and 8-15 the
worker ID), takes the same flags and prints the same JSON lines, over DPUMesh
(the patched grpcio and dpumesh_grpc) or, with -tcp host:port, kernel TCP.
The server is a synchronous grpc.server with a 10-thread pool, as Online
Boutique's Python services run; the client keeps each RPC loop going from
future callbacks. -start-file is not supported. native_dials counts each
channel's transitions to READY: grpcio has no dial hook.
"""

import concurrent.futures
import datetime
import json
import math
import os
import signal
import struct
import sys
import threading
import time

import grpc

METHOD = "/dmesh.ChannelBench/Echo"
PAYLOAD_BYTES = 64


def parse_flags(argv):
    """-name value, -name=value and the -- forms, as Go's flag package does."""
    flags = {}
    arguments = iter(argv)
    for argument in arguments:
        if not argument.startswith("-"):
            raise ValueError("unexpected argument " + argument)
        name, equals, value = argument.lstrip("-").partition("=")
        if not equals:
            value = next(arguments, None)
            if value is None:
                raise ValueError("flag -%s needs a value" % name)
        flags[name] = value
    return flags


def parse_duration(text):
    """Nanoseconds of a Go duration: one number and one unit of ns, us, ms, s, m or h."""
    for unit, scale in (
        ("ns", 1),
        ("us", 1e3),
        ("ms", 1e6),
        ("s", 1e9),
        ("m", 60e9),
        ("h", 3600e9),
    ):
        number = text[: -len(unit)]
        if text.endswith(unit) and number.replace(".", "", 1).isdigit():
            return int(float(number) * scale)
    raise ValueError("invalid duration " + text)


def log(line):
    print(line, file=sys.stderr, flush=True)


def emit(record):
    print(json.dumps(record), flush=True)


def wall_time(at):
    """RFC 3339 wall time of a time.monotonic_ns() instant."""
    now = datetime.datetime.now(datetime.timezone.utc)
    wall = now + datetime.timedelta(microseconds=(at - time.monotonic_ns()) / 1e3)
    return wall.isoformat().replace("+00:00", "Z")


def emit_marker(event, at):
    emit({"event": event, "timestamp": wall_time(at), "emitted_at": wall_time(time.monotonic_ns())})


def sleep_until(at):
    time.sleep(max(0, at - time.monotonic_ns()) / 1e9)


def import_dpumesh():
    os.environ["DPUMESH_ENABLE"] = "1"
    import dpumesh_grpc

    return dpumesh_grpc


def run_server(tcp):
    server = grpc.server(concurrent.futures.ThreadPoolExecutor(max_workers=10))
    echo = grpc.unary_unary_rpc_method_handler(lambda request, context: request)
    server.add_generic_rpc_handlers(
        (grpc.method_handlers_generic_handler("dmesh.ChannelBench", {"Echo": echo}),)
    )
    # Handled here, so the DPUMesh runtime closes at exit (atexit) after the
    # server stops.
    stop = threading.Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stop.set())
    if tcp:
        server.add_insecure_port(tcp)
        server.start()
    else:
        import_dpumesh().serve(server, None)
    log("CHANNEL_BENCH_SERVER_READY service=%s" % (tcp or os.environ.get("DPUMESH_SERVICE", "")))
    while not stop.wait(1):
        pass
    server.stop(5).wait()
    log("CHANNEL_BENCH_SERVER_CLOSED")
    return 0


class Config:
    """The client's flags; times in nanoseconds."""

    def __init__(self, flags, tcp):
        self.connections = int(flags.get("connections", "1"))
        self.concurrency = int(flags.get("concurrency", "64"))
        self.warmup = parse_duration(flags.get("warmup", "3s"))
        self.duration = parse_duration(flags.get("duration", "10s"))
        self.rpc_timeout = parse_duration(flags.get("rpc-timeout", "5s"))
        self.tcp = tcp
        ip = os.environ.get("DPUMESH_SERVICE_IP")
        port = os.environ.get("DPUMESH_SERVICE_PORT")
        self.service = "%s:%s" % (ip, port)
        if (
            not (tcp or (ip and port))
            or not 1 <= self.connections <= 4
            or self.concurrency < self.connections
            or self.duration <= 0
        ):
            raise ValueError(
                "set DPUMESH_SERVICE_IP/PORT for the client, connections 1..4, "
                "concurrency >= connections, and valid durations"
            )

    def loops_per_connection(self):
        share, extra = divmod(self.concurrency, self.connections)
        return [share + (1 if i < extra else 0) for i in range(self.connections)]


class Connection:
    """A channel on its own connection, and how often it reached READY."""

    def __init__(self, config):
        # A local subchannel pool keeps each channel on its own connection.
        options = [("grpc.use_local_subchannel_pool", 1), ("grpc.enable_retries", 0)]
        if config.tcp:
            self.channel = grpc.insecure_channel(config.tcp, options)
        else:
            self.channel = import_dpumesh().insecure_channel(config.service, options)
        self.echo = self.channel.unary_unary(METHOD)
        self.dials = 0
        self._state = None
        self.channel.subscribe(self._count_dial, try_to_connect=False)

    def _count_dial(self, state):
        if state == grpc.ChannelConnectivity.READY and self._state != state:
            self.dials += 1
        self._state = state

    def preflight(self, index, timeout):
        """Connects with one RPC, before the load."""
        payload = bytes([(index + 1) & 0xFF] * PAYLOAD_BYTES)
        if self.echo(payload, timeout=timeout) != payload:
            raise RuntimeError("payload mismatch")
        # Connectivity callbacks run on their own thread; let READY land.
        settled = time.monotonic() + 1
        while self.dials == 0 and time.monotonic() < settled:
            time.sleep(0.001)


class Load:
    """What the RPC loops share: the window they measure and when they stop."""

    def __init__(self, config):
        self.rpc_timeout = config.rpc_timeout / 1e9
        self.start = time.monotonic_ns() + config.warmup
        self.end = self.start + config.duration
        self.canceled = False
        self.finished = threading.Event()
        self._running = config.concurrency
        self._lock = threading.Lock()

    def loop_finished(self):
        with self._lock:
            self._running -= 1
            if self._running == 0:
                self.finished.set()


class RpcLoop:
    """One closed RPC loop: each completion issues the next call."""

    def __init__(self, loop_id, connection):
        self.id = loop_id
        self.connection = connection
        self.payload = bytearray([(loop_id + 1) & 0xFF] * PAYLOAD_BYTES)
        struct.pack_into("<Q", self.payload, 8, loop_id)
        self.load = None
        self.sequence = 0
        self.request = b""
        self.issued_at = 0
        self.completed = 0
        self.error = None
        self.latencies = []

    def start(self, load):
        self.load = load
        self._issue()

    def _issue(self):
        if self.load.canceled or time.monotonic_ns() >= self.load.end:
            self.load.loop_finished()
            return
        self.sequence += 1
        struct.pack_into("<Q", self.payload, 0, self.sequence)
        self.request = bytes(self.payload)
        self.issued_at = time.monotonic_ns()
        call = self.connection.echo.future(self.request, timeout=self.load.rpc_timeout)
        call.add_done_callback(self._complete)

    def _complete(self, call):
        now = time.monotonic_ns()
        try:
            self._check(call.result())
        except Exception as error:  # noqa: BLE001 - any failure ends the run
            self.error = "worker %d request %d: %s" % (self.id, self.sequence, error)
            self.load.canceled = True
            self.load.loop_finished()
            return
        self.completed += 1
        if self.load.start <= now < self.load.end:
            self.latencies.append(now - self.issued_at)
        self._issue()

    def _check(self, reply):
        if reply != self.request:
            raise RuntimeError(
                "payload mismatch: %d bytes sent, %d received" % (PAYLOAD_BYTES, len(reply))
            )
        if self.connection.dials != 1:
            raise RuntimeError("unexpected reconnect: %d connections" % self.connection.dials)


class Client:
    def __init__(self, config):
        self.config = config
        self.connections = []
        self.loops = []
        self.errors = []
        self.rpc_errors = 0
        self.start = self.end = 0
        self.cpu_percent = self.cpu_sample_seconds = 0.0

    def run(self):
        """Prints the result line; returns the exit status."""
        self._connect()
        if not self.errors:
            self._run_load()
        failures = [loop.error for loop in self.loops if loop.error]
        self.rpc_errors += len(failures)
        self.errors += failures
        for connection in self.connections:
            connection.channel.close()
            if connection.dials != 1:
                self.errors.append("expected one connection per channel, got %d" % connection.dials)
        self._emit_result()
        return 1 if self.errors else 0

    def _connect(self):
        for index in range(self.config.connections):
            connection = Connection(self.config)
            self.connections.append(connection)
            try:
                connection.preflight(index, self.config.rpc_timeout / 1e9)
            except Exception as error:  # noqa: BLE001 - any failure ends the run
                self.rpc_errors += 1
                self.errors.append("connection %d preflight: %s" % (index + 1, error))
                return

    def _run_load(self):
        loops_per_connection = self.config.loops_per_connection()
        log(
            "PREFLIGHT_OK connections=%d concurrency=%s payload=%dB"
            % (self.config.connections, loops_per_connection, PAYLOAD_BYTES)
        )
        for connection, count in zip(self.connections, loops_per_connection):
            for _ in range(count):
                self.loops.append(RpcLoop(len(self.loops), connection))
        load = Load(self.config)
        self.start, self.end = load.start, load.end
        for loop in self.loops:
            loop.start(load)
        self._sample_cpu()
        if not load.finished.wait(load.rpc_timeout + 30):
            self.errors.append("workers still running after the measurement")

    def _sample_cpu(self):
        """Marks the window's start and end on stdout, for a harness to take its
        own samples, and records this process's CPU use between them."""
        sleep_until(self.start)
        start_cpu, started_at = time.process_time(), time.monotonic_ns()
        emit_marker("measure_start", self.start)
        sleep_until(self.end)
        self.cpu_sample_seconds = (time.monotonic_ns() - started_at) / 1e9
        self.cpu_percent = 100 * (time.process_time() - start_cpu) / self.cpu_sample_seconds
        emit_marker("measure_end", self.end)

    def _emit_result(self):
        latencies = sorted(latency for loop in self.loops for latency in loop.latencies)
        if not self.errors and not latencies:
            self.errors.append("no successful RPC completions in measurement window")
        config = self.config
        dials = [connection.dials for connection in self.connections]
        elapsed = (self.end - self.start) / 1e9
        result = {
            "event": "result",
            "ok": not self.errors,
            "connections": config.connections,
            "concurrency": config.concurrency,
            "concurrency_per_conn": config.loops_per_connection(),
            "payload_bytes": PAYLOAD_BYTES,
            "warmup_seconds": config.warmup / 1e9,
            "duration_seconds": config.duration / 1e9,
            "elapsed_secs": elapsed,
            "client_process_cpu_pct": self.cpu_percent,
            "client_cpu_sample_seconds": self.cpu_sample_seconds,
            "measurement_start": wall_time(self.start),
            "measurement_end": wall_time(self.end),
            "completed": len(latencies),
            "total_completed_including_warmup_and_drain": sum(
                loop.completed for loop in self.loops
            ),
            "rpc_errors": self.rpc_errors,
            "native_dials": dials,
            "reconnects": sum(max(0, count - 1) for count in dials),
            "qps": len(latencies) / elapsed if elapsed > 0 else 0,
            "latency_mean_us": sum(latencies) / len(latencies) / 1e3 if latencies else 0,
            "latency_p50_us": percentile(latencies, 0.5),
            "latency_p99_us": percentile(latencies, 0.99),
        }
        if self.errors:
            result["error"] = "\n".join(self.errors)
        emit(result)
        if self.errors:
            log(result["error"])


def percentile(ordered, fraction):
    """Nearest rank, in microseconds."""
    return ordered[math.ceil(fraction * len(ordered)) - 1] / 1e3 if ordered else 0


def main():
    try:
        flags = parse_flags(sys.argv[1:])
        tcp = flags.get("tcp", "")
        mode = flags.get("mode", "client")
        if mode == "server":
            return run_server(tcp)
        if mode != "client":
            raise ValueError("unknown mode " + mode)
        config = Config(flags, tcp)
    except ValueError as error:
        log(error)
        return 2
    return Client(config).run()


if __name__ == "__main__":
    sys.exit(main())
