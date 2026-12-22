#!/usr/bin/env python3
"""Host agent of DPUmesh: one root process per node.

It hands channel slots to containers (channel_slots.py), seals the identity of
the processes that connect through them (native_registration.py, checked by
workload_verifier.py under the rules of workload_identity.py and sealed under
the paired DPU's control session, dpu_control.py), and carries signed feeds
from the cluster controller to the DPU (controller_relay.py). A slot is usable
only while both the feeds and the control session are live.
"""

from __future__ import annotations

import argparse
import fcntl
import os
import re
import secrets
import signal
import sys
import threading
from pathlib import Path

from control.controller.client import ControllerClient
from control.host.channel_slots import MAX_SLOTS, DevicePlugin, PluginServer, SlotRegistry
from control.host.controller_relay import ControllerTunnel, FeedRelay
from control.host.dpu_control import DPUControl
from control.host.native_registration import RegistrationServer
from control.host.workload_identity import is_ipv4
from control.host.workload_verifier import WorkloadVerifier

DNS_LABEL = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
NODE_NAME_RE = re.compile(rf"{DNS_LABEL}(?:\.{DNS_LABEL})*")


class Daemon:
    def __init__(self, args: argparse.Namespace) -> None:
        self.stop = threading.Event()
        # Names this daemon's lifetime in every identity it seals.
        self.incarnation = secrets.token_bytes(16)
        self.runtime_lock = self._lock_runtime_directory(args.runtime_dir)
        args.slot_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
        os.chmod(args.slot_dir, 0o755)
        self.registry = SlotRegistry(args.slots, args.slot_dir)
        self.control = DPUControl(
            (args.dpu_feed_host, args.local_control_port),
            args.local_server_name,
            args.local_ca,
            args.controller_cert,
            args.controller_key,
        )
        self.verifier = WorkloadVerifier(
            api_server=args.kube_api,
            ca=args.kube_ca,
            certificate=args.kube_cert,
            key=args.kube_key,
            node_name=args.node_name,
            cluster_id=args.cluster_id,
            podresources_socket=args.podresources_socket,
            daemon_incarnation=self.incarnation,
            stop=self.stop,
        )
        self.registration = RegistrationServer(
            registry=self.registry,
            verifier=self.verifier,
            control=self.control,
            request_timeout_seconds=args.request_timeout,
            stop=self.stop,
        )
        self.plugin = PluginServer(
            DevicePlugin(self.registry, args.pci_addr, args.library_mount),
            args.device_plugin_dir,
            self.stop,
        )
        controller = ControllerClient(
            args.controller_url,
            args.controller_ca,
            args.controller_cert,
            args.controller_key,
            args.controller_timeout,
        )
        self.feed_relay = FeedRelay(
            controller=controller,
            registry=self.registry,
            dpu_address=(args.dpu_feed_host, args.dpu_feed_port),
            node_name=args.node_name,
            node_rdma_address=args.node_rdma_addr,
            interval_seconds=args.feed_interval,
            timeout_seconds=args.feed_timeout,
            stop=self.stop,
        )
        self.loops = [self._keep_control_session, self.plugin.run, self.feed_relay.run]
        if args.scope_listen_port:
            tunnel_address = (args.scope_listen_address, args.scope_listen_port)
            self.loops.append(ControllerTunnel(tunnel_address, controller, self.stop).run)

    @staticmethod
    def _lock_runtime_directory(directory: Path):
        """The open lock file; the lock lives as long as it does."""
        directory.mkdir(mode=0o755, parents=True, exist_ok=True)
        lock_file = (directory / "runtime.lock").open("a")
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("another runtime owns this host's channel sockets") from exc
        return lock_file

    def _keep_control_session(self) -> None:
        while not self.stop.is_set():
            try:
                self.control.connect()
                self.control.ping()
                self.registry.set_control_ready(True)
            except Exception as exc:
                print(f"dpumeshd: local control unavailable: {exc}", file=sys.stderr, flush=True)
                self.control.close()
                self.registry.set_control_ready(False)
            self.stop.wait(2)

    def run(self) -> None:
        if os.geteuid() != 0:
            raise RuntimeError("dpumeshd must start as root")
        self.verifier.start()
        self.registration.start()
        for loop in self.loops:
            threading.Thread(target=loop, daemon=True).start()
        print(
            f"dpumeshd: local runtime started incarnation={self.incarnation.hex()} "
            f"slots={len(self.registry.slots)}",
            flush=True,
        )
        self.stop.wait()

    def close(self) -> None:
        self.registry.set_feed_ready(False)
        self.stop.set()
        self.plugin.close()
        self.control.close()
        self.registration.close()


def is_ipv4_endpoint(value: str) -> bool:
    address, _, port = value.partition(":")
    return is_ipv4(address) and port.isdigit() and 0 < int(port) <= 65535


def library_mount(value: str) -> tuple[str, str]:
    """HOST[:CONTAINER], the container path defaulting to the host's."""
    host_path, _, container_path = value.partition(":")
    return host_path, container_path or host_path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--node-name", required=True)
    parser.add_argument("--slots", type=int, default=8)
    parser.add_argument("--runtime-dir", type=Path, default=Path("/run/dpumesh"))
    parser.add_argument("--slot-dir", type=Path, default=Path("/run/dpumesh/slots"))
    parser.add_argument(
        "--device-plugin-dir", type=Path, default=Path("/var/lib/kubelet/device-plugins")
    )
    parser.add_argument(
        "--podresources-socket",
        type=Path,
        default=Path("/var/lib/kubelet/pod-resources/kubelet.sock"),
    )
    parser.add_argument("--request-timeout", type=float, default=10.0)

    parser.add_argument("--pci-addr", default="", help="the Comch function each channel opens")
    parser.add_argument(
        "--library-mount",
        type=library_mount,
        action="append",
        default=[],
        metavar="HOST[:CONTAINER]",
        help="read-only mount given with each channel (DOCA runtime, libdpumesh)",
    )

    parser.add_argument("--controller-url", required=True)
    parser.add_argument("--controller-ca", type=Path, required=True)
    parser.add_argument("--controller-cert", type=Path, required=True)
    parser.add_argument("--controller-key", type=Path, required=True)
    parser.add_argument("--controller-timeout", type=float, default=5.0)

    parser.add_argument("--dpu-feed-host", required=True)
    parser.add_argument("--dpu-feed-port", type=int, default=4788)
    parser.add_argument("--node-rdma-addr", required=True)
    parser.add_argument("--feed-interval", type=float, default=2.0)
    parser.add_argument("--feed-timeout", type=float, default=10.0)
    parser.add_argument("--scope-listen-address", default="192.168.100.1")
    parser.add_argument(
        "--scope-listen-port", type=int, default=28089, help="controller tunnel; 0 for none"
    )

    parser.add_argument("--local-control-port", type=int, default=4791)
    parser.add_argument("--local-server-name", default=os.getenv("DPUMESH_LOCAL_SERVER_NAME", ""))
    parser.add_argument("--local-ca", type=Path, default=Path("/etc/dpumesh/tls/controller-ca.crt"))

    parser.add_argument("--cluster-id", default=os.getenv("DPUMESH_CLUSTER_ID", "dpumesh-test"))
    parser.add_argument("--kube-api", default=os.getenv("DPUMESH_KUBE_API", ""))
    parser.add_argument("--kube-ca", type=Path, default=Path("/etc/dpumesh/kube/ca.crt"))
    parser.add_argument("--kube-cert", type=Path, default=Path("/etc/dpumesh/kube/client.crt"))
    parser.add_argument("--kube-key", type=Path, default=Path("/etc/dpumesh/kube/client.key"))
    args = parser.parse_args()

    if not args.kube_api or not args.local_server_name:
        parser.error("registration requires --kube-api and --local-server-name")
    if NODE_NAME_RE.fullmatch(args.node_name) is None or len(args.node_name) > 253:
        parser.error("--node-name must be a DNS subdomain of at most 253 bytes")
    if not 1 <= args.slots <= MAX_SLOTS:
        parser.error(f"--slots must be between 1 and {MAX_SLOTS}")
    if not 1 <= args.dpu_feed_port <= 65535:
        parser.error("--dpu-feed-port out of range")
    if not is_ipv4_endpoint(args.node_rdma_addr):
        parser.error("--node-rdma-addr must be canonical IPv4:PORT")
    if not 0 <= args.scope_listen_port <= 65535:
        parser.error("--scope-listen-port out of range")
    if (
        min(args.controller_timeout, args.feed_interval, args.feed_timeout, args.request_timeout)
        <= 0
    ):
        parser.error("timeouts and --feed-interval must be positive")
    return args


def main() -> int:
    args = parse_args()
    daemon = None
    try:
        daemon = Daemon(args)
        for signal_number in (signal.SIGTERM, signal.SIGINT):
            signal.signal(signal_number, lambda _signal, _frame: daemon.stop.set())
        daemon.run()
    except (RuntimeError, OSError) as exc:
        print(f"dpumeshd: fatal: {exc}", file=sys.stderr)
        return 1
    finally:
        if daemon is not None:
            daemon.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
