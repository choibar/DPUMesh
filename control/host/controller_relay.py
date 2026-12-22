"""What the host carries between the cluster controller and its DPU, which has
no node certificate of its own: signed feeds down, the DPU's node key up, and a
byte tunnel to the controller. Nothing here interprets what it carries."""

from __future__ import annotations

import hashlib
import select
import socket
import sys
import threading
import urllib.parse

from control.controller.client import ControllerClient
from control.dpu.feed_receiver import FEED_MAGIC, FEEDS, HEX64_RE, NODE_KEY_MAGIC
from control.host.channel_slots import SlotRegistry


def read_reply(connection: socket.socket) -> str:
    return connection.recv(128).decode("ascii", "replace").strip()


def deliver_feed(
    address: tuple[str, int], name: str, payload: bytes, timeout_seconds: float
) -> None:
    digest = hashlib.sha256(payload).hexdigest()
    with socket.create_connection(address, timeout=timeout_seconds) as connection:
        connection.sendall(f"{FEED_MAGIC} {name} {len(payload)} {digest}\n".encode("ascii"))
        reply = read_reply(connection)
        if reply == "have":
            return
        if reply != "send":
            raise RuntimeError(f"DPU refused {name}: {reply or 'no reply'}")
        connection.sendall(payload)
        reply = read_reply(connection)
    if not reply.startswith("ok "):
        raise RuntimeError(f"DPU failed to install {name}: {reply or 'no reply'}")


def fetch_dpu_public_key(address: tuple[str, int], timeout_seconds: float) -> str:
    with socket.create_connection(address, timeout=timeout_seconds) as connection:
        connection.sendall(f"{NODE_KEY_MAGIC}\n".encode("ascii"))
        reply = read_reply(connection)
    key = reply.removeprefix("key ")
    if key == reply or HEX64_RE.fullmatch(key) is None:
        raise RuntimeError("DPU returned no canonical node public key")
    return key


class FeedRelay:
    def __init__(
        self,
        *,
        controller: ControllerClient,
        registry: SlotRegistry,
        dpu_address: tuple[str, int],
        node_name: str,
        node_rdma_address: str,
        interval_seconds: float,
        timeout_seconds: float,
        stop: threading.Event,
    ) -> None:
        self.controller = controller
        self.registry = registry
        self.dpu_address = dpu_address
        self.node_name = node_name
        self.node_rdma_address = node_rdma_address
        self.interval_seconds = interval_seconds
        self.timeout_seconds = timeout_seconds
        self.stop = stop

    def relay_once(self) -> None:
        payloads = {
            name: self.controller.get(f"/{feed.file_name}", feed.max_bytes)
            for name, feed in FEEDS.items()
        }
        for name, payload in payloads.items():
            deliver_feed(self.dpu_address, name, payload, self.timeout_seconds)
        dpu_public_key = fetch_dpu_public_key(self.dpu_address, self.timeout_seconds)
        self.controller.report_node(self.node_name, self.node_rdma_address, dpu_public_key)

    def run(self) -> None:
        delay_seconds = self.interval_seconds
        while not self.stop.is_set():
            try:
                self.relay_once()
                self.registry.set_feed_ready(True)
                delay_seconds = self.interval_seconds
            except Exception as exc:
                self.registry.set_feed_ready(False)
                print(
                    f"dpumeshd: DPU/controller readiness failed: {exc}",
                    file=sys.stderr,
                    flush=True,
                )
                delay_seconds = min(max(delay_seconds * 2.0, 1.0), 30.0)
            self.stop.wait(delay_seconds)


def relay_bytes(left: socket.socket, right: socket.socket) -> None:
    """Copy both directions until either side closes."""
    peers = {left: right, right: left}
    while True:
        readable, _, _ = select.select(peers, [], [], 5.0)
        for source in readable:
            data = source.recv(65536)
            if not data:
                return
            peers[source].sendall(data)


class ControllerTunnel:
    """Lets the DPU reach the controller; the far hop is this node's mTLS."""

    def __init__(
        self, listen_address: tuple[str, int], controller: ControllerClient, stop: threading.Event
    ) -> None:
        url = urllib.parse.urlparse(controller.base_url)
        if url.hostname is None:
            raise RuntimeError("controller URL has no host")
        self.controller_host = url.hostname
        self.controller_port = url.port or 443
        self.tls_context = controller.tls_context
        self.listen_address = listen_address
        self.stop = stop
        self.capacity = threading.BoundedSemaphore(16)

    def _serve(self, incoming: socket.socket) -> None:
        try:
            address = (self.controller_host, self.controller_port)
            with incoming, socket.create_connection(address, timeout=5.0) as connection:
                with self.tls_context.wrap_socket(
                    connection, server_hostname=self.controller_host
                ) as outgoing:
                    incoming.settimeout(None)
                    outgoing.settimeout(None)
                    relay_bytes(incoming, outgoing)
        except OSError as exc:
            print(f"dpumeshd: controller tunnel failed: {exc}", file=sys.stderr, flush=True)
        finally:
            self.capacity.release()

    def run(self) -> None:
        with socket.create_server(self.listen_address, backlog=64) as listener:
            listener.settimeout(1.0)
            while not self.stop.is_set():
                try:
                    incoming, _ = listener.accept()
                except socket.timeout:
                    continue
                if not self.capacity.acquire(blocking=False):
                    incoming.close()
                    continue
                threading.Thread(target=self._serve, args=(incoming,), daemon=True).start()
