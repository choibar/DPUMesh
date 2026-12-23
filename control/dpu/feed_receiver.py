#!/usr/bin/env python3
r"""Installs the signed feeds the paired host's agent (control/host/dpumeshd.py) delivers,
and hands that agent the DPU's node public key.

It authenticates nothing: every feed is signed and its consumer refuses what it
cannot verify. It bounds each payload, writes only the feed files below, and
installs by rename, so a consumer polling a file never sees part of one.

One feed per connection:

    > DMESHFEED1 <feed-name> <length> <sha256-hex>\n
    < have | send | refused <reason>
    > <length bytes>                        (only after `send`)
    < ok <feed-name> <length> | refused <reason>

`have` means the installed document already has that digest. The sender keeps no
memory of what it delivered, so either end recovers from a restart.

The public key, on its own connection:

    > DMESHNODE1\n
    < key <hex64> | refused <reason>

This program is one file on purpose: deployments copy it alone.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import re
import socket
import socketserver
import sys
from pathlib import Path
from typing import NamedTuple

FEED_MAGIC = "DMESHFEED1"
NODE_KEY_MAGIC = "DMESHNODE1"
MAX_HEADER_BYTES = 160
HEX64_RE = re.compile(r"[0-9a-f]{64}")


class Feed(NamedTuple):
    file_name: str  # below the feed directory; also the controller's route
    max_bytes: int


FEEDS = {
    "topology": Feed("topology.v1", 16 * 1024 * 1024),
    "service-targets": Feed("service-targets.v1", 1024 * 1024),
}


class FeedError(RuntimeError):
    pass


def read_node_key(path: Path) -> str:
    """The DPU's static handshake public key, as 64 hex characters."""
    try:
        key = path.read_bytes().decode("ascii", "replace").strip()
    except OSError as exc:
        raise FeedError("no node credential") from exc
    if HEX64_RE.fullmatch(key) is None:
        raise FeedError("malformed node credential")
    return key


def installed_digest(path: Path) -> str | None:
    """Read back from the file, not remembered, so it survives a restart."""
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return None


def install_feed(path: Path, payload: bytes) -> None:
    """Write beside `path`, then rename over it."""
    path.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.new")
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_CLOEXEC | os.O_NOFOLLOW
    with os.fdopen(os.open(temporary, flags, 0o644), "wb") as file:
        file.write(payload)
        file.flush()
        os.fsync(file.fileno())
    os.chmod(temporary, 0o644)
    os.replace(temporary, path)


def read_exactly(connection: socket.socket, count: int) -> bytes:
    payload = bytearray()
    while len(payload) < count:
        chunk = connection.recv(min(count - len(payload), 1 << 16))
        if not chunk:
            raise FeedError("payload truncated")
        payload += chunk
    return bytes(payload)


def read_header(connection: socket.socket) -> str:
    """One line of at most MAX_HEADER_BYTES."""
    line = bytearray()
    while len(line) < MAX_HEADER_BYTES:
        byte = connection.recv(1)
        if not byte:
            raise FeedError("header truncated")
        if byte == b"\n":
            try:
                return line.decode("ascii")
            except UnicodeDecodeError as exc:
                raise FeedError("malformed header") from exc
        line += byte
    raise FeedError("header over bound")


def parse_feed_header(header: str) -> tuple[str, int, str]:
    """The feed name, payload length and payload digest."""
    try:
        magic, name, length, digest = header.split(" ")
    except ValueError as exc:
        raise FeedError("malformed header") from exc
    if magic != FEED_MAGIC:
        raise FeedError("unknown framing")
    if name not in FEEDS:
        raise FeedError("unknown feed")
    if not length.isdigit():
        raise FeedError("malformed length")
    if not 1 <= int(length) <= FEEDS[name].max_bytes:
        raise FeedError("over bound")
    if HEX64_RE.fullmatch(digest) is None:
        raise FeedError("malformed digest")
    return name, int(length), digest


class Handler(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        self.request.settimeout(self.server.request_timeout_seconds)
        try:
            header = read_header(self.request)
            if header == NODE_KEY_MAGIC:
                self.reply(f"key {read_node_key(self.server.node_key_path)}")
            else:
                self.receive_feed(*parse_feed_header(header))
        except (FeedError, OSError, ValueError) as exc:
            reason = str(exc).replace("\n", " ")[:64] or "refused"
            print(f"dpumesh-feed-receiver: refused: {reason}", file=sys.stderr, flush=True)
            self.reply(f"refused {reason}")

    def reply(self, line: str) -> None:
        try:
            self.request.sendall(f"{line}\n".encode("ascii", "replace"))
        except OSError:
            pass  # the sender is gone; it delivers again on its next connection

    def receive_feed(self, name: str, length: int, digest: str) -> None:
        path = self.server.feed_directory / FEEDS[name].file_name
        if installed_digest(path) == digest:
            self.reply("have")
            return
        self.reply("send")
        payload = read_exactly(self.request, length)
        if hashlib.sha256(payload).hexdigest() != digest:
            raise FeedError("payload does not match its digest")
        install_feed(path, payload)
        print(f"dpumesh-feed-receiver: installed {name} ({length} bytes)", flush=True)
        self.reply(f"ok {name} {length}")


class Receiver(socketserver.TCPServer):
    allow_reuse_address = True

    def __init__(self, args: argparse.Namespace) -> None:
        self.feed_directory = args.root
        self.request_timeout_seconds = args.timeout
        self.node_key_path = args.node_public_key
        super().__init__((args.bind, args.port), Handler)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    # The management interface is reachable only from the paired host.
    parser.add_argument("--bind", default="192.168.100.2")
    parser.add_argument("--port", type=int, default=4788)
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument(
        "--node-public-key",
        type=Path,
        default=Path("/etc/dpumesh/node-static.pub"),
        help="the DPU static handshake public key",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=Path("/etc/dpumesh/feeds"),
        help="where the feeds are installed (the runtime's DPUMESH_TOPOLOGY_FILE dir)",
    )
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("--port out of range")
    if args.timeout <= 0:
        parser.error("--timeout must be positive")
    return args


def main() -> int:
    args = parse_args()
    args.root.mkdir(mode=0o755, parents=True, exist_ok=True)
    with Receiver(args) as receiver:
        print(
            f"dpumesh-feed-receiver: listening on {args.bind}:{args.port} "
            f"feeds={','.join(sorted(FEEDS))}",
            flush=True,
        )
        receiver.serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
