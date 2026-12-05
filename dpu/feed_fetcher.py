#!/usr/bin/env python3
r"""The DPU fetches its own feeds from the cluster controller.

With Pods identified by their dedicated host SF (function= records), no
host-side daemon is in the identity path, so none needs to carry feeds either:
this loop asks the controller over node mTLS, installs each signed document
where the runtime reads it (the receiver's write-then-rename), and reports the
DPU's node public key. It interprets nothing; the runtime verifies every
signature, and a refused or failed fetch leaves the last installed document.

The node certificate is the node's (`spiffe://dpumesh.io/node/<node>`), the
identity the controller scopes every answer to.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import ssl
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from feed_receiver import FEEDS, FeedError, held_digest, install_feed, read_node_key  # noqa: E402

# Controller route -> feed name. Bounds and install paths are the receiver's.
ROUTES = {"topology": "/topology.v1", "service-targets": "/service-targets.v1"}


class Controller:
    def __init__(self, base_url: str, ca: Path, certificate: Path, key: Path,
                 timeout: float) -> None:
        if not base_url.startswith("https://"):
            raise FeedError("controller URL must use https")
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.context = ssl.create_default_context(cafile=str(ca))
        self.context.minimum_version = ssl.TLSVersion.TLSv1_3
        self.context.load_cert_chain(str(certificate), str(key))

    def get(self, path: str, bound: int) -> bytes:
        request = urllib.request.Request(f"{self.base_url}{path}",
                                         headers={"Accept": "text/plain"})
        try:
            with urllib.request.urlopen(request, timeout=self.timeout,
                                        context=self.context) as response:
                payload = response.read(bound + 1)
        except (OSError, urllib.error.URLError) as exc:
            raise FeedError(f"fetch {path} failed: {exc}") from exc
        if not payload or len(payload) > bound:
            raise FeedError(f"{path} is empty or over bound")
        return payload

    def report_node(self, node: str, rdma: str, public_key: str) -> None:
        body = json.dumps({"name": node, "rdma": rdma, "dpu_public_key": public_key},
                          separators=(",", ":")).encode("ascii")
        request = urllib.request.Request(f"{self.base_url}/node", data=body, method="POST",
                                         headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=self.timeout,
                                        context=self.context) as response:
                if response.status != 200:
                    raise FeedError("controller refused the node report")
        except (OSError, urllib.error.URLError) as exc:
            raise FeedError(f"node report failed: {exc}") from exc


def once(controller: Controller, root: Path, node: str, rdma: str, node_key: Path) -> None:
    for name, route in ROUTES.items():
        payload = controller.get(route, FEEDS[name][1])
        if held_digest(root, name) != hashlib.sha256(payload).hexdigest():
            install_feed(root, name, payload)
    controller.report_node(node, rdma, read_node_key(node_key))


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--controller", required=True, help="https://host:port of the controller")
    parser.add_argument("--ca", type=Path, required=True, help="CA of the controller's certificate")
    parser.add_argument("--cert", type=Path, required=True, help="node client certificate")
    parser.add_argument("--key", type=Path, required=True, help="node client key")
    parser.add_argument("--node-name", required=True, help="the paired host's Kubernetes node")
    parser.add_argument("--node-rdma", required=True, help="this DPU's peer RDMA ip:port")
    parser.add_argument("--node-public-key", type=Path, default=Path("/etc/dpumesh/node-static.pub"))
    parser.add_argument("--root", type=Path, default=Path("/etc/dpumesh/feeds"))
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--timeout", type=float, default=5.0)
    args = parser.parse_args(argv)
    if not 0.2 <= args.interval <= 300:
        parser.error("--interval must be between 0.2 and 300 seconds")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    controller = Controller(args.controller, args.ca, args.cert, args.key, args.timeout)
    delay, failing = args.interval, False
    while True:
        try:
            once(controller, args.root, args.node_name, args.node_rdma, args.node_public_key)
            if failing:
                print("dpumesh-feed-fetcher: feeds current again", flush=True)
            delay, failing = args.interval, False
        except FeedError as exc:
            print(f"dpumesh-feed-fetcher: {exc}", file=sys.stderr, flush=True)
            delay, failing = min(max(delay * 2.0, 1.0), 30.0), True
        time.sleep(delay)


if __name__ == "__main__":
    sys.exit(main())
