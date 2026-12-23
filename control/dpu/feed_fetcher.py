#!/usr/bin/env python3
"""The DPU fetches its own feeds from the cluster controller.

With Pods identified by their host SF (function= records), no host agent is in
the identity path and none carries feeds. This loop asks the controller over the
node's mTLS certificate, installs each signed feed where the runtime reads it,
and reports the DPU's node public key. It verifies nothing: the runtime checks
every signature. A failed fetch leaves the last installed feed.
"""

from __future__ import annotations

import argparse
import hashlib
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from control.controller.client import ControllerClient, ControllerUnavailable  # noqa: E402
from control.dpu.feed_receiver import (  # noqa: E402
    FEEDS,
    FeedError,
    install_feed,
    installed_digest,
    read_node_key,
)


def update_feeds(controller: ControllerClient, args: argparse.Namespace) -> None:
    for feed in FEEDS.values():
        payload = controller.get(f"/{feed.file_name}", feed.max_bytes)
        path = args.root / feed.file_name
        if installed_digest(path) != hashlib.sha256(payload).hexdigest():
            install_feed(path, payload)
    controller.report_node(args.node_name, args.node_rdma, read_node_key(args.node_public_key))


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--controller", required=True, help="https://host:port of the controller")
    parser.add_argument("--ca", type=Path, required=True, help="CA of the controller's certificate")
    parser.add_argument("--cert", type=Path, required=True, help="node client certificate")
    parser.add_argument("--key", type=Path, required=True, help="node client key")
    parser.add_argument("--node-name", required=True, help="the paired host's Kubernetes node")
    parser.add_argument("--node-rdma", required=True, help="this DPU's peer RDMA ip:port")
    parser.add_argument(
        "--node-public-key", type=Path, default=Path("/etc/dpumesh/node-static.pub")
    )
    parser.add_argument("--root", type=Path, default=Path("/etc/dpumesh/feeds"))
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--timeout", type=float, default=5.0)
    args = parser.parse_args()
    if not 0.2 <= args.interval <= 300:
        parser.error("--interval must be between 0.2 and 300 seconds")
    return args


def main() -> int:
    args = parse_args()
    controller = ControllerClient(args.controller, args.ca, args.cert, args.key, args.timeout)
    delay_seconds, is_failing = args.interval, False
    while True:
        try:
            update_feeds(controller, args)
            if is_failing:
                print("dpumesh-feed-fetcher: feeds current again", flush=True)
            delay_seconds, is_failing = args.interval, False
        except (ControllerUnavailable, FeedError, OSError) as exc:
            print(f"dpumesh-feed-fetcher: {exc}", file=sys.stderr, flush=True)
            delay_seconds, is_failing = min(max(delay_seconds * 2.0, 1.0), 30.0), True
        time.sleep(delay_seconds)


if __name__ == "__main__":
    sys.exit(main())
