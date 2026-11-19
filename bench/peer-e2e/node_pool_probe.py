#!/usr/bin/env python3
"""Send one verified 64B gRPC echo over a prewarmed native node-H2 lane.

Run on the source DPU. Requires DPUMESH_NODE_POOL_FIXTURE=1 on both runtime
workers and a registered native channel-bench Host server on the destination.
The local fixture deliberately uses development policy; this is a transport test.
"""
import argparse
import json
import socket
import uuid


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--peer", required=True)
    parser.add_argument("--source-uid", type=uuid.UUID, required=True)
    parser.add_argument("--destination-uid", type=uuid.UUID, required=True)
    parser.add_argument("--port", type=int, default=50051)
    args = parser.parse_args()
    if not 0 < args.port < 65536 or any(c.isspace() for c in args.peer):
        parser.error("invalid peer/port")
    command = f"{args.peer} {args.source_uid} {args.destination_uid} {args.port}\n"
    with socket.create_connection(("127.0.0.1", 17270), timeout=15) as connection:
        connection.sendall(command.encode("ascii"))
        result = connection.makefile("rb").readline(1024).decode("ascii").strip()
    if not result.startswith("PASS "):
        raise SystemExit("node-pool fixture RPC failed: " + repr(result))
    print(json.dumps({"result": result, "peer": args.peer,
                      "source_uid": str(args.source_uid), "destination_uid": str(args.destination_uid)}))


if __name__ == "__main__":
    main()
