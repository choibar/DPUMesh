#!/usr/bin/env python3
"""Lets a proxy in a network namespace reach ports of the DPU's own loopback, where linkerd-cp.sh forwards
the control plane. Started inside the namespace, as root:  relay.py <port>...
It listens there and connects from the namespace of process 1."""
import asyncio, ctypes, os, socket, sys


async def copy(reader, writer):
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    except ConnectionError:
        pass
    finally:
        writer.close()


async def main(listeners):
    def handler(port):
        async def handle(reader, writer):
            try:
                there = await asyncio.open_connection("127.0.0.1", port)
            except OSError:
                return writer.close()
            await asyncio.gather(copy(reader, there[1]), copy(there[0], writer))
        return handle
    servers = [await asyncio.start_server(handler(l.getsockname()[1]), sock=l) for l in listeners]
    await asyncio.gather(*(s.serve_forever() for s in servers))


sockets = [socket.create_server(("127.0.0.1", int(port))) for port in sys.argv[1:]]
libc = ctypes.CDLL(None, use_errno=True)
if libc.setns(os.open("/proc/1/ns/net", os.O_RDONLY), 0):
    raise OSError(ctypes.get_errno(), "setns")
asyncio.run(main(sockets))
