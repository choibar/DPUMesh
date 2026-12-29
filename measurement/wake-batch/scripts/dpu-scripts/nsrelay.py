#!/usr/bin/env python3
"""nsrelay.py NETNS PORT... (as root): the admin of a DPU proxy that runs in network namespace NETNS (ob-bench-cpns,
DPU_NETNS) for the harness's readers in the DPU's own namespace (run_dpucp.py / run_wake.py: curl 127.0.0.1:27191).
Listens on 127.0.0.1:PORT here, then enters NETNS (os.setns) and relays every connection to 127.0.0.1:PORT there.
start.sh runs it on CPUs 4-15, off the measured CPUs 0-3."""
import os, socket, sys, threading

ns, ports = sys.argv[1], [int(p) for p in sys.argv[2:]]
listeners = []
for p in ports:
    s = socket.socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(('127.0.0.1', p))
    s.listen(64)
    listeners.append((s, p))
fd = os.open(f'/run/netns/{ns}', os.O_RDONLY)
os.setns(fd, os.CLONE_NEWNET)      # connections made from now on (and by threads started later) are in NETNS
os.close(fd)


def pump(a, b):
    try:
        while True:
            d = a.recv(65536)
            if not d:
                break
            b.sendall(d)
    except OSError:
        pass
    finally:
        for x in (a, b):
            try:
                x.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


def serve(s, p):
    while True:
        c, _ = s.accept()
        try:
            u = socket.create_connection(('127.0.0.1', p), timeout=5)
        except OSError:
            c.close()
            continue
        u.settimeout(None)
        threading.Thread(target=pump, args=(c, u), daemon=True).start()
        threading.Thread(target=pump, args=(u, c), daemon=True).start()


print(f'relaying 127.0.0.1:{ports} into namespace {ns}', flush=True)
for s, p in listeners[1:]:
    threading.Thread(target=serve, args=(s, p), daemon=True).start()
serve(*listeners[0])
