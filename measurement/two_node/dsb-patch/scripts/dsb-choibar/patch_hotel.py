#!/usr/bin/env python3
"""patch_hotel.py SRC_COPY: the one change mesh-bench/dsb-choibar makes to the choibar DeathStarBench fork
(youngmin's hotelres-bench-patches, master 0c51ca2; a copy of hotelReservation/: build.sh). Everything else is the
fork as it is: its service discovery (consul, Service DNS), its seeding, its rate fix.

  tracing    HR_TRACE_B3=1: the trace context in B3 headers, which the mesh proxies read (hotel-src/b3.go), for the
             tracing configurations only. Without the variable the tracer is built exactly as in the fork.
  authority  HR_AUTHORITY_SRV_<SERVICE>=<Service DNS name>:<port>: a gRPC client's calls to srv-<service> carry the
             name of the Service they go to instead of "srv-<service>" (hotel-src/authority.go), so Istio's sidecar
             routes them as the Service's (user, 2026-11-12). Without the variables the dialer is the fork's.
Each edit must match exactly once, or the script stops."""
import os, re, shutil, sys

SRC = sys.argv[1]
HERE = os.path.dirname(os.path.abspath(__file__))


def edit(path, pattern, repl, count):
    p = f'{SRC}/{path}'
    s = open(p).read()
    out, n = re.subn(pattern, repl, s, flags=re.M)
    assert n == count, f'{path}: {n} matches of {pattern!r}, expected {count}'
    open(p, 'w').write(out)
    print(f'{path}: {n} edit(s)')


shutil.copy(f'{HERE}/hotel-src/b3.go', f'{SRC}/tracing/b3.go')
edit('tracing/tracer.go', r'^\ttracer, _, err := cfg\.NewTracer\(\)$',
     '\tvar b3opts []config.Option\n\tif os.Getenv("HR_TRACE_B3") == "1" {\n'
     '\t\tb3opts = append(b3opts, config.Injector(opentracing.HTTPHeaders, b3{}), config.Extractor(opentracing.HTTPHeaders, b3{}))\n\t}\n'
     '\ttracer, _, err := cfg.NewTracer(b3opts...)', 1)
# authority
shutil.copy(f'{HERE}/hotel-src/authority.go', f'{SRC}/dialer/authority.go')
edit('dialer/dialer.go', r'^\tconn, err := grpc\.Dial\(name, dialopts\.\.\.\)$',
     '\tif o := authority(name); o != nil {\n\t\tdialopts = append(dialopts, o)\n\t}\n\tconn, err := grpc.Dial(name, dialopts...)', 1)
print('patched', SRC)
