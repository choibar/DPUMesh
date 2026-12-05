#!/usr/bin/env python3
"""pcost_split.py RES_DIR APP OUT_CSV: a point's host CPU split by what it is spent on (user goal 2026-11-20, item 1).

RES_DIR is one application's folder of chain-t1.sh (results/pcost-20261120-noc6/ob or /dsb): <cfg>/rep1/r<rate>/ for
the sidecar and Cilium configurations, amb-wp-mid{,2}/<cfg>/rep1/r<rate> (waypoint 1 x 8, used at 500 req/s) and
amb-wp-hi{,2}/<cfg>/rep1/r<rate> (2 x 4, used at 1,000 and 2,000 req/s) for ambient.

Every point has its CPU window (2.5-10 s, no profiler running) and, after it, a perf record of all CPUs (10-14.5 s,
cycles, 499 Hz, call graphs). The measured cores of the window are split by the perf shares of the same group:

  measured (CPU window, cgroups / /proc/stat)       split by perf (overhead/classify.py buckets)
  app containers (incl. redis / databases)  ->  host application (app user code), RPC (the app's gRPC / HTTP/2 /
                                                protobuf library frames, where symbols exist), host kernel (any kernel
                                                frame at the leaf: syscalls, TCP/IP, loopback/veth, netfilter, scheduler)
  mesh proxies (sidecar, ztunnel, waypoint, ->  networking + kernel (kernel leaf), L7 protocol parsing (HTTP/2 codec,
  cilium-envoy)                                 stream handling), policy enforcement (routing, LB, retry/timeout, rate
                                                limit, authz) and telemetry (metrics, tracing, access log), mTLS (TLS
                                                handshake and record crypto), proxy runtime (event loop, buffers,
                                                allocation, everything else)
  kernel work charged to no cgroup            ->  kept as is: network softirq on idle CPUs / ksoftirqd (overhead/hostdp.py)
  management                                  ->  mesh agents (cilium-agent, istio-cni; summary meshctl_cores) and the
                                                rest (containerd, kubelet, Kubernetes control plane)
host = /proc/stat busy minus the login sessions (user.slice) = the sum of all of the above.
Writes OUT_CSV (one row per point; every value in cores, unrounded) and prints a table."""
import csv, glob, gzip, json, os, re, shutil, sys, tempfile

MB = '/home/jukebox/microservices-demo/mesh-bench'
sys.path.insert(0, f'{MB}/overhead')
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))     # the copies of overhead/classify.py, hostdp.py here win
import classify, hostdp  # noqa: E402
import gosym  # noqa: E402

# GOSYM_BIN=<dir with the services' binaries>: hotelReservation's Go binaries carry no symbol table, so perf prints
# their frames as [unknown]; the frames are named from each binary's own function table (gosym.py) before classifying,
# so the app's gRPC / HTTP/2 / protobuf frames (classify.GOGRPC) are found. The raw perf.txt.gz is not changed.
GOSYM_BIN = os.environ.get('GOSYM_BIN')
_TABLES = {}
_GOFRAME = re.compile(r'^(\s+)([0-9a-f]+)\s+\[unknown\]\s+\((/go/bin/([^)/]+))\)$')


def go_table(name):
    if name not in _TABLES:
        p = f'{GOSYM_BIN}/{name}'
        _TABLES[name] = gosym.Table(p) if os.path.exists(p) else None
    return _TABLES[name]


def classify_gosym(d):
    """classify.classify on a copy of the point's perf text whose Go frames are named; buckets.json gets 'gosym'"""
    t = tempfile.mkdtemp(prefix='gosym-')
    try:
        shutil.copy(f'{d}/meta.json', t)
        named = total = 0
        with gzip.open(f'{d}/perf.txt.gz', 'rt', errors='replace') as fi, gzip.open(f'{t}/perf.txt.gz', 'wt', compresslevel=1) as fo:
            for line in fi:
                m = _GOFRAME.match(line.rstrip('\n'))
                if m:
                    total += 1
                    tab = go_table(m.group(4))
                    fn = tab.lookup(int(m.group(2), 16)) if tab else None
                    if fn:
                        named += 1
                        line = f'{m.group(1)}{m.group(2)} {fn} ({m.group(3)})\n'
                fo.write(line)
        classify.classify(t)
        b = json.load(open(f'{t}/buckets.json'))
        b['gosym'] = {'go_frames': total, 'named': named}
        json.dump(b, open(f'{d}/buckets.json', 'w'), indent=1)
    finally:
        shutil.rmtree(t, ignore_errors=True)

AMB = {500: ('amb-wp-mid', 'amb-wp-mid2'), 1000: ('amb-wp-hi', 'amb-wp-hi2'), 2000: ('amb-wp-hi', 'amb-wp-hi2'),
       250: ('amb-wp-mid', 'amb-wp-mid2')}
CFGS = [('No sidecar', 'N0-nosidecar'), ('Linkerd', 'L2-l7'), ('Linkerd', 'L2all-all'), ('Istio sidecar', 'I2-l7'),
        ('Istio sidecar', 'I2all-all'), ('Istio ambient', 'A2-l7'), ('Istio ambient', 'A2all-all'),
        ('Cilium', 'C2-l7'), ('Cilium', 'C2all-all')]
COLS = ['host_app', 'rpc', 'host_kernel', 'mesh_kernel', 'l7_parsing', 'policy', 'telemetry', 'mtls', 'proxy_runtime',
        'proxy_nosym', 'kernel_nocg', 'mesh_agents', 'mgmt_other']
# cilium-envoy ships without symbols: its user time cannot be split, it is proxy_nosym (perf: [unknown] frames)


def point_dir(res, cfg, rate):
    if cfg.startswith('A'):
        mid, mid2 = AMB[rate]
        d = f'{res}/{mid2 if cfg == "A2all-all" else mid}/{cfg}/rep1/r{rate}'
    else:
        d = f'{res}/{cfg}/rep1/r{rate}'
    return d if os.path.exists(f'{d}/summary.json') else None


# The app's user time: RPC or application, by the frame nearest the leaf that is not generic. classify.py marks a
# sample RPC when ANY frame of its stack is in a gRPC/HTTP2/protobuf library; but in a gRPC server every handler runs
# under grpc.(*Server).processUnaryRPC, so all of the application's own work would count as RPC. Here the first frame
# from the leaf that is not language runtime / standard library / libc decides: gRPC, HTTP/2, protobuf (incl. generated
# *.pb code) -> RPC; anything else (the service's code, an interpreter running it, JIT code without symbols) -> app.
RPC_SYM = re.compile(r'^(google\.golang\.org/grpc|golang\.org/x/net/http2|google\.golang\.org/protobuf|github\.com/golang/protobuf'
                     r'|grpc_core::|grpc_chttp2|grpc_|_grpc_|hpack|tsi_)|/proto\.|/pb\.|\.pb\.')
RPC_DSO = re.compile(r'cygrpc|libgrpc|grpc_|_grpc|grpcio')
GENERIC_SYM = re.compile(r'^(runtime\.|internal/|sync\.|sync/|syscall\.|reflect\.|strconv\.|bytes\.|strings\.|unicode|math'
                         r'|sort\.|errors\.|context\.|time\.|io\.|bufio\.|os\.|net\.|golang\.org/x/sys|aeshash|memeqbody'
                         r'|indexbytebody|cmpbody|gogo|gcWriteBarrier|type:|go:|__memmove|__memcpy|__memset|__memcmp|memcpy|memmove'
                         r'|memset|malloc|free|_int_|__libc|__GI_|pthread_|__lll|clock_gettime|__vdso)')
GENERIC_DSO = re.compile(r'(libc\.so|libc-|ld-linux|libpthread|\[vdso\]|libstdc\+\+|libm\.so|libgcc|libjemalloc|libtcmalloc)')


def app_rpc(d):
    """cycles of the app containers' user-leaf samples: (rpc, app)"""
    meta = json.load(open(f'{d}/meta.json'))
    by_scope = {os.path.basename(c['cgroup']): c for c in meta['containers'].values()}
    rpc = app = 0
    cur = None

    def flush(smp):
        nonlocal rpc, app
        if not smp:
            return
        hdr, frames = smp
        m = re.search(r'(cri-containerd-[0-9a-f]+\.scope)', hdr['rest'])
        c = by_scope.get(m.group(1)) if m else None
        if not c or c['role'] == 'sidecar' or not frames or frames[0][2].startswith('[kernel'):
            return
        per = int(hdr['period'])
        for addr, sym, dso in frames:
            if dso.startswith('[kernel'):
                continue
            fm = re.match(r'^/go/bin/([^/]+)$', dso)
            if sym == '[unknown]' and fm and GOSYM_BIN:
                tab = go_table(fm.group(1))
                sym = (tab.lookup(int(addr, 16)) if tab else None) or sym
            if RPC_SYM.search(sym) or RPC_DSO.search(dso):
                rpc += per
                return
            if GENERIC_SYM.match(sym) or GENERIC_DSO.search(dso):
                continue
            break
        app += per

    with gzip.open(f'{d}/perf.txt.gz', 'rt', errors='replace') as f:
        for line in f:
            if not line.strip():
                flush(cur); cur = None
                continue
            m = classify.HDR.match(line)
            if m and not line.startswith(('\t', ' ')):
                flush(cur)
                cur = (m.groupdict(), [])
                continue
            fm = classify.FRAME.match(line)
            if fm and cur:
                cur[1].append((fm.group(1), fm.group(2), fm.group(3)))
        flush(cur)
    return rpc, app


def split(d):
    s = json.load(open(f'{d}/summary.json'))
    snap = json.load(open(f'{d}/snap.json'))
    dp = hostdp.split(snap, s)
    if not os.path.exists(f'{d}/perf.txt.gz') and not os.path.exists(f'{d}/buckets.json'):
        return None
    if GOSYM_BIN:
        if not (os.path.exists(f'{d}/buckets.json') and 'gosym' in json.load(open(f'{d}/buckets.json'))):
            classify_gosym(d)
    elif not os.path.exists(f'{d}/buckets.json'):
        classify.classify(d)
    b = json.load(open(f'{d}/buckets.json'))
    if 'app_leafrpc' not in b:      # cached in buckets.json (derived; the raw perf text is not changed)
        rr, aa = app_rpc(d)
        b['app_leafrpc'] = {'rpc': rr, 'app': aa}
        json.dump(b, open(f'{d}/buckets.json', 'w'), indent=1)
    app, side = dict(b['app']), b['sidecar']
    user = app.get('app_user', 0) + app.get('app_grpc', 0)
    lr = b['app_leafrpc']
    tot = lr['rpc'] + lr['app']
    app['app_grpc'] = user * lr['rpc'] / tot if tot else 0
    app['app_user'] = user - app['app_grpc']
    at, st = sum(app.values()), sum(side.values())
    ash = lambda k: app.get(k, 0) / at if at else 0
    ssh = lambda k: side.get(k, 0) / st if st else 0
    A, X = s['app_cores'], s['sidecar_cores']
    nosym = os.path.basename(os.path.dirname(os.path.dirname(d))).startswith('C2')    # <cfg>/rep1/r<rate>
    agents = sum(s.get('meshctl_cores', {}).values())
    r = {'host': dp['host_all'], 'app_cores': A, 'proxy_cores': X,
         'host_app': A * ash('app_user'), 'rpc': A * ash('app_grpc'), 'host_kernel': A * ash('kernel'),
         'mesh_kernel': X * ssh('kernel'), 'l7_parsing': X * ssh('l7_parsing'), 'policy': X * ssh('l7_policy'),
         'telemetry': X * ssh('telemetry'), 'mtls': X * ssh('mtls'),
         'proxy_runtime': 0 if nosym else X * ssh('other'), 'proxy_nosym': X * ssh('other') if nosym else 0,
         'kernel_nocg': dp['kernel_nocg'], 'mesh_agents': agents, 'mgmt_other': dp['mgmt'] - agents,
         'user_slice': dp['user_slice'], 'p50_ms': s.get('p50_ms'), 'p99_ms': s.get('p99_ms'), 'rps': s.get('rps'),
         'dropped': s.get('dropped'), 'fail_rate': s.get('fail_rate'),
         # perf cross-checks: the perf window's busy cores of each group (cycles at 2.3 GHz over 4.5 s) vs the CPU window
         'perf_app_cores': at / 2.3e9 / 4.5, 'perf_proxy_cores': st / 2.3e9 / 4.5,
         'perf_nocg_net_cores': b.get('host_net_cycles', 0) / 2.3e9 / 4.5, 'perf_samples': b.get('samples'),
         'app_ksub': json.dumps({k: v / at for k, v in b.get('app_ksub', {}).items()}) if at else '',
         'proxy_ksub': json.dumps({k: v / st for k, v in b.get('sidecar_ksub', {}).items()}) if st else '',
         'go_frames_named': (f"{b['gosym']['named']}/{b['gosym']['go_frames']}" if 'gosym' in b else ''),
         'dir': d}
    return r


def main():
    res, appname, out = sys.argv[1], sys.argv[2], sys.argv[3]
    rows = []
    rates = sorted({int(os.path.basename(p)[1:]) for p in glob.glob(f'{res}/**/rep1/r*', recursive=True)
                    if os.path.basename(p)[1:].isdigit()})
    for mesh, cfg in CFGS:
        for rate in rates:
            d = point_dir(res, cfg, rate)
            if not d:
                continue
            r = split(d)
            if not r:
                continue
            rows.append({'app': appname, 'mesh': mesh, 'config': cfg, 'rate_rps': rate, **r})
    keys = ['app', 'mesh', 'config', 'rate_rps', 'host'] + COLS + [k for k in rows[0] if k not in COLS and k not in
                                                                   ('app', 'mesh', 'config', 'rate_rps', 'host')] if rows else []
    with open(out, 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(rows)
    print(f"{'config':<12}{'rate':>6}{'host':>7} " + ' '.join(f'{c[:9]:>9}' for c in COLS) + '   sum   perf/cpu(app,proxy)')
    for r in rows:
        tot = sum(r[c] for c in COLS)
        chk = (f"{r['perf_app_cores'] / r['app_cores']:.2f},{r['perf_proxy_cores'] / r['proxy_cores']:.2f}"
               if r['proxy_cores'] else f"{r['perf_app_cores'] / r['app_cores']:.2f}")
        print(f"{r['config']:<12}{r['rate_rps']:>6}{r['host']:>7.2f} " + ' '.join(f'{r[c]:>9.2f}' for c in COLS) +
              f'  {tot:5.2f}   {chk}')


if __name__ == '__main__':
    main()
