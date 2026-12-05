#!/usr/bin/env python3
"""run_cs2n.py RESULTS_DIR: the two-node client/server measurement (DPUMesh/measurement/two_node/rpc/DESIGN.md).

Istio's official benchmark pods (mk_fortio.py): CS_CLIENTS fortioclient pods on NODE_B (jet1), CS_SERVERS fortioserver
pods on NODE_A (jet2); the load is `fortio load -grpc -ping` run inside every client pod at once (kubectl exec into its
`uncaptured` container, as runner.py), each with qps/CS_CLIENTS and CS_CONNS connections. The CPU of both nodes is
recorded as run_2n.py records it (nodesnap.py on each node at the same two times: host = /proc/stat busy minus the
login sessions, per container cgroups, node agents, control-plane pods, the busiest proxy and application threads,
the packets on the node's network device).

Per configuration of CS_CFGS: a fresh deployment, the configuration's policy steps, a smoke call, 10 s of light load,
the policies read back from each mesh's own view (evidence), then the points of CS_POINTS in order. A point:
  rate 'one'  one call at a time: one client pod, -c 1 -qps 0 (as fast as one outstanding call allows)
  rate N      N calls/s in total: every client pod, -c CS_CONNS -qps N/CS_CLIENTS
each 15 s (fortio -t 15s; the latency histogram covers the whole run, each connection's first call excluded by
fortio), CPU over 2.5-10 s after the start. A point whose CPU window had MI_REDO_CORES (0.3) or more of login sessions
plus other users' pods on either node is measured again (run_2n.py's rule).

Fortio flags: runner.py's (-jitter=False -nocatchup=False -keepalive=True -httpbufferkb=128 -labels), with
-uniform=True and -r 0.00001 (DESIGN.md section 5), -json - instead of -a (the result on stdout instead of a file).

Environment:
  HELPERS          sudo2, j1, .pw (lib2n.sh)
  CS_CFGS          configurations (CFGS below), in order
  CS_POINTS        rate:size,... (rate 'one' or calls/s; size = payload bytes); default: for each of CS_SIZES
                   (64,1024,16384): one, then CS_RATES (1000,2500,5000,10000)
  CS_CLIENTS, CS_SERVERS, CS_CONNS   4, 1, 32
  WP_PLACE, OB_WAYPOINT_REPLICAS, OB_WAYPOINT_WORKERS   the ambient waypoint (run_2n.py place_waypoint)
  MI_REDO_CORES, MI_REDO_MAX   0.3, 2
  CS_APP_THREADS   1 (default): every application thread's CPU too (the client's busiest fortio thread)
  CS_WP_STOP       C: (phase 0c, the waypoint's size) once a point's busiest waypoint thread reaches C cores, the
                   configuration's higher rates of that size are not run with this waypoint (the point is kept)

Per point, RESULTS_DIR/<config>/s<size>/r<rate>/: fortio-<pod>.json (fortio's result), fortio-<pod>.txt (its text
output), meta.json, restarts.json, snap-<node>.json, summary-<node>.json, summary.json."""
import datetime, json, os, re, subprocess, sys, time

os.environ.setdefault('APP', 'ob')      # run_2n.py's import (its OB application is not used here)
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import run as R
import run_2n as T
import mk_fortio as F

R.NS = F.NS
M = T.M
NODE_A, NODE_B = T.NODE_A, T.NODE_B         # jet2 (server), jet1 (client)
NODES = T.NODES
NODE_OF = {F.CLIENT: NODE_B, F.SVC: NODE_A}
N_CLIENTS, N_SERVERS = F.N_CLIENTS, F.N_SERVERS
CONNS = int(os.environ.get('CS_CONNS', '32'))
DUR_S = 15
R.A0, R.A1 = 2.5, 10.0
START_S = 1.5               # every client's fortio must start within this time of the point's time zero
LATE_S = T.LATE_S
APP_THREADS = os.environ.get('CS_APP_THREADS', '1') == '1'
REDO_CORES = T.REDO_CORES
REDO_MAX = T.REDO_MAX
RES_HIST = 0.00001          # -r: histogram resolution (s)
FORTIO_FLAGS = ['-jitter=False', '-uniform=True', '-nocatchup=False', '-keepalive=True', '-r', '0.00001',
                '-httpbufferkb=128']
TARGET = f'{F.SVC}:{F.PORT}'
WP_SEL = T.WP_SEL
WP_STOP = float(os.environ['CS_WP_STOP']) if os.environ.get('CS_WP_STOP') else None
# configuration -> (mk_fortio.py group, policy steps); the steps of the one-node sets' configurations of the same name
# (run.py PLAN) with fortioserver as the target. The -trace groups of OB differ from the base groups only by OB's own
# tracing (its application starts 1% of the traces): Fortio starts none, so istio-trace/ambient-trace are istio/ambient.
CFGS = {
    'N0-nosidecar': ('nosidecar', []),
    'L2-l7': ('l5d', []),
    'L2all-all': ('l5d-trace', ['gw-all', 'l5d-authz', 'l5d-traffic', 'l5d-retry', 'l5d-cb']),
    'I2-l7': ('istio', []),
    'I2all-all': ('istio', ['gw-all', 'istio-authz', 'dr-cb', 'istio-rl', 'istio-telemetry']),
    'A2-l7': ('ambient', ['amb-waypoint']),
    'A2all-all': ('ambient', ['amb-waypoint', 'gw-all', 'amb-authz', 'dr-cb', 'amb-telemetry']),
    'C2-l7': ('cilium', ['cil-l7']),
    'C2all-all': ('cilium', ['cil-l7', 'cil-all']),
}
WHERE = {}


def points():
    if os.environ.get('CS_POINTS'):
        out = []
        for x in os.environ['CS_POINTS'].split(','):
            r, s = x.split(':')
            out.append((r if r == 'one' else int(r), int(s)))
        return out
    sizes = [int(x) for x in os.environ.get('CS_SIZES', '64,1024,16384').split(',')]
    rates = [int(x) for x in os.environ.get('CS_RATES', '1000,2500,5000,10000').split(',')]
    return [(r, s) for s in sizes for r in ['one'] + rates]


# ---------------------------------------------------------------- deployment

def pods_json():
    return [p for p in json.loads(R.kubectl('-n', F.NS, 'get', 'pods', '-o', 'json'))['items']
            if not p['metadata'].get('deletionTimestamp')]


def app_pods(app):
    return sorted(p['metadata']['name'] for p in pods_json() if p['metadata'].get('labels', {}).get('app') == app)


def deploy(cfg):
    group, steps = CFGS[cfg]
    mesh = R.mesh_of(group)
    R.kubectl('delete', 'ns', F.NS, '--ignore-not-found', '--wait=true', '--timeout=300s', check=False)
    R.kubectl('create', 'ns', F.NS)
    if mesh == 'istio':
        R.kubectl('label', 'ns', F.NS, 'istio-injection=enabled')
    elif mesh == 'ambient':
        R.kubectl('label', 'ns', F.NS, 'istio.io/dataplane-mode=ambient')
    R.kubectl('-n', F.NS, 'apply', '-f', '-', inp=R.sh([sys.executable, f'{HERE}/mk_fortio.py', group]))
    for d in (F.SVC, F.CLIENT):
        R.kubectl('-n', F.NS, 'rollout', 'status', f'deploy/{d}', '--timeout=420s')
    R.kubectl('-n', F.NS, 'wait', '--for=condition=Ready', 'pod', '-l', f'app in ({F.SVC},{F.CLIENT})', '--timeout=300s')
    pods = pods_json()
    on = {}
    for p in pods:
        app = p['metadata'].get('labels', {}).get('app')
        on.setdefault(app, []).append(p['spec'].get('nodeName'))
    want = {F.SVC: [NODE_A] * N_SERVERS, F.CLIENT: [NODE_B] * N_CLIENTS}
    assert {k: sorted(v) for k, v in on.items() if k in want} == want, f'placement {on}, want {want}'
    side = {'l5d': 'linkerd-proxy', 'istio': 'istio-proxy'}.get(mesh)
    for p in pods:
        names = [c['name'] for c in p['spec'].get('initContainers', []) + p['spec']['containers']]
        if side:
            assert side in names, f"{p['metadata']['name']} has no {side}: {names}"
        else:
            assert not {'linkerd-proxy', 'istio-proxy'} & set(names), names
    if mesh == 'ambient':
        for _ in range(30):
            off = [p['metadata']['name'] for p in pods_json()
                   if p['metadata'].get('annotations', {}).get('ambient.istio.io/redirection') != 'enabled']
            if not off:
                break
            time.sleep(1)
        assert not off, f'not redirected to ztunnel: {off}'
    if mesh == 'cilium':
        eps = json.loads(R.kubectl('-n', F.NS, 'get', 'ciliumendpoints', '-o', 'json'))['items']
        assert len(eps) == N_CLIENTS + N_SERVERS, f'{len(eps)} cilium endpoints'
    WHERE.clear()
    for s in steps:
        objs = R.sh([sys.executable, f'{HERE}/mk_fortio.py', group, s])
        if objs.strip():
            R.kubectl('-n', F.NS, 'apply', '-f', '-', inp=objs)
        if s == 'amb-waypoint':
            R.kubectl('-n', F.NS, 'wait', '--for=condition=Programmed', 'gateway/waypoint', '--timeout=180s')
            R.kubectl('-n', F.NS, 'scale', 'deploy/waypoint', f'--replicas={R.WAYPOINT_REPLICAS}')
            R.kubectl('-n', F.NS, 'rollout', 'status', 'deploy/waypoint', '--timeout=180s')
            R.kubectl('label', '--overwrite', 'ns', F.NS, 'istio.io/use-waypoint=waypoint')
            WHERE.update(T.place_waypoint())
            R.log(f'  waypoint {R.WAYPOINT_REPLICAS} x {F.WAYPOINT_WORKERS} placed {T.WP_PLACE}: ' +
                  ' '.join(f'{p}@{n}' for p, n in sorted(WHERE.items())))
        if s in ('l5d-traffic', 'l5d-retry', 'l5d-cb'):
            ann = F.L5D_CB_ANN if s == 'l5d-cb' else F.L5D_ANN
            for svc in json.loads(R.kubectl('-n', F.NS, 'get', 'svc', '-o', 'json'))['items']:
                n = svc['metadata']['name']
                if n.startswith(F.SVC):     # the server and its canary; not the client's Service (as OB's frontend)
                    R.kubectl('-n', F.NS, 'annotate', '--overwrite', 'svc', n, *[f'{k}={v}' for k, v in ann.items()])
    if steps:
        time.sleep(15)      # the proxies take the new policy (run_2n.py: 15 s after the steps)


def exec_fortio(pod, args, timeout=60):
    return subprocess.run(['kubectl', '-n', F.NS, 'exec', pod, '-c', 'uncaptured', '--', 'fortio', *args],
                          capture_output=True, text=True, timeout=timeout)


def smoke(clients):
    """every client pod reaches the server with a gRPC ping (3 calls)"""
    bad = []
    for c in clients:
        r = exec_fortio(c, ['load', '-grpc', '-ping', '-c', '1', '-n', '3', '-json', '-', TARGET])
        ok = r.returncode == 0 and '"SERVING": 3' in r.stdout
        if not ok:
            bad.append((c, r.returncode, (r.stderr or r.stdout)[-300:]))
    return bad


def light_load(clients, seconds=10, qps=500):
    ps = [subprocess.Popen(['kubectl', '-n', F.NS, 'exec', c, '-c', 'uncaptured', '--', 'fortio', 'load', '-grpc', '-ping',
                            '-c', '8', '-qps', str(qps), '-t', f'{seconds}s', '-payload-size', '1024', TARGET],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) for c in clients]
    for p in ps:
        p.wait(timeout=seconds + 60)


# ---------------------------------------------------------------- evidence

def evidence(cfg, clients, servers):
    """What the configuration's steps left in the data plane, read back from each mesh's own view after the light
    load (run.py evidence with fortioserver as the target): ({check: value}, [failed checks])."""
    group, steps = CFGS[cfg]
    mesh, ev, bad = R.mesh_of(group), {}, []
    probe, port, svc = F.SVC, F.PORT, F.GRPC.split('.')[-1]

    def need(name, ok, val):
        ev[name] = val
        if not ok:
            bad.append(f'{name}: {val}')

    def txt(*cmd):
        return R.sh(list(cmd), check=False)
    if 'gw-all' in steps:
        rs = json.loads(R.kubectl('-n', F.NS, 'get', 'httproutes.gateway.networking.k8s.io', '-o', 'json'))['items']
        ctl = {'l5d': 'linkerd.io/policy-controller'}.get(mesh, 'istio.io/')
        for t in ('Accepted', 'ResolvedRefs'):
            n = sum(1 for r in rs if any(c['type'] == t and c['status'] == 'True'
                                         for p in r.get('status', {}).get('parents', []) if p.get('controllerName', '').startswith(ctl)
                                         for c in p.get('conditions', [])))
            need(f'httproutes {t} ({ctl})', n == len(rs) > 0, f'{n}/{len(rs)}')
    if mesh == 'l5d':
        # the server sidecar handles the calls as HTTP/2 requests (inbound request metrics on the gRPC port)
        m = txt(R.LINKERD, 'diagnostics', 'proxy-metrics', '-n', F.NS, f'po/{servers[0]}')
        n = sum(float(l.rsplit(' ', 1)[1]) for l in m.splitlines()
                if l.startswith('request_total{') and 'direction="inbound"' in l and f':{port}' in l)
        need('l5d inbound HTTP requests on 8079', n > 0, n)
        if set(steps) & {'gw-all', 'l5d-cb', 'l5d-retry'}:
            low = txt(R.LINKERD, 'diagnostics', 'policy', '-n', F.NS, f'svc/{probe}', str(port), '-o', 'json').lower()
            need('l5d outbound regex', f'{svc.lower()}/[a-za-z]+' in low, low.count('regex'))
            need('l5d outbound canary backend', f'{probe}-canary' in low, low.count('weight'))
            need('l5d outbound header filter', 'x-mesh-route' in low, low.count('x-mesh-route'))
            if 'l5d-cb' in steps:
                need('l5d outbound failure accrual', 'consecutive' in low, low.count('consecutive'))
            if 'l5d-retry' in steps:
                need('l5d outbound retry', 'retry' in low, low.count('retry'))
        if set(steps) & {'l5d-traffic', 'l5d-authz'}:
            inb = txt(R.LINKERD, 'diagnostics', 'policy', '-n', F.NS, f'po/{servers[0]}', str(port), '-o', 'json').lower()
            if 'l5d-traffic' in steps:
                need('l5d inbound rate limit', 'ratelimit' in inb.replace('_', ''), inb.replace('_', '').count('ratelimit'))
            if 'l5d-authz' in steps:
                need('l5d inbound authorization (fortio identities)', 'serviceaccount' in inb and F.NS in inb, inb.count('serviceaccount'))
        if group == 'l5d-trace':
            spec = txt('kubectl', '-n', F.NS, 'get', 'pod', servers[0], '-o', 'json')
            need('l5d access log env', 'LINKERD2_PROXY_ACCESS_LOG' in spec, spec.count('LINKERD2_PROXY_ACCESS_LOG'))
            need('l5d trace collector env', 'LINKERD2_PROXY_TRACE_COLLECTOR_SVC_ADDR' in spec, spec.count('LINKERD2_PROXY_TRACE_COLLECTOR_SVC_ADDR'))
            lg = txt('kubectl', '-n', F.NS, 'logs', servers[0], '-c', 'linkerd-proxy', '--tail=50')
            n = sum(1 for l in lg.splitlines() if l.lstrip().startswith('{'))
            need('l5d access log lines (json, server sidecar)', n > 0, n)
    if mesh in ('istio', 'ambient'):
        wp = [p for p in pods_json() if p['metadata'].get('labels', {}).get('gateway.networking.k8s.io/gateway-name') == 'waypoint']
        client = f'{clients[0]}.{F.NS}' if mesh == 'istio' else (f"{wp[0]['metadata']['name']}.{F.NS}" if wp else None)
        server = f'{servers[0]}.{F.NS}' if mesh == 'istio' else client
        if mesh == 'istio':
            # the server sidecar handles the calls as gRPC requests (Istio's standard request metric, server side)
            st = txt('kubectl', '-n', F.NS, 'exec', servers[0], '-c', 'istio-proxy', '--', 'pilot-agent', 'request', 'GET', 'stats/prometheus')
            n = sum(float(l.rsplit(' ', 1)[1]) for l in st.splitlines()
                    if l.startswith('istio_requests_total{') and 'reporter="destination"' in l and 'request_protocol="grpc"' in l)
            need('envoy inbound gRPC requests (istio_requests_total)', n > 0, n)
        routes = txt(R.ISTIOCTL, 'proxy-config', 'route', client, '-o', 'json') if client and 'gw-all' in steps else ''
        if 'gw-all' in steps:
            need('envoy route regex', f'{svc}/[A-Za-z]+' in routes, routes.count('safeRegex'))
            need('envoy weighted clusters', 'weightedClusters' in routes and f'{probe}-canary' in routes, routes.count('weightedClusters'))
            need('envoy request header added', 'x-mesh-route' in routes, routes.count('x-mesh-route'))
        if 'dr-cb' in steps and client:
            cl = txt(R.ISTIOCTL, 'proxy-config', 'cluster', client, '--fqdn', f'{probe}.{F.NS}.svc.cluster.local', '-o', 'json')
            need('envoy outlier detection', 'outlierDetection' in cl, cl.count('outlierDetection'))
        if 'istio-rl' in steps:
            ls = txt(R.ISTIOCTL, 'proxy-config', 'listener', f'{servers[0]}.{F.NS}', '-o', 'json')
            need('envoy local rate limit', 'local_ratelimit' in ls, ls.count('envoy.filters.http.local_ratelimit'))
        if set(steps) & {'istio-authz', 'amb-authz'} and server:
            ls = txt(R.ISTIOCTL, 'proxy-config', 'listener', server, '-o', 'json')
            need('envoy http RBAC with our policy', 'envoy.filters.http.rbac' in ls and f'policy[{probe}]' in ls,
                 ls.count(f'policy[{probe}]'))
        if set(steps) & {'istio-telemetry', 'amb-telemetry'} and client:
            ls = txt(R.ISTIOCTL, 'proxy-config', 'listener', client, '-o', 'json')
            need('envoy access log to /dev/stdout', '/dev/stdout' in ls, ls.count('/dev/stdout'))
            need('envoy opentelemetry tracer', 'envoy.tracers.opentelemetry' in ls, ls.count('envoy.tracers.opentelemetry'))
            n = 0
            for pod in ([w['metadata']['name'] for w in wp] if mesh == 'ambient' else [clients[0]]):
                lg = txt('kubectl', '-n', F.NS, 'logs', pod, '-c', 'istio-proxy', '--tail=50')
                n += sum(1 for l in lg.splitlines() if l.startswith('[20'))
            need('envoy access log lines', n > 0, n)
    if mesh == 'ambient' and 'amb-waypoint' in steps:
        via = direct = 0
        for z in json.loads(R.kubectl('-n', 'istio-system', 'get', 'pods', '-l', 'app=ztunnel', '-o', 'json'))['items']:
            m = txt('kubectl', 'get', '--raw', f"/api/v1/namespaces/istio-system/pods/{z['metadata']['name']}:15020/proxy/metrics")
            for l in m.splitlines():
                if (l.startswith('istio_tcp_connections_opened_total{') and 'reporter="source"' in l
                        and f'source_workload_namespace="{F.NS}"' in l):
                    v = float(l.rsplit(' ', 1)[1])
                    if 'destination_workload="waypoint"' in l:
                        via += v
                    elif f'destination_workload_namespace="{F.NS}"' in l:
                        direct += v
        need('fortio connections via the waypoint, none direct', via > 0 and direct == 0, f'{via:.0f} via, {direct:.0f} direct')
    if mesh == 'cilium':
        # the agent of the server node: the L7 policy is on the server pods (jet2), so jet1's agent has no redirect
        # (`exec ds/cilium` takes either node's agent)
        agent = json.loads(R.kubectl('-n', 'kube-system', 'get', 'pods', '-l', 'k8s-app=cilium', '--field-selector',
                                     f'spec.nodeName={NODE_A}', '-o', 'json'))['items'][0]['metadata']['name']
        cil = ['kubectl', '-n', 'kube-system', 'exec', agent, '-c', 'cilium-agent', '--']
        st = txt(*cil, 'cilium-dbg', 'status', '--verbose')
        m = re.search(r'(\d+) redirects active', st)
        need('cilium L7 proxy redirects', (int(m.group(1)) if m else -1) > 0, int(m.group(1)) if m else -1)
        if 'cil-all' in steps:
            pol = txt(*cil, 'cilium-dbg', 'policy', 'get', '-o', 'json').replace('\\', '').replace(' ', '')
            need('cilium header match ADD', 'x-mesh-route' in pol, pol.count('x-mesh-route'))
            need('cilium POST path rule', F.GRPC in pol and '"method":"POST"' in pol, pol.count(F.GRPC))
            mt = txt('curl', '-s', '--max-time', '5', 'http://127.0.0.1:9965/metrics')
            need('hubble flow metrics', 'hubble_flows_processed_total' in mt, mt.count('\nhubble_'))
            need('hubble http metrics', 'hubble_http_requests_total' in mt, mt.count('hubble_http_requests_total'))
            fl = txt(*cil, 'hubble', 'observe', '--type', 'l7', '--last', '5', '-o', 'compact')
            need('hubble L7 flows (envoy access log)', fl.count('\n') >= 3, fl.count('\n'))
    return ev, bad


# ---------------------------------------------------------------- one point

def parse_time(s):
    """fortio's StartTime (RFC 3339, nanoseconds) -> epoch seconds"""
    m = re.match(r'(.*T\d\d:\d\d:\d\d)(\.\d+)?(Z|[+-]\d\d:\d\d)$', s)
    frac = float(m.group(2) or 0)
    tz = '+00:00' if m.group(3) == 'Z' else m.group(3)
    return datetime.datetime.fromisoformat(m.group(1) + tz).timestamp() + frac


BUCKETS = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 14, 16, 18, 20, 25, 30, 35, 40, 45, 50, 60, 70, 80, 90, 100,
           120, 140, 160, 180, 200, 250, 300, 350, 400, 450, 500, 600, 700, 800, 900, 1000, 2000, 3000, 4000, 5000,
           7500, 10000, 20000, 30000, 40000, 50000, 75000, 100000]     # fortio stats.histogramBucketValues


def merge_hist(hs):
    """fortio's exported histograms (same -r) merged into one, in fortio's export form ({Count, Min, Max, Sum, Data})"""
    hs = [h for h in hs if h and h.get('Count')]
    if not hs:
        return {'Count': 0, 'Data': []}
    ub = [b * RES_HIST for b in BUCKETS]
    counts = {}
    for h in hs:
        for b in h['Data']:
            # an exported bucket (Start, End] lies in one of fortio's buckets: the first whose upper bound >= End
            i = next((k for k, u in enumerate(ub) if b['End'] <= u * (1 + 1e-9)), len(ub))
            counts[i] = counts.get(i, 0) + b['Count']
    lo, hi = min(h['Min'] for h in hs), max(h['Max'] for h in hs)
    n = sum(h['Count'] for h in hs)
    data, tot = [], 0
    for i in sorted(counts):
        tot += counts[i]
        start = lo if not data else ub[i - 1]
        end = ub[i] if i < len(ub) else hi
        data.append({'Start': start, 'End': end, 'Percent': 100. * tot / n, 'Count': counts[i]})
    data[-1]['End'] = hi
    return {'Count': n, 'Min': lo, 'Max': hi, 'Sum': sum(h['Sum'] for h in hs), 'Avg': sum(h['Sum'] for h in hs) / n, 'Data': data}


def percentile(h, p):
    """fortio stats.CalcPercentile"""
    if not h.get('Count'):
        return None
    if p >= 100:
        return h['Max']
    pp = 100. / h['Count']
    if p <= pp:
        return h['Min']
    for b in h['Data']:
        if p <= b['Percent']:
            return b['Start'] + (p - pp) / (b['Percent'] - pp) * (b['End'] - b['Start'])
        pp = b['Percent']
    return h['Max']


def app_thread_max(out, ctrs):
    """the busiest application thread of a node's snapshot pair: [cores, pod/container/comm]"""
    a, b = out['snaps']
    dt, hz = b['t'] - a['t'], out['hz']
    top = [0.0, None]
    for k, v in ctrs.items():
        if v['role'] != 'app':
            continue
        ta = a['thr'].get(k, {})
        for tid, (comm, ticks) in b['thr'].get(k, {}).items():
            c = (ticks - ta[tid][1]) / hz / dt if tid in ta else 0
            if c > top[0]:
                top = [c, f"{v['pod']}/{v['container']}/{comm}"]
    return top


def run_point(cfg, rate, size, d, ctrs, off, clients):
    os.makedirs(d, exist_ok=True)
    one = rate == 'one'
    use = clients[:1] if one else clients
    conns, qps = (1, 0) if one else (CONNS, rate / len(use))
    for attempt in (1, 2):
        outside0 = T.wait_quiet2(ctrs, off)
        t0 = time.time()
        plan, ps = {}, {}
        for n in NODES:
            plan[n] = [t0 + R.A0 + off[n][0], t0 + R.A1 + off[n][0]]
            args = ['--at', f'{plan[n][0]:.3f}', '--at', f'{plan[n][1]:.3f}', '--dev', T.NIC[n]]
            if APP_THREADS:
                args += ['--app-threads']
            ps[n] = T.agent_start(n, args, ctrs[n])
        label = f'{cfg}_{"one" if one else rate}_{size}'
        procs = {c: subprocess.Popen(['kubectl', '-n', F.NS, 'exec', c, '-c', 'uncaptured', '--', 'fortio', 'load', *FORTIO_FLAGS,
                                      '-c', str(conns), '-qps', f'{qps:g}', '-t', f'{DUR_S}s', '-grpc', '-ping',
                                      '-payload-size', str(size), '-labels', label, '-json', '-', TARGET],
                                     stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for c in use}
        res, err = {}, {}
        for c, p in procs.items():
            o, e = p.communicate(timeout=DUR_S + 90)
            err[c] = e
            try:
                res[c] = json.loads(o[o.index('{'):])
            except ValueError:
                res[c] = None
        outs = {n: T.agent_end(ps[n], n) for n in ps}
        late = max(abs(s['t'] - t) for n in NODES for s, t in zip(outs[n]['snaps'], plan[n]))
        # each fortio's start on the driver's clock (its StartTime is the client node's clock)
        starts = {c: parse_time(r['StartTime']) - off[NODE_B][0] - t0 if r else None for c, r in res.items()}
        ok = all(r for r in res.values()) and all(s is not None and -0.5 <= s <= START_S for s in starts.values())
        if ok and late <= LATE_S:
            break
        R.log(f'  {cfg} s{size} r{rate}: fortio results {sum(1 for r in res.values() if r)}/{len(res)}, starts '
              + ' '.join(f'{s:.2f}' if s is not None else '-' for s in starts.values())
              + f' s, a snapshot {late:.2f} s off its time' + (': again' if attempt == 1 else ': kept, marked in summary.json'))
    for c in use:
        if res[c]:
            json.dump(res[c], open(f'{d}/fortio-{c}.json', 'w'), indent=1)
        open(f'{d}/fortio-{c}.txt', 'w').write(err[c])
    return write_point(cfg, rate, size, d, res, starts, outs, ctrs, off, outside0, late, conns, qps)


def write_point(cfg, rate, size, d, res, starts, outs, ctrs, off, outside0, late, conns, qps):
    good = {c: r for c, r in res.items() if r}
    dur = merge_hist([r['DurationHistogram'] for r in good.values()])
    errh = merge_hist([r.get('ErrorsDurationHistogram') for r in good.values()])
    rps = sum(r['ActualQPS'] for r in good.values())
    calls = dur.get('Count', 0)
    errors = sum(r.get('RetCodes', {}).get('ERROR', 0) for r in good.values())
    serving = sum(r.get('RetCodes', {}).get('SERVING', 0) for r in good.values())
    nodes = {}
    for n in NODES:
        a, b = outs[n]['snaps']
        json.dump({'a': a, 'b': b}, open(f'{d}/snap-{n}.json', 'w'))
        s = T.node_summary(outs[n], ctrs[n])
        s['nic_pkts_per_call'] = s['nic_pkts_per_s'] / rps if s['nic_pkts_per_s'] is not None and rps else None
        s['app_thread_max'] = app_thread_max(outs[n], ctrs[n]) if APP_THREADS else None
        nodes[n] = s
        json.dump(dict(s, cfg=cfg, rate=rate, size=size, rps=rps, node=n), open(f'{d}/summary-{n}.json', 'w'), indent=1)
    tot = lambda k: sum(nodes[n][k] for n in NODES)
    kinds = {f'{k}@{n}': v for n in NODES for k, v in nodes[n]['proxy_cores_by_kind'].items()}
    ms = lambda v: v * 1000 if v is not None else None
    summ = {'cfg': cfg, 'rate': rate, 'size': size, 'clients': len(res), 'conns_per_client': conns, 'qps_per_client': qps,
            'rps': rps, 'rps_ratio': rps / rate if rate != 'one' else None, 'calls': calls, 'serving': serving, 'errors': errors,
            'fail_rate': errors / calls if calls else None, 'error_hist_count': errh.get('Count', 0),
            'p50_ms': ms(percentile(dur, 50)), 'p90_ms': ms(percentile(dur, 90)), 'p99_ms': ms(percentile(dur, 99)),
            'p999_ms': ms(percentile(dur, 99.9)), 'avg_ms': ms(dur.get('Avg')), 'min_ms': ms(dur.get('Min')), 'max_ms': ms(dur.get('Max')),
            'per_client': {c: {'actual_qps': r['ActualQPS'], 'requested_qps': r['RequestedQPS'], 'calls': r['DurationHistogram']['Count'],
                               'actual_duration_s': r['ActualDuration'] / 1e9, 'start_s': starts.get(c), 'ret_codes': r.get('RetCodes')}
                           for c, r in good.items()},
            'missing_clients': sorted(c for c, r in res.items() if not r),
            'host': tot('host'), 'host_busy': tot('host_busy'), 'user_slice': tot('user_slice'),
            'app_cores': tot('app_cores'), 'sidecar_cores': tot('sidecar_cores'), 'proxy_cores_by_kind_node': kinds,
            'outside_before': outside0, 'snapshot_late_s': late,
            'clock_offset_s': {n: off[n][0] for n in off}, 'clock_round_trip_s': {n: off[n][1] for n in off},
            'nodes': nodes}
    json.dump(summ, open(f'{d}/summary.json', 'w'), indent=1)
    per = ' | '.join(f"{n} host {nodes[n]['host']:.2f} app {nodes[n]['app_cores']:.2f} proxy {nodes[n]['sidecar_cores']:.2f}"
                     + (f" C6 {nodes[n]['c6_entries']}" if nodes[n]['c6_entries'] else '') for n in NODES)
    top = max((v for n in NODES for v in nodes[n]['proxy_max_thread'].values()), key=lambda v: v[0], default=None)
    atop = max((nodes[n]['app_thread_max'] for n in NODES if nodes[n]['app_thread_max']), key=lambda v: v[0], default=None)
    R.log(f"  {cfg} s{size} r{rate}: {rps:.0f} calls/s" + (f" ({100 * summ['rps_ratio']:.1f}%)" if summ['rps_ratio'] else '')
          + f" p50 {summ['p50_ms'] or 0:.3f} p99 {summ['p99_ms'] or 0:.3f} ms errors {errors} | both nodes host {summ['host']:.2f} | {per}"
          + (' | ' + ' '.join(f'{k} {v:.2f}' for k, v in sorted(kinds.items())) if kinds else '')
          + (f' | max proxy thread {top[0]:.2f} ({top[1]})' if top else '')
          + (f' | max app thread {atop[0]:.2f} ({atop[1]})' if atop and atop[1] else ''))
    return summ


# ---------------------------------------------------------------- main

def main():
    res = sys.argv[1]
    cfgs = [c for c in os.environ.get('CS_CFGS', '').split(',') if c]
    assert cfgs and all(c in CFGS for c in cfgs), f'CS_CFGS={cfgs}'
    pts = points()
    os.makedirs(res, exist_ok=True)
    R.LOG = f'{res}/run.log'
    R.sh([T.NB, f'mkdir -p {T.REMOTE} && cat > {T.REMOTE}/nodesnap.py'], input=open(T.AGENT).read())
    off = {n: T.clock_offset(n) for n in NODES}
    R.log('start client/server', json.dumps({'cfgs': cfgs, 'points': pts, 'clients': N_CLIENTS, 'servers': N_SERVERS, 'conns': CONNS,
                                             'flags': FORTIO_FLAGS, 'image': F.FORTIO_IMAGE, 'wp': [T.WP_PLACE, R.WAYPOINT_REPLICAS, F.WAYPOINT_WORKERS],
                                             'redo_cores': REDO_CORES, 'clock_offset_s': {n: round(off[n][0], 4) for n in off},
                                             'clock_round_trip_s': {n: round(off[n][1], 4) for n in off}}))
    for cfg in cfgs:
        group, steps = CFGS[cfg]
        mesh = R.mesh_of(group)
        while R.others_running():
            R.log('  WAIT another user is running:', R.others_running().splitlines()[0][:100])
            time.sleep(60)
        try:
            R.log(f'== deploy {cfg} ({group}, steps {steps})')
            deploy(cfg)
            clients, servers = app_pods(F.CLIENT), app_pods(F.SVC)
            bad = smoke(clients)
            if bad:
                time.sleep(10)
                bad = smoke(clients)
            if bad:
                raise RuntimeError(f'smoke failed: {bad[:2]}')
            ctrs = T.containers2()
            light_load(clients)
            ev, bad = evidence(cfg, clients, servers)
            os.makedirs(f'{res}/{cfg}', exist_ok=True)
            json.dump({'steps': steps, 'evidence': ev, 'failed': bad}, open(f'{res}/{cfg}/evidence.json', 'w'), indent=1)
            R.log(f'  {cfg} evidence: ' + ('; '.join(f'{k}={v}' for k, v in ev.items())[:700] or '-'))
            if bad:
                raise RuntimeError(f'policy not in effect: {bad}')
            meta = {'cfg': cfg, 'group': group, 'steps': steps, 'mesh': mesh, 'nodes': NODES, 'nic': T.NIC,
                    'clients': clients, 'servers': servers, 'conns_per_client': CONNS, 'fortio_flags': FORTIO_FLAGS,
                    'fortio_image': F.FORTIO_IMAGE, 'duration_s': DUR_S, 'cpu_window_s': [R.A0, R.A1],
                    'wp_place': T.WP_PLACE if WHERE else None,
                    'waypoint': f'{R.WAYPOINT_REPLICAS}x{F.WAYPOINT_WORKERS}' if WHERE else None}
            capped = set()      # sizes whose waypoint reached WP_STOP
            for rate, size in pts:
                if size in capped and rate != 'one':
                    R.log(f'  {cfg} s{size} r{rate}: not run (the waypoint capped at a lower rate of this size)')
                    continue
                d = f'{res}/{cfg}/s{size}/r{rate}'
                os.makedirs(d, exist_ok=True)
                ctrs = T.containers2()
                r0 = M.restarts()
                json.dump(dict(meta, containers=ctrs, waypoints=T.waypoints() if WHERE else {}), open(f'{d}/meta.json', 'w'), indent=1)
                s = run_point(cfg, rate, size, d, ctrs, off, clients)
                for k in range(1, REDO_MAX + 1) if REDO_CORES is not None else ():
                    busy = T.busy_of(s)
                    if max(busy.values()) < REDO_CORES:
                        break
                    R.log(f'  {cfg} s{size} r{rate}: other processes in the CPU window: ' +
                          ', '.join(f"{n} {busy[n]:.2f} cores (login {s['nodes'][n]['user_slice']:.2f})" for n in NODES) +
                          f': measured again ({k}/{REDO_MAX}) once they are quiet')
                    os.rename(d, f'{d}.busy{k}')
                    q = T.wait_users_quiet(ctrs, off, REDO_CORES)
                    R.log(f'  {cfg} s{size} r{rate}: now ' + ', '.join(f'{n} {v:.2f}' for n, v in q.items()) + ' cores')
                    os.makedirs(d)
                    ctrs = T.containers2()
                    json.dump(dict(meta, containers=ctrs, waypoints=T.waypoints() if WHERE else {}, redo=k), open(f'{d}/meta.json', 'w'), indent=1)
                    s = run_point(cfg, rate, size, d, ctrs, off, clients)
                if REDO_CORES is not None and max(T.busy_of(s).values()) >= REDO_CORES:
                    with open(f'{res}/busy-points.txt', 'a') as f:
                        f.write(f"{cfg} {size} {rate} {json.dumps(T.busy_of(s))}\n")
                wpt = max((s['nodes'][n]['proxy_max_thread'].get('waypoint', [0])[0] for n in NODES), default=0)
                if WP_STOP is not None and rate != 'one' and wpt >= WP_STOP:
                    capped.add(size)
                    R.log(f'  {cfg} s{size} r{rate}: busiest waypoint thread {wpt:.2f} >= {WP_STOP}: the higher rates of this size are skipped')
                r1 = M.restarts()
                json.dump({'before': r0, 'after': r1}, open(f'{d}/restarts.json', 'w'), indent=1)
                if r1 != r0:
                    R.log(f'  {cfg} s{size} r{rate}: containers restarted during the point:',
                          json.dumps({k: v - r0.get(k, 0) for k, v in r1.items() if v != r0.get(k, 0)}))
        except Exception as e:
            R.log(f'!! {cfg}: {type(e).__name__}: {e}')
    R.kubectl('delete', 'ns', F.NS, '--ignore-not-found', '--wait=false', check=False)
    R.log('done')


if __name__ == '__main__':
    main()
