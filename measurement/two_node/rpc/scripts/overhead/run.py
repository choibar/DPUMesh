#!/usr/bin/env python3
"""run.py [--reps 1,2,3] [--only cfg,cfg] [--rates 1000,2000] RESULTS_DIR

Sidecar CPU-overhead ladder for Online Boutique on jet2 (all of its cores), k6
on jet1. Per configuration and offered load (HTTP requests/s), one k6 run:

    0 ........ 15 s warm (k6 'warm', not reported)
    15 ....... 45 s measured window (k6 'main'): cgroup CPU snapshots at 16 and 44 s
    45 ....... 70 s same load (k6 'prof'): perf record 46-56 s, bpftrace 57-67 s

Deployments that need fresh pods are deployed once per rep; policy steps are
applied on top of a running deployment (Linkerd: L2 -> L3 -> L4, Istio: I2 ->
I3 -> I4), each followed by a settle period under light load. Run as jukebox;
it uses the scratchpad sudo/ssh helpers named by $HELPERS."""
import argparse, glob, json, os, re, subprocess, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
HELPERS = os.environ['HELPERS']           # dir with j1 (ssh jet1) and sudo2 (sudo on jet2)
J1, SUDO = f'{HELPERS}/j1', f'{HELPERS}/sudo2'
NS = 'boutique'
K6 = '/home/jukebox/k6bin'
FRONTENDS = [f'http://10.99.0.{100 + i}' for i in range(1, int(os.environ.get('OB_N_FE', 6)) + 1)]     # mk.py OB_N_FE
WARM_S, MEASURE_S, PROF_S = 15, 30, 25
A0, A1, B0, B_S, C0, C_S = 16, 44, 46, 10, 57, 10
CG = '/sys/fs/cgroup'
# pods of the mk.py layout: 24, plus the extra catalog / currency / recommendation replicas
NPODS = 24 + int(os.environ.get('OB_N_CAT', 4)) - 4 + int(os.environ.get('OB_N_CUR', 2)) - 2 + int(os.environ.get('OB_N_REC', 5)) - 5 \
    + int(os.environ.get('OB_N_FE', 6)) - 6
# OB_APP_THREADS=1: snap.json's thr also holds the application containers' threads (a pod-layout check:
# is one thread of a single-threaded service near a core)
APP_THREADS = os.environ.get('OB_APP_THREADS') == '1'
L5D_ANN = {'retry.linkerd.io/http': '5xx', 'retry.linkerd.io/grpc': 'unavailable',
           'retry.linkerd.io/limit': '2', 'timeout.linkerd.io/request': '10s'}
L5D_CB_ANN = {'balancer.linkerd.io/failure-accrual': 'consecutive',
              'balancer.linkerd.io/failure-accrual-consecutive-max-failures': '5'}
ISTIOCTL = os.path.expanduser('~/istio/istioctl')
LINKERD = os.path.expanduser('~/.linkerd2/bin/linkerd')
GW_STEPS = ('gw-regex', 'gw-regex50', 'gw-split', 'gw-header', 'gw-all')
# What depends on the application: Online Boutique here; ../dsb/run_dsb.py sets these for hotelReservation.
#   K6_SCRIPT, K6_SCRIPT1   the k6 script of a load point and of latency1 (in K6 on jet1)
#   SMOKE_PATHS             frontend paths that must answer 200 or 302
#   L5D_SKIP_SVC            Services (name prefixes) that get no Linkerd retry / failure-accrual annotations
#   PROBE, PROBE_PORT, PROBE_SVC   the backend whose policies evidence() reads back: its pod (= Service) name,
#                           its port, its gRPC service as <package>.<Service>
#   POD_OF                  None (pod name = Service name: frontend-1, PROBE), or a function from such a name to the
#                           pod that evidence() reads (dsb-choibar: Deployments, one Service per service)
K6_SCRIPT, K6_SCRIPT1 = 'boutique.js', 'latency1.js'
# K6_ENV: more k6 variables for every load point, e.g. 'VU_S=2' (dsb/hotel.js: the measured scenario's VUs = RATE x VU_S)
K6_ENV = ''.join(f'-e {kv} ' for kv in os.environ.get('K6_ENV', '').split())
# LOADGEN=wrk2: the load points run wrk2 (dsb: DeathStarBench's wrk2 and its own workload script, WRK2_SCRIPT, unchanged)
# instead of k6: one wrk2 per frontend (the script sends to the one URL it is given), each with 1/n of the rate,
# WRK2_T / n threads and WRK2_C / n connections, exponential inter-arrival times (-D exp), latency from each request's
# intended send time (HdrHistogram, -L); the n latency distributions are merged by count. WRK2_C: connections in all, a
# number or 'k6' (default): as many as k6's pre-allocated VUs (boutique.js, hotel.js: one connection each),
# max(64, ceil(rate x 0.5)), so up to the knee the client side is k6's. wrk2 calibrates for its first
# 10 s (+1 ms per connection of a thread) and records latency only after that, so the CPU window (A0, A1) must lie
# after it (dsb/run_dsb.py sets it). latency1 and the light loads stay k6, unless WRK2_ALL=1 (dsb-choibar): then they
# run wrk2 too (light_load here, latency1 in run_mi.py). A frontend URL with a port (http://ip:port) is sent to that
# port, one without to :80.
LOADGEN = os.environ.get('LOADGEN', 'k6')
WRK2_ALL = LOADGEN == 'wrk2' and os.environ.get('WRK2_ALL') == '1'
WRK2 = '/home/jukebox/wrk2bin'
WRK2_SCRIPT = os.environ.get('WRK2_SCRIPT', 'mixed-workload_type_1.lua')
WRK2_T, WRK2_C = int(os.environ.get('WRK2_T', 12)), os.environ.get('WRK2_C', 'k6')
WRK2_LUA = 'LUA_PATH="/usr/share/lua/5.1/?.lua;;" LUA_CPATH="/usr/lib/x86_64-linux-gnu/lua/5.1/?.so;;"'   # luasocket


def wrk2_conns(rate):
    """wrk2's connections in all at this rate"""
    return max(64, (rate + 1) // 2) if WRK2_C == 'k6' else int(WRK2_C)


def wrk2_cal_s(rate):
    """wrk2's calibration (s): 10 s + 1 ms per connection of a thread"""
    return 10 + wrk2_conns(rate) / WRK2_T / 1000
SMOKE_PATHS = ('/', '/product/OLJCESPC7Z', '/cart')
L5D_SKIP_SVC = ('frontend', 'redis')
PROBE, PROBE_PORT, PROBE_SVC = 'currencyservice-1', 7000, 'hipstershop.CurrencyService'
POD_OF = None


def pod_of(name):
    return POD_OF(name) if POD_OF else name

# (deployment, mk.py group, steps applied before warmup, [(config, steps applied in place)])
PLAN = [
    ('nosidecar', 'nosidecar', [], [('N0-nosidecar', [])]),
    ('l5d-opaque', 'l5d-opaque', [], [('L1-opaque', [])]),
    ('l5d', 'l5d', [], [('L2-l7', []), ('L3-authz', ['l5d-authz']), ('L4-traffic', ['l5d-traffic'])]),
    ('l5d-trace', 'l5d-trace', ['l5d-authz', 'l5d-traffic'], [('L5-telemetry', [])]),
    ('istio-l4', 'istio-l4', [], [('I1-l4', [])]),
    ('istio-notls', 'istio', ['istio-notls'], [('I2n-l7-notls', [])]),
    ('istio', 'istio', [], [('I2-l7', []), ('I3-authz', ['istio-authz']), ('I4-traffic', ['istio-traffic'])]),
    ('istio-trace', 'istio-trace', ['istio-authz', 'istio-traffic', 'istio-telemetry'], [('I5-telemetry', [])]),
    ('nosidecar-trace', 'nosidecar-trace', [], [('N0t-nosidecar-trace', [])]),
    # sidecar-less meshes, each run after its install (ambient.sh, cilium.sh)
    ('ambient', 'ambient', [], [('A1-l4', [])]),
    ('ambient-wp', 'ambient', ['amb-waypoint'], [('A2-l7', []), ('A3-authz', ['amb-authz']), ('A4-traffic', ['amb-traffic'])]),
    ('ambient-trace', 'ambient-trace', ['amb-waypoint', 'amb-authz', 'amb-traffic', 'amb-telemetry'], [('A5-telemetry', [])]),
    ('cilium', 'cilium', [], [('C0-base', []), ('C2-l7', ['cil-l7']), ('C3-authz', ['cil-authz'])]),
    ('cilium-zt', 'cilium-zt', [], [('C1-l4', [])]),
    # one common policy at a time on the L4 or L7 base (2026-11-06): a = L4 authorization,
    # r = retries + timeout, l = access log, t = tracing at 1% (with OB's own tracing at 1%,
    # as N0t), n = no mTLS
    ('l5d-opaque-authz', 'l5d-opaque', ['l5d-authz-l4'], [('L1a-l4authz', [])]),
    ('l5d-retry', 'l5d', ['l5d-retry'], [('L2r-retry', [])]),
    ('l5d-log', 'l5d-log', [], [('L2l-log', [])]),
    ('l5d-tracing', 'l5d-tracing', [], [('L2t-trace', [])]),
    ('istio-l4-notls', 'istio-l4', ['istio-notls'], [('I1n-l4-notls', [])]),
    ('istio-l4-authz', 'istio-l4', ['istio-authz-l4'], [('I1a-l4authz', [])]),
    ('istio-retry', 'istio', ['istio-retry'], [('I2r-retry', [])]),
    ('istio-log', 'istio', ['istio-log'], [('I2l-log', [])]),
    ('istio-tracing', 'istio-trace', ['istio-tracing'], [('I2t-trace', [])]),
    ('ambient-authz', 'ambient', ['amb-authz-l4'], [('A1a-l4authz', [])]),
    ('ambient-retry', 'ambient', ['amb-waypoint', 'amb-retry'], [('A2r-retry', [])]),
    ('ambient-log', 'ambient', ['amb-waypoint', 'amb-log'], [('A2l-log', [])]),
    ('ambient-tracing', 'ambient-trace', ['amb-waypoint', 'amb-tracing'], [('A2t-trace', [])]),
    ('cilium-l4', 'cilium', ['cil-l4'], [('C0a-l4policy', [])]),
    # Cilium with Envoy's access log to the agent (Cilium's default; cilium.sh install
    # without cilium-nolog.yaml)
    ('cilium-log', 'cilium', ['cil-l7'], [('C2l-log', [])]),
    # widely used policies beyond the common set, one at a time on the L7 base (2026-11-07):
    # x = route match by path regex + header regex (x50: 50 path regexes, only the last
    # matches), s = 90/10 traffic split, h = a request header added, c = circuit breaking +
    # outlier detection, q = local rate limit (never rejects), m = Istio's metrics off /
    # Cilium's Hubble metrics on, all = every policy the mesh supports at once (mk.py steps)
    ('l5d-regex', 'l5d', ['gw-regex'], [('L2x-regex', [])]),
    ('l5d-regex50', 'l5d', ['gw-regex50'], [('L2x50-regex50', [])]),
    ('l5d-split', 'l5d', ['gw-split'], [('L2s-split', [])]),
    ('l5d-header', 'l5d', ['gw-header'], [('L2h-header', [])]),
    ('l5d-cb', 'l5d', ['l5d-cb'], [('L2c-cb', [])]),
    ('l5d-rl', 'l5d', ['l5d-rl'], [('L2q-ratelimit', [])]),
    ('l5d-all', 'l5d-trace', ['gw-all', 'l5d-authz', 'l5d-traffic', 'l5d-retry', 'l5d-cb'], [('L2all-all', [])]),
    ('istio-nometrics', 'istio', ['istio-nometrics'], [('I2m-nometrics', [])]),
    ('istio-regex', 'istio', ['gw-regex'], [('I2x-regex', [])]),
    ('istio-regex50', 'istio', ['gw-regex50'], [('I2x50-regex50', [])]),
    ('istio-split', 'istio', ['gw-split'], [('I2s-split', [])]),
    ('istio-header', 'istio', ['gw-header'], [('I2h-header', [])]),
    ('istio-cb', 'istio', ['dr-cb'], [('I2c-cb', [])]),
    ('istio-rl', 'istio', ['istio-rl'], [('I2q-ratelimit', [])]),
    ('istio-all', 'istio-trace', ['gw-all', 'istio-authz', 'dr-cb', 'istio-rl', 'istio-telemetry'], [('I2all-all', [])]),
    ('istio-l4-nometrics', 'istio-l4', ['istio-nometrics'], [('I1m-nometrics', [])]),
    ('istio-l4-log', 'istio-l4', ['istio-log'], [('I1l-log', [])]),
    ('ambient-nometrics', 'ambient', ['amb-waypoint', 'amb-nometrics'], [('A2m-nometrics', [])]),
    ('ambient-regex', 'ambient', ['amb-waypoint', 'gw-regex'], [('A2x-regex', [])]),
    ('ambient-regex50', 'ambient', ['amb-waypoint', 'gw-regex50'], [('A2x50-regex50', [])]),
    ('ambient-split', 'ambient', ['amb-waypoint', 'gw-split'], [('A2s-split', [])]),
    ('ambient-header', 'ambient', ['amb-waypoint', 'gw-header'], [('A2h-header', [])]),
    ('ambient-cb', 'ambient', ['amb-waypoint', 'dr-cb'], [('A2c-cb', [])]),
    ('ambient-all', 'ambient-trace', ['amb-waypoint', 'gw-all', 'amb-authz', 'dr-cb', 'amb-telemetry'], [('A2all-all', [])]),
    ('cilium-regex50', 'cilium', ['cil-l7', 'cil-authz50'], [('C3x50-regex50', [])]),
    ('cilium-header', 'cilium', ['cil-l7', 'cil-header'], [('C2h-header', [])]),
    # Cilium installs with Hubble metrics (httpV2, flow, tcp; Envoy's access log on, which the
    # L7 flows come from) and without Hubble (run_baselines.sh CIL_MET_CFGS, CIL_NOHUB_CFGS)
    ('cilium-met', 'cilium', [], [('C0m-metrics', [])]),
    ('cilium-met-l7', 'cilium', ['cil-l7'], [('C2m-metrics', [])]),
    ('cilium-all', 'cilium', ['cil-l7', 'cil-all'], [('C2all-all', [])]),
    ('cilium-nohubble', 'cilium', [], [('C0n-nohubble', [])]),
    # ztunnel without its per-connection access log (on by default; istioctl ztunnel-config log)
    ('ambient-nolog', 'ambient', ['amb-ztlog-off'], [('A1n-nolog', [])]),
]
NODE = 'jet2'
# mesh pods outside the boutique namespace on NODE: pod name prefix -> (role, kind).
# Data-path proxies count as 'sidecar' (the mesh's proxy CPU, as the sidecars do);
# node agents are kept apart ('meshctl', see MESHCTL) and are not in the pods' sums.
MESH_PODS = {'istio-system': [('ztunnel', 'sidecar', 'ztunnel'), ('istio-cni-node', 'meshctl', 'istio-cni')],
             'kube-system': [('cilium-envoy', 'sidecar', 'cilium-envoy'), ('ztunnel', 'sidecar', 'ztunnel'),
                             ('cilium-ztunnel', 'sidecar', 'ztunnel'), ('cilium-operator', None, None),
                             ('cilium-', 'meshctl', 'cilium-agent')]}
MESHCTL = {}
# replicas of the namespace waypoint (mk.py amb-waypoint): one replica's few HBONE
# connections leave most of its Envoy workers idle, so the waypoint is spread over 8
WAYPOINT_REPLICAS = int(os.environ.get('OB_WAYPOINT_REPLICAS', '8'))


def mesh_of(group):
    for m in ('l5d', 'istio', 'ambient', 'cilium'):
        if group.startswith(m):
            return m
    return None

LOG = None


def log(*a):
    line = time.strftime('[%H:%M:%S] ') + ' '.join(str(x) for x in a)
    print(line, flush=True)
    if LOG:
        with open(LOG, 'a') as f:
            f.write(line + '\n')


def sh(cmd, check=True, **kw):
    r = subprocess.run(cmd, shell=isinstance(cmd, str), capture_output=True, text=True, **kw)
    if check and r.returncode:
        raise RuntimeError(f'{cmd!r} -> {r.returncode}: {r.stderr[-2000:]}')
    return r.stdout


def j1(cmd, check=True):
    return sh([J1, cmd], check=check)


def kubectl(*a, inp=None, check=True):
    return sh(['kubectl', *a], input=inp, check=check)


# ---------------------------------------------------------------- deployment

def deploy(group, mesh):
    kubectl('delete', 'ns', NS, '--ignore-not-found', '--wait=true', '--timeout=180s', check=False)
    kubectl('create', 'ns', NS)
    if mesh == 'istio':
        kubectl('label', 'ns', NS, 'istio-injection=enabled')
    elif mesh == 'ambient':
        kubectl('label', 'ns', NS, 'istio.io/dataplane-mode=ambient')
    elif group == 'cilium-zt':
        kubectl('label', 'ns', NS, 'io.cilium/mtls-enabled=true')
    kubectl('apply', '-f', '-', inp=sh([sys.executable, f'{HERE}/mk.py', group]))
    kubectl('-n', NS, 'wait', '--for=condition=Ready', 'pod', '--all', '--timeout=420s')
    pods = json.loads(kubectl('-n', NS, 'get', 'pods', '-o', 'json'))['items']
    assert len(pods) == NPODS, f'{len(pods)} pods'
    want = {'l5d': 'linkerd-proxy', 'istio': 'istio-proxy'}.get(mesh)
    for p in pods:
        names = [c['name'] for c in p['spec'].get('initContainers', []) + p['spec']['containers']]
        if want:
            assert want in names, f"{p['metadata']['name']} has no {want}: {names}"
        else:
            assert not {'linkerd-proxy', 'istio-proxy'} & set(names), names
    if mesh == 'ambient':       # istio-cni redirected every pod to ztunnel (it annotates them)
        for _ in range(30):
            pods = json.loads(kubectl('-n', NS, 'get', 'pods', '-o', 'json'))['items']
            off = [p['metadata']['name'] for p in pods
                   if p['metadata'].get('annotations', {}).get('ambient.istio.io/redirection') != 'enabled']
            if not off:
                break
            time.sleep(1)
        assert not off, f'not redirected to ztunnel: {off}'
    if mesh == 'cilium':        # every pod is a Cilium endpoint (the chained plugin ran)
        eps = json.loads(kubectl('-n', NS, 'get', 'ciliumendpoints', '-o', 'json'))['items']
        assert len(eps) == NPODS, f'{len(eps)} cilium endpoints'
    if group == 'cilium-zt':    # Cilium enrolled every pod: ztunnel (host network) runs a proxy in each
        for _ in range(60):
            m = sh(['curl', '-s', '--max-time', '5', 'http://127.0.0.1:15020/metrics'], check=False)
            n = sum(float(l.split()[-1]) for l in m.splitlines() if l.startswith('workload_manager_active_proxy_count'))
            if n >= NPODS:
                break
            time.sleep(1)
        assert n >= NPODS, f'ztunnel runs {n:.0f} in-pod proxies'


def apply_steps(group, steps):
    for s in steps:
        objs = sh([sys.executable, f'{HERE}/mk.py', group, s])
        if objs.strip():    # l5d-retry has no objects, only annotations
            kubectl('apply', '-f', '-', inp=objs)
        if s == 'amb-waypoint':
            kubectl('-n', NS, 'wait', '--for=condition=Programmed', 'gateway/waypoint', '--timeout=180s')
            kubectl('-n', NS, 'scale', 'deploy/waypoint', f'--replicas={WAYPOINT_REPLICAS}')
            kubectl('-n', NS, 'rollout', 'status', 'deploy/waypoint', '--timeout=180s')
            kubectl('label', '--overwrite', 'ns', NS, 'istio.io/use-waypoint=waypoint')
            kubectl('-n', NS, 'wait', '--for=condition=Ready', 'pod', '-l', 'gateway.networking.k8s.io/gateway-name=waypoint',
                    '--timeout=180s')
        if s == 'amb-ztlog-off':    # ztunnel's connection access log off until ztunnel restarts (ambient.sh restore)
            # ztunnel takes target=level directives (istioctl's logger:level form gets a 400)
            sh([ISTIOCTL, 'ztunnel-config', 'log', '--level', 'info,access=off'])
        if s in ('l5d-traffic', 'l5d-retry', 'l5d-cb'):
            ann = L5D_CB_ANN if s == 'l5d-cb' else L5D_ANN
            for svc in json.loads(kubectl('-n', NS, 'get', 'svc', '-o', 'json'))['items']:
                n = svc['metadata']['name']
                if not n.startswith(L5D_SKIP_SVC):
                    kubectl('-n', NS, 'annotate', '--overwrite', 'svc', n, *[f'{k}={v}' for k, v in ann.items()])


def evidence(group, steps, cfg):
    """What the policy steps (and the Cilium install) left in the data plane, read back from
    each mesh's own view after some load: ({check: value}, [failed checks]). A policy the API
    server accepted but the proxies do not apply fails here instead of measuring the base."""
    mesh, ev, bad = mesh_of(group), {}, []
    probe, port, svc = PROBE, PROBE_PORT, PROBE_SVC.split('.')[-1]     # a backend Service/pod, its gRPC service name

    def need(name, ok, val):
        ev[name] = val
        if not ok:
            bad.append(f'{name}: {val}')

    def txt(*cmd):
        return sh(list(cmd), check=False)
    gw = [s for s in steps if s in GW_STEPS]
    if gw:
        rs = json.loads(kubectl('-n', NS, 'get', 'httproutes.gateway.networking.k8s.io', '-o', 'json'))['items']
        conds = [c for r in rs for p in r.get('status', {}).get('parents', []) for c in p.get('conditions', [])]
        # only the status this mesh's controller wrote (istiod also marks routes during Linkerd runs)
        ctl = {'l5d': 'linkerd.io/policy-controller'}.get(mesh, 'istio.io/')
        for t in ('Accepted', 'ResolvedRefs'):
            n = sum(1 for r in rs if any(c['type'] == t and c['status'] == 'True'
                                         for p in r.get('status', {}).get('parents', []) if p.get('controllerName', '').startswith(ctl)
                                         for c in p.get('conditions', [])))
            need(f'httproutes {t} ({ctl})', n == len(rs) > 0, f'{n}/{len(rs)}')
        ev['httproute conditions'] = sorted({f"{c['type']}={c['status']}:{c.get('reason')}" for c in conds})
    if mesh == 'l5d' and set(steps) & {*GW_STEPS, 'l5d-cb', 'l5d-retry'}:
        low = txt(LINKERD, 'diagnostics', 'policy', '-n', NS, f'svc/{probe}', str(port), '-o', 'json').lower()
        if 'gw-regex' in steps or 'gw-all' in steps:
            need('l5d outbound regex', f'{svc.lower()}/[a-za-z]+' in low, low.count('regex'))
        if 'gw-regex50' in steps:
            need('l5d outbound 50 regexes', 'beta49' in low, low.count('regex'))
        if 'gw-split' in steps or 'gw-all' in steps:
            need('l5d outbound canary backend', f'{probe}-canary' in low, low.count('weight'))
        if 'gw-header' in steps or 'gw-all' in steps:
            need('l5d outbound header filter', 'x-mesh-route' in low, low.count('x-mesh-route'))
        if 'l5d-cb' in steps:
            need('l5d outbound failure accrual', 'consecutive' in low, low.count('consecutive'))
        if 'l5d-retry' in steps:
            need('l5d outbound retry', 'retry' in low, low.count('retry'))
    if mesh == 'l5d' and set(steps) & {'l5d-rl', 'l5d-traffic'}:
        out = txt(LINKERD, 'diagnostics', 'policy', '-n', NS, f'po/{pod_of(probe)}', str(port), '-o', 'json').lower().replace('_', '')
        need('l5d inbound rate limit', 'ratelimit' in out, out.count('ratelimit'))
    if mesh in ('istio', 'ambient'):
        if mesh == 'istio':
            client = f"{pod_of('frontend-1')}.{NS}"
        else:
            wp = json.loads(kubectl('-n', NS, 'get', 'pods', '-l', 'gateway.networking.k8s.io/gateway-name=waypoint', '-o', 'json'))['items']
            client = f"{wp[0]['metadata']['name']}.{NS}" if wp else None
        routes = txt(ISTIOCTL, 'proxy-config', 'route', client, '-o', 'json') if client and gw else ''
        if 'gw-regex' in steps or 'gw-all' in steps:
            need('envoy route regex', f'{svc}/[A-Za-z]+' in routes, routes.count('safeRegex'))
        if 'gw-regex50' in steps:
            need('envoy route 50 regexes', 'beta49' in routes, routes.count('safeRegex'))
        if 'gw-split' in steps or 'gw-all' in steps:
            need('envoy weighted clusters', 'weightedClusters' in routes and f'{probe}-canary' in routes, routes.count('weightedClusters'))
        if 'gw-header' in steps or 'gw-all' in steps:
            need('envoy request header added', 'x-mesh-route' in routes, routes.count('x-mesh-route'))
        if 'dr-cb' in steps and client:
            cl = txt(ISTIOCTL, 'proxy-config', 'cluster', client, '--fqdn', f'{probe}.{NS}.svc.cluster.local', '-o', 'json')
            need('envoy outlier detection', 'outlierDetection' in cl, cl.count('outlierDetection'))
        if 'istio-rl' in steps or 'istio-traffic' in steps:
            ls = txt(ISTIOCTL, 'proxy-config', 'listener', f'{pod_of(probe)}.{NS}', '-o', 'json')
            need('envoy local rate limit', 'local_ratelimit' in ls, ls.count('envoy.filters.http.local_ratelimit'))
        if 'istio-nometrics' in steps or 'amb-nometrics' in steps:
            # with every metric disabled istiod leaves the istio.stats filter out of the listeners
            ls = txt(ISTIOCTL, 'proxy-config', 'listener', client, '-o', 'json') if client else ''
            need('istio.stats filters gone', len(ls) > 1000 and '"istio.stats"' not in ls.replace(' ', ''),
                 f"{ls.replace(' ', '').count('"name":"istio.stats"')} istio.stats, {len(ls)} B of listeners")
        if 'amb-ztlog-off' in steps:
            lv = txt(ISTIOCTL, 'ztunnel-config', 'log')
            need('ztunnel access logger off', 'access=off' in lv, ' '.join(lv.split())[:200])
        if mesh == 'istio' and 'istio-log' in steps and group == 'istio-l4':
            # Envoy logs a TCP connection when it closes: the k6 connections to the frontends
            lg = txt('kubectl', '-n', NS, 'logs', pod_of('frontend-1'), '-c', 'istio-proxy', '--tail=50')
            n = sum(1 for l in lg.splitlines() if l.startswith('[20'))
            need('envoy tcp access log lines', n > 0, n)
    if mesh == 'cilium':
        cil = ['kubectl', '-n', 'kube-system', 'exec', 'ds/cilium', '-c', 'cilium-agent', '--']
        pol = txt(*cil, 'cilium-dbg', 'policy', 'get', '-o', 'json') if set(steps) & {'cil-authz50', 'cil-header', 'cil-all'} else ''
        if 'cil-authz50' in steps:
            need('cilium 50 path regexes', 'beta49' in pol, pol.count('beta'))
        if 'cil-header' in steps or 'cil-all' in steps:
            need('cilium header match ADD', 'x-mesh-route' in pol, pol.count('x-mesh-route'))
        if cfg in ('C0m-metrics', 'C2m-metrics', 'C2all-all'):
            m = txt('curl', '-s', '--max-time', '5', 'http://127.0.0.1:9965/metrics')
            need('hubble flow metrics', 'hubble_flows_processed_total' in m, m.count('\nhubble_'))
            if cfg != 'C0m-metrics':
                need('hubble http metrics', 'hubble_http_requests_total' in m, m.count('hubble_http_requests_total'))
        if cfg in ('C2l-log', 'C2m-metrics', 'C2all-all') and os.environ.get('CIL_HUBBLE_OFF') == '1':
            # Envoy's access log on, Hubble off (dsb-choibar diag10): no flows to read back; the agent must report
            # Hubble disabled (that the log reaches the agent: diag_live.sh's socket and goroutine records)
            st = txt(*cil, 'cilium-dbg', 'status')
            hub = next((l.strip() for l in st.splitlines() if l.strip().startswith('Hubble')), '')
            need('hubble disabled', 'Disabled' in hub, hub)
        elif cfg in ('C2l-log', 'C2m-metrics', 'C2all-all'):
            fl = txt(*cil, 'hubble', 'observe', '--type', 'l7', '--last', '5', '-o', 'compact')
            need('hubble L7 flows (envoy access log)', fl.count('\n') >= 3, fl.count('\n'))
        if cfg == 'C0n-nohubble':
            st = txt(*cil, 'cilium-dbg', 'status')
            hub = next((l.strip() for l in st.splitlines() if l.strip().startswith('Hubble')), '')
            need('hubble disabled', 'Disabled' in hub, hub)
    # the 11-06 policies too (2026-11-08): every configuration is read back before it is measured
    if mesh == 'l5d':
        if set(steps) & {'l5d-authz', 'l5d-authz-l4'}:
            # the inbound policy names the boutique identities (MeshTLSAuthentication) only when our
            # AuthorizationPolicy is in effect; the default all-unauthenticated policy names none
            inb = txt(LINKERD, 'diagnostics', 'policy', '-n', NS, f'po/{pod_of(probe)}', str(port), '-o', 'json').lower()
            need('l5d inbound authorization (boutique identities)', 'serviceaccount' in inb and NS in inb, inb.count('serviceaccount'))
        if group in ('l5d-log', 'l5d-trace', 'l5d-tracing'):
            spec = txt('kubectl', '-n', NS, 'get', 'pod', pod_of('frontend-1'), '-o', 'json')
            if group in ('l5d-log', 'l5d-trace'):
                need('l5d access log env', 'LINKERD2_PROXY_ACCESS_LOG' in spec, spec.count('LINKERD2_PROXY_ACCESS_LOG'))
                lg = txt('kubectl', '-n', NS, 'logs', pod_of('frontend-1'), '-c', 'linkerd-proxy', '--tail=50')
                n = sum(1 for l in lg.splitlines() if l.lstrip().startswith('{'))
                need('l5d access log lines (json)', n > 0, n)
            if group in ('l5d-trace', 'l5d-tracing'):
                need('l5d trace collector env', 'LINKERD2_PROXY_TRACE_COLLECTOR_SVC_ADDR' in spec,
                     spec.count('LINKERD2_PROXY_TRACE_COLLECTOR_SVC_ADDR'))
    if mesh in ('istio', 'ambient'):
        # inbound L7 policy runs at the server's sidecar (sidecar mode) or at the waypoint (ambient)
        server = f'{pod_of(probe)}.{NS}' if mesh == 'istio' else client
        if set(steps) & {'istio-authz', 'amb-authz'} and server:
            ls = txt(ISTIOCTL, 'proxy-config', 'listener', server, '-o', 'json')
            need('envoy http RBAC with our policy', 'envoy.filters.http.rbac' in ls and f'policy[{probe}]' in ls,
                 ls.count(f'policy[{probe}]'))
        if 'istio-authz-l4' in steps:
            ls = txt(ISTIOCTL, 'proxy-config', 'listener', f'{pod_of(probe)}.{NS}', '-o', 'json')
            need('envoy network RBAC with our policy', 'envoy.filters.network.rbac' in ls and f'policy[{probe}]' in ls,
                 ls.count(f'policy[{probe}]'))
        if 'amb-authz-l4' in steps:
            zp = txt(ISTIOCTL, 'ztunnel-config', 'policy')
            need('ztunnel L4 policy', probe in zp, ' '.join(l.split()[0] for l in zp.splitlines()[1:4] if l.split()))
        if set(steps) & {'istio-retry', 'amb-retry'} and client:
            rt = txt(ISTIOCTL, 'proxy-config', 'route', client, '-o', 'json').replace(' ', '')
            need('envoy route retry on unavailable + 10s timeout', '"retryOn":"unavailable"' in rt and '"timeout":"10s"' in rt,
                 rt.count('"retryOn":"unavailable"'))
        tel = set(steps) & {'istio-telemetry', 'amb-telemetry'}
        if (set(steps) & {'istio-log', 'amb-log'} or tel) and client:
            ls = txt(ISTIOCTL, 'proxy-config', 'listener', client, '-o', 'json')
            need('envoy access log to /dev/stdout', '/dev/stdout' in ls, ls.count('/dev/stdout'))
            if group != 'istio-l4':
                # every waypoint replica (one of several may not have served the light load), or frontend-1's sidecar
                pods = ([w['metadata']['name'] for w in wp] if mesh == 'ambient' else [client.split('.')[0]])
                n = 0
                for pod in pods:
                    lg = txt('kubectl', '-n', NS, 'logs', pod, '-c', 'istio-proxy', '--tail=50')
                    n += sum(1 for l in lg.splitlines() if l.startswith('[20'))
                need('envoy access log lines', n > 0, n)
        if (set(steps) & {'istio-tracing', 'amb-tracing'} or tel) and client:
            ls = txt(ISTIOCTL, 'proxy-config', 'listener', client, '-o', 'json')
            need('envoy opentelemetry tracer', 'envoy.tracers.opentelemetry' in ls, ls.count('envoy.tracers.opentelemetry'))
        if 'istio-notls' in steps:
            cl = txt(ISTIOCTL, 'proxy-config', 'cluster', client, '--fqdn', f'{probe}.{NS}.svc.cluster.local', '-o', 'json')
            need('client cluster without TLS', len(cl) > 100 and 'UpstreamTlsContext' not in cl, cl.count('UpstreamTlsContext'))
    if mesh == 'ambient' and 'amb-waypoint' in steps:
        # every connection between boutique pods goes through the waypoint: a connection opened before the namespace
        # used it would go around it (ztunnel's connection metrics, source side; Envoy's request counters are off)
        via = direct = 0
        for z in json.loads(kubectl('-n', 'istio-system', 'get', 'pods', '-l', 'app=ztunnel', '-o', 'json'))['items']:
            m = txt('kubectl', 'get', '--raw', f"/api/v1/namespaces/istio-system/pods/{z['metadata']['name']}:15020/proxy/metrics")
            for l in m.splitlines():
                if (l.startswith('istio_tcp_connections_opened_total{') and 'reporter="source"' in l
                        and f'source_workload_namespace="{NS}"' in l):
                    v = float(l.rsplit(' ', 1)[1])
                    if 'destination_workload="waypoint"' in l:
                        via += v
                    elif f'destination_workload_namespace="{NS}"' in l:
                        direct += v
        need('boutique connections via the waypoint, none direct', via > 0 and direct == 0, f'{via:.0f} via, {direct:.0f} direct')
    if mesh == 'cilium' and set(steps) & {'cil-l4', 'cil-l7', 'cil-authz'}:
        cil = ['kubectl', '-n', 'kube-system', 'exec', 'ds/cilium', '-c', 'cilium-agent', '--']
        # (the rules come back as JSON inside a JSON string: drop the escapes before matching keys)
        pol = txt(*cil, 'cilium-dbg', 'policy', 'get', '-o', 'json').replace('\\', '').replace(' ', '')
        st = txt(*cil, 'cilium-dbg', 'status', '--verbose')
        m = re.search(r'(\d+) redirects active', st)
        red = int(m.group(1)) if m else -1
        if 'cil-l4' in steps:
            # cilium-dbg shows the agent's rule form (Subject, L3, L4: ports, rules), not the CRD's fields
            need('cilium L3/L4 rule on the backend port, no L7 rule', f'"port":"{port}"' in pol and '"http"' not in pol,
                 pol.count('"port"'))
        if set(steps) & {'cil-l7', 'cil-authz'}:
            need('cilium L7 proxy redirects', red > 0, red)
        if 'cil-authz' in steps:
            need('cilium POST path rule', PROBE_SVC in pol and '"method":"POST"' in pol, pol.count(PROBE_SVC.split('.')[0] + '.'))
    return ev, bad


def smoke():
    bad = []
    for fe in FRONTENDS:
        for path in SMOKE_PATHS:
            code = sh(['curl', '-s', '-o', '/dev/null', '-w', '%{http_code}', '--max-time', '20', fe + path], check=False)
            if code not in ('200', '302'):
                bad.append((fe + path, code))
    return bad


def containers():
    """container id -> (pod, container, role, kind, cgroup dir), roles app|sidecar|redis. Besides
    the boutique pods: the mesh pods on NODE (MESH_PODS); their node agents go to MESHCTL."""
    ids = {}
    for root, dirs, _ in os.walk(f'{CG}/kubepods.slice'):
        for d in dirs:
            m = re.match(r'cri-containerd-([0-9a-f]+)\.scope$', d)
            if m:
                ids[m.group(1)] = os.path.join(root, d)
    out = {}
    MESHCTL.clear()
    pods = json.loads(kubectl('get', 'pods', '-A', '--field-selector', f'spec.nodeName={NODE}', '-o', 'json'))['items']
    for p in pods:
        pod, ns = p['metadata']['name'], p['metadata']['namespace']
        if ns == NS:
            mesh_role = mesh_kind = None
        else:
            hit = next((x for x in MESH_PODS.get(ns, []) if pod.startswith(x[0])), None)
            if not hit or not hit[1]:
                continue
            _, mesh_role, mesh_kind = hit
        for st in p['status'].get('initContainerStatuses', []) + p['status'].get('containerStatuses', []):
            cid = (st.get('containerID') or '').split('://')[-1]
            if cid in ids and st.get('state', {}).get('running'):
                name = st['name']
                if mesh_role:
                    role, kind = mesh_role, mesh_kind
                elif name in ('linkerd-proxy', 'istio-proxy'):
                    role = 'sidecar'
                    kind = 'waypoint' if p['metadata'].get('labels', {}).get('gateway.networking.k8s.io/gateway-name') else 'sidecar'
                else:
                    role, kind = ('redis' if pod == 'redis-cart' else 'app'), None
                try:
                    pid = int(open(f'{ids[cid]}/cgroup.procs').readline())
                except (OSError, ValueError):
                    pid = None
                c = {'pod': pod, 'ns': ns, 'container': name, 'role': role, 'kind': kind, 'cgroup': ids[cid],
                     'cgid': os.stat(ids[cid]).st_ino, 'pid': pid}
                (MESHCTL if role == 'meshctl' else out)[cid] = c
    return out


def check_containers(ctrs, group, steps):
    """One app container per pod, and the proxies this configuration should have."""
    mesh = mesh_of(group)
    apps = sum(1 for c in ctrs.values() if c['role'] != 'sidecar')
    kinds = {}
    for c in ctrs.values():
        if c['role'] == 'sidecar':
            kinds[c['kind']] = kinds.get(c['kind'], 0) + 1
    want = {'l5d': {'sidecar': NPODS}, 'istio': {'sidecar': NPODS},
            'ambient': {'ztunnel': 1, 'waypoint': WAYPOINT_REPLICAS if 'amb-waypoint' in steps else 0},
            'cilium': {'cilium-envoy': 1, 'ztunnel': int(group == 'cilium-zt')}}.get(mesh, {})
    assert apps == NPODS and all(kinds.get(k, 0) == v for k, v in want.items()) and set(kinds) <= set(want), \
        f'{apps} app containers, proxies {kinds}, want {want}'


def pod_netdev(ctrs):
    """Per pod network namespace: lo and eth0 packets (rx+tx), from one of its pids."""
    seen, lo, eth = set(), 0, 0
    for c in ctrs.values():
        # boutique pods only: node proxies may share the host's namespace
        if c['pod'] in seen or not c.get('pid') or c.get('ns', NS) != NS:
            continue
        try:
            for l in open(f"/proc/{c['pid']}/net/dev").readlines()[2:]:
                name, rest = l.split(':', 1)
                f = rest.split()
                if name.strip() == 'lo':
                    lo += int(f[1]) + int(f[9])
                elif name.strip() == 'eth0':
                    eth += int(f[1]) + int(f[9])
            seen.add(c['pod'])
        except OSError:
            pass
    return {'pods': len(seen), 'lo_pkts': lo, 'eth_pkts': eth}


# ---------------------------------------------------------------- measurement

def cpustat(path):
    d = {}
    try:
        for l in open(f'{path}/cpu.stat'):
            k, v = l.split()
            d[k] = int(v)
    except FileNotFoundError:
        pass
    return d


def ctxsw(ctrs):
    """Per container: {tid: [voluntary, nonvoluntary]} context switches, from /proc."""
    out = {}
    for k, c in ctrs.items():
        d = {}
        try:
            tids = open(f"{c['cgroup']}/cgroup.threads").read().split()
        except OSError:
            tids = []
        for t in tids:
            try:
                v = n = 0
                for l in open(f'/proc/{t}/status'):
                    if l.startswith('voluntary_ctxt_switches'):
                        v = int(l.split()[1])
                    elif l.startswith('nonvoluntary_ctxt_switches'):
                        n = int(l.split()[1])
                d[t] = [v, n]
            except OSError:
                pass
        out[k] = d
    return out


def thread_ticks(ctrs):
    """utime+stime (clock ticks) and name of every thread of the mesh proxies (role sidecar);
    with OB_APP_THREADS=1 of the application containers too."""
    out = {}
    for k, c in ctrs.items():
        if c['role'] != 'sidecar' and not (APP_THREADS and c['role'] == 'app'):
            continue
        t = {}
        try:
            pids = open(f"{c['cgroup']}/cgroup.procs").read().split()
        except OSError:
            continue
        for pid in pids:
            for f in glob.glob(f'/proc/{pid}/task/*/stat'):
                try:
                    st = open(f).read()
                except OSError:
                    continue
                v = st[st.rindex(')') + 2:].split()
                t[f.split('/')[4]] = (st[st.index('(') + 1:st.rindex(')')], int(v[11]) + int(v[12]))
        out[k] = t
    return out


# DIAG=1 (2026-11-03): more host counters in each snap (per-CPU time, interrupts, run-queue delay, idle
# states, network bytes) and a perf stat over each point's CPU window (top-down, IPC, SMT co-activity,
# DRAM); rate 0 measures the deployed app with no load. Off by default: the usual runs are unchanged.
DIAG = os.environ.get('DIAG') == '1'
PERF_EV = ['-e', '{slots,topdown-retiring,topdown-bad-spec,topdown-fe-bound,topdown-be-bound,topdown-mem-bound}',
           '-e', 'cycles,instructions,ref-cycles',
           # Granite Rapids CPU_CLK_UNHALTED.ONE_THREAD_ACTIVE / .REF_DISTRIBUTED: 1 - their ratio is the
           # share of core cycles with both hardware threads active
           '-e', 'cpu/event=0x3c,umask=0x02,name=one_thread_active/,cpu/event=0x3c,umask=0x08,name=ref_distributed/',
           '-e', 'uncore_imc/cas_count_read_sch0/,uncore_imc/cas_count_read_sch1/,'
                 'uncore_imc/cas_count_write_sch0/,uncore_imc/cas_count_write_sch1/']


def diag_snap():
    stat = open('/proc/stat').read().split('\n')
    lines = open('/proc/interrupts').read().split('\n')
    n = len(lines[0].split())
    irq = {}
    for l in lines[1:]:
        f = l.split()
        if f:
            cnt = [int(x) for x in f[1:1 + n] if x.isdigit()]
            irq[f[0].rstrip(':')] = [sum(cnt), ' '.join(f[1 + len(cnt):])]
    idle = {}
    for s in glob.glob('/sys/devices/system/cpu/cpu[0-9]*/cpuidle/state[0-9]*'):
        try:
            name, u, t = open(f'{s}/name').read().strip(), int(open(f'{s}/usage').read()), int(open(f'{s}/time').read())
        except OSError:
            continue
        e = idle.setdefault(name, [0, 0]); e[0] += u; e[1] += t   # entries, residency (us), all CPUs
    pk = lambda pat: sum(int(open(f).read()) for f in glob.glob(pat))
    return {'cpus': {l.split()[0]: [int(x) for x in l.split()[1:9]] for l in stat if re.match(r'cpu\d', l)},
            'irq': irq,
            # /proc/schedstat per CPU: rq_cpu_time, run_delay (ns waited on the run queue), timeslices
            'sched': {l.split()[0]: [int(x) for x in l.split()[7:10]] for l in open('/proc/schedstat') if l.startswith('cpu')},
            'cpuidle': idle,
            'veth_bytes': pk('/sys/class/net/veth*/statistics/[rt]x_bytes'), 'lo_bytes': pk('/sys/class/net/lo/statistics/[rt]x_bytes')}


def perfstat(d, secs):
    """With DIAG, a system-wide perf stat for secs into d/perfstat.csv (wait() it before the next perf)."""
    if not DIAG:
        return None
    return subprocess.Popen([SUDO, 'perf', 'stat', '-a', '-x,', '-o', f'{d}/perfstat.csv', *PERF_EV, '--', 'sleep', f'{secs:.1f}'],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def measure_idle(cfg, d, ctrs):
    """DIAG rate 0: the deployed app with no load over a CPU window as long as a point's."""
    os.makedirs(d, exist_ok=True)
    outside0 = wait_quiet(ctrs)
    a = snap(ctrs); ps = perfstat(d, A1 - A0 - 0.5); time.sleep(A1 - A0); b = snap(ctrs)
    if ps:
        ps.wait()
    json.dump({'a': a, 'b': b}, open(f'{d}/snap.json', 'w'))
    host, outside = busy_cores(a, b)
    dt = b['t'] - a['t']
    use = lambda pred: sum(b['cg'][k].get('usage_usec', 0) - a['cg'][k].get('usage_usec', 0) for k, v in ctrs.items() if pred(v)) / 1e6 / dt
    summ = {'cfg': cfg, 'rate': 0, 'rps': 0, 'host_busy': host, 'outside': outside, 'outside_before': outside0,
            'app_cores': use(lambda v: v['role'] != 'sidecar'), 'sidecar_cores': use(lambda v: v['role'] == 'sidecar')}
    json.dump(summ, open(f'{d}/summary.json', 'w'), indent=1)
    log(f"  {cfg} r0 (no load): host {host:.2f} app {summ['app_cores']:.2f} side {summ['sidecar_cores']:.2f} outside {outside:.2f} cores")
    return summ


def cpu_wait(ctrs):
    """Per application container, how long its threads waited for a CPU (OB_APP_THREADS=1): the sum of every
    thread's run-queue delay (ns, /proc/<pid>/task/<tid>/schedstat field 2) and the cgroup's cpu.pressure totals
    (us; some = at least one thread waited, full = every runnable thread waited)."""
    out = {}
    if not APP_THREADS:
        return out
    for k, c in ctrs.items():
        if c['role'] not in ('app', 'sidecar'):     # the proxies too (dsb-choibar bottleneck check, 2026-11-12)
            continue
        delay, n = 0, 0
        try:
            pids = open(f"{c['cgroup']}/cgroup.procs").read().split()
        except OSError:
            continue
        for pid in pids:
            for f in glob.glob(f'/proc/{pid}/task/*/schedstat'):
                try:
                    delay += int(open(f).read().split()[1]); n += 1
                except (OSError, IndexError, ValueError):
                    continue
        psi = {}
        try:
            for l in open(f"{c['cgroup']}/cpu.pressure"):
                psi[l.split()[0]] = int(l.rsplit('total=', 1)[1])
        except (OSError, IndexError, ValueError):
            pass
        out[k] = {'run_delay_ns': delay, 'threads': n, 'psi_us': psi}
    return out


PF1_NETDEV = os.environ.get('PF1_NETDEV', 'ens4f1np1')


def snap(ctrs):
    stat = open('/proc/stat').read().split('\n')
    cpu = [int(x) for x in stat[0].split()[1:9]]  # user nice system idle iowait irq softirq steal (USER_HZ)
    sirq = {l.split(':')[0].strip(): sum(int(x) for x in l.split(':')[1].split()) for l in open('/proc/softirqs').readlines()[1:]}
    def pk(pat):
        return sum(int(open(f).read()) for f in glob.glob(pat))
    # host-wide context switches and interrupts, and the interrupts and packets of the BlueField PF1 (0b:00.1:
    # DPUMesh's completions and wake-ups; the strawman's host-DPU network)
    proc = {l.split()[0]: int(l.split()[1]) for l in stat if l.startswith(('ctxt ', 'intr '))}
    pf1_irqs = sum(sum(int(x) for x in l.split(':', 1)[1].split()[:os.cpu_count()] if x.isdigit())
                   for l in open('/proc/interrupts') if '0000:0b:00.1' in l)
    return {'t': time.time(), 'ncpu': os.cpu_count(), 'online': open('/sys/devices/system/cpu/online').read().strip(),
            'cpu': cpu, 'softirqs': sirq, 'proc': proc, 'pf1_irqs': pf1_irqs,
            'pf1_pkts': pk(f'/sys/class/net/{PF1_NETDEV}/statistics/[rt]x_packets'),
            'veth_pkts': pk('/sys/class/net/veth*/statistics/[rt]x_packets'),
            'lo_pkts': pk('/sys/class/net/lo/statistics/[rt]x_packets'),   # host netns (not the pods')
            'pod_net': pod_netdev(ctrs),
            'ctxsw': ctxsw(ctrs),
            'cg': {k: cpustat(v['cgroup']) for k, v in ctrs.items()},
            'thr': thread_ticks(ctrs),
            'wait': cpu_wait(ctrs),
            'meshctl': {k: cpustat(v['cgroup']) for k, v in MESHCTL.items()},
            'kubepods': cpustat(f'{CG}/kubepods.slice'), 'system': cpustat(f'{CG}/system.slice'),
            'containerd': cpustat(f'{CG}/system.slice/containerd.service'),
            'kubelet': cpustat(f'{CG}/system.slice/kubelet.service'), 'user': cpustat(f'{CG}/user.slice'),
            **({'diag': diag_snap()} if DIAG else {})}


def busy_cores(a, b):
    """Host busy cores and the cores outside the boutique pods, between two snaps."""
    dt = b['t'] - a['t']
    idle = (b['cpu'][3] + b['cpu'][4] - a['cpu'][3] - a['cpu'][4]) / 100 / dt
    n = cpus_online(b['online'])
    host = n - idle
    pods = sum(b['cg'][k].get('usage_usec', 0) - a['cg'].get(k, {}).get('usage_usec', 0) for k in b['cg']) / 1e6 / dt
    return host, host - pods


def cpus_online(s):
    n = 0
    for part in s.split(','):
        lo, _, hi = part.partition('-')
        n += int(hi or lo) - int(lo) + 1
    return n


def others_running():
    """Another user's experiment on jet2 (jihoon's sweep fixtures)."""
    r = sh("pgrep -u jihoon -fa 'fixture|control.py|closed.py|idle.py|sweep' || true", check=False)
    return r.strip()


def wait_quiet(ctrs, limit=1.0):
    for i in range(60):
        o = others_running()
        if o:
            log('  WAIT another user is running:', o.splitlines()[0][:120]); time.sleep(30); continue
        a = snap(ctrs); time.sleep(5); b = snap(ctrs)
        host, outside = busy_cores(a, b)
        if outside < limit:
            return outside
        log(f'  WAIT host busy outside the pods {outside:.2f} cores'); time.sleep(10)
    raise RuntimeError('host never quiet')


# K6CSV=1 (2026-11-03): k6 also writes every sample (--out csv, gzipped) for per-URL latency; k6_csv fetches it
K6CSV = os.environ.get('K6CSV') == '1'
# NO_PROFILE=1, or a file HELPERS/no_profile when the run starts (2026-11-09): no perf record (10-14.5 s, inside k6's
# latency window), no bpftrace and no perf script after the point; for repeats that need only the CPU window and
# k6's latency
PROFILE = os.environ.get('NO_PROFILE') != '1' and not os.path.exists(f'{HELPERS}/no_profile')


def k6_start(tag, rate, warm, measure, prof):
    ts = time.time()
    csv = f'--out csv={K6}/out-{tag}.csv.gz ' if K6CSV else ''
    # only k6 goes to the background, with its own fds, so ssh returns at once
    j1(f"cd {K6}; rm -f out-{tag}.json; GOMAXPROCS=12 nohup taskset -c 4-15 ./k6 run -q --no-color "
       f"-e TARGET={','.join(FRONTENDS)} -e RATE={rate} -e WARM_S={warm} -e MEASURE_S={measure} -e PROF_S={prof} "
       f"-e OUT={K6}/out-{tag}.json {K6_ENV}{csv}{K6_SCRIPT} > k6-{tag}.log 2>&1 < /dev/null & echo $! > {K6}/pid-{tag}")
    return ts


def wrk2_start(tag, rate, warm, measure, prof):
    """one wrk2 per frontend for one point: the calibration, then MEASURE_S of recorded latency (warm and prof are
    k6's; not used)"""
    ts = time.time()
    n = len(FRONTENDS)
    t = max(1, WRK2_T // n)
    c = max(t, -(-wrk2_conns(rate) // n))
    dur = int(wrk2_cal_s(rate) + measure + 1)
    cmds = []
    for i, fe in enumerate(FRONTENDS):
        r = rate // n + (1 if i < rate % n else 0)
        cmds.append(f"{WRK2_LUA} nohup taskset -c 4-15 ./wrk -D exp -t {t} -c {c} -d {dur}s -L -R {r} -s {WRK2_SCRIPT} "
                    f"{fe if re.search(r':[0-9]+$', fe) else fe + ':80'} > out-{tag}-{i}.txt 2>&1 < /dev/null & echo $! >> pid-{tag}")
    # every wrk2 with its open-file soft limit at the hard limit: one file per connection (a machine whose login shell starts
    # at soft 1,024 refuses the connections above it: rapids4, 2026-11-14; jet1 starts at 1,048,576)
    j1(f"ulimit -n $(ulimit -Hn); cd {WRK2}; rm -f out-{tag}-*.txt pid-{tag}; " + '; '.join(cmds))
    return ts


def wrk2_one(txt):
    """one wrk2 -L output: requests, req/s, failures, and its latency distribution [(ms, cumulative count)]"""
    m = re.search(r'Detailed Percentile spectrum:.*?\n(.*?)#\[Mean', txt, re.S)
    spec = []
    for line in (m.group(1) if m else '').splitlines():
        p = line.split()
        if len(p) == 4 and re.match(r'^[0-9.]+$', p[0]):
            spec.append((float(p[0]), int(p[2])))
    mean = re.search(r'#\[Mean\s*=\s*([0-9.]+),', txt)
    mx = re.search(r'#\[Max\s*=\s*([0-9.]+),', txt)
    se = re.search(r'Socket errors: connect (\d+), read (\d+), write (\d+), timeout (\d+)', txt)
    non2xx = re.search(r'Non-2xx or 3xx responses:\s*(\d+)', txt)
    # failures: non-2xx/3xx responses and connect, read and write errors. wrk's 'timeout' count is left out (kept apart):
    # every 2 s it counts each connection whose last request started more than 2 s ago, idle or not
    return {'n': int(re.search(r'(\d+) requests in', txt).group(1)),
            'rps': float(re.search(r'Requests/sec:\s*([0-9.]+)', txt).group(1)),
            'bad': (int(non2xx.group(1)) if non2xx else 0) + (sum(int(x) for x in se.groups()[:3]) if se else 0),
            'timeouts': int(se.group(4)) if se else 0,
            'spec': spec, 'mean': float(mean.group(1)) if mean else None, 'max': float(mx.group(1)) if mx else None}


def wrk2_merge(outs):
    """the wrk2 runs of one point -> the fields of k6's summary that measure() reads (latency in ms; dropped is always
    0: wrk2 keeps its connections and counts a late send as latency)"""
    runs = [wrk2_one(o) for o in outs]
    total = sum(r['spec'][-1][1] for r in runs if r['spec'])
    vals = sorted({v for r in runs for v, _ in r['spec']})

    def pct(q):
        for v in vals:
            if sum(max([c for x, c in r['spec'] if x <= v] or [0]) for r in runs) >= q * total:
                return v
        return vals[-1] if vals else None
    n, rps, bad = sum(r['n'] for r in runs), sum(r['rps'] for r in runs), sum(r['bad'] for r in runs)
    mean = (sum(r['mean'] * r['spec'][-1][1] for r in runs if r['mean'] is not None and r['spec']) / total
            if total else None)
    return {'reqs': {'count': rps * MEASURE_S, 'rate': rps, 'total': n, 'recorded': total},
            'dur': {'p(50)': pct(0.5), 'p(90)': pct(0.9), 'p(99)': pct(0.99), 'p(99.9)': pct(0.999), 'avg': mean,
                    'max': max((r['max'] for r in runs if r['max'] is not None), default=None)},
            'failed': {'rate': bad / n if n else 1.0, 'count': bad, 'wrk_timeouts': sum(r['timeouts'] for r in runs)},
            'dropped': {'count': 0},
            'loadgen': f'wrk2 x{len(runs)}: -t {WRK2_T // len(runs)} -c {WRK2_C} -D exp -s {WRK2_SCRIPT}',
            'wrk2_c': [int(m.group(1)) for o in outs for m in [re.search(r'threads and (\d+) connections', o)] if m]}


class Wrk2Connect(RuntimeError):
    """a wrk2 process could not open its connections (the frontend refused or was unreachable at its start)"""


def endpoints_state():
    """the frontends' endpoints as Kubernetes has them (ready / serving / terminating per address), for the log"""
    out = kubectl('-n', NS, 'get', 'endpointslices', '-o', 'json', check=False)
    try:
        return [(s['metadata']['name'], [(e.get('addresses'), e.get('conditions')) for e in s.get('endpoints') or []])
                for s in json.loads(out)['items'] if 'frontend' in s['metadata']['name']]
    except ValueError:
        return out[-300:]


def wrk2_wait(tag, timeout=200, d=None):
    t = time.time()
    while time.time() - t < timeout:
        out = j1(f"cd {WRK2}; for p in $(cat pid-{tag}); do kill -0 $p 2>/dev/null && echo running && exit; done; "
                 f"echo done", check=False)
        if 'running' not in out:
            outs = [j1(f'cat {WRK2}/out-{tag}-{i}.txt', check=False) for i in range(len(FRONTENDS))]
            if d:
                for i, o in enumerate(outs):
                    open(f'{d}/wrk2-{i}.txt', 'w').write(o)
            bad = [i for i, o in enumerate(outs) if 'requests in' not in o]
            if bad:
                cls = Wrk2Connect if any('unable to connect' in outs[i] for i in bad) else RuntimeError
                raise cls(f'wrk2 {tag}: no result from {bad}: {outs[bad[0]][-300:]}')
            j1(f'cd {WRK2}; rm -f out-{tag}-*.txt pid-{tag}', check=False)
            return wrk2_merge(outs)
        time.sleep(2)
    raise RuntimeError(f'wrk2 {tag}: still running after {timeout} s')


def k6_csv(tag, d):
    """With K6CSV, move k6's samples of this point from jet1 to d/k6.csv.gz."""
    if K6CSV:
        with open(f'{d}/k6.csv.gz', 'wb') as f:
            subprocess.run([J1, f'cat {K6}/out-{tag}.csv.gz && rm -f {K6}/out-{tag}.csv.gz'], stdout=f, check=False)


def k6_wait(tag, timeout=200):
    t = time.time()
    while time.time() - t < timeout:
        out = j1(f"kill -0 $(cat {K6}/pid-{tag}) 2>/dev/null && echo running || cat {K6}/out-{tag}.json 2>/dev/null || echo missing", check=False)
        if not out.startswith('running'):
            if out.startswith('missing'):
                raise RuntimeError(f'k6 {tag}: no summary; log: ' + j1(f'tail -5 {K6}/k6-{tag}.log', check=False))
            return json.loads(out)
        time.sleep(3)
    raise RuntimeError(f'k6 {tag} did not finish')


def light_load(seconds, rate=250):
    tag = f'light-{int(time.time())}'
    if WRK2_ALL:        # a wrk2 that could not connect: once more, 5 s later (dsb-choibar 2026-11-12: one did, at Istio's)
        for k in (1, 2):
            try:
                wrk2_start(f'{tag}-{k}', rate, 0, seconds, 0)
                return wrk2_wait(f'{tag}-{k}', timeout=seconds + 120)
            except Wrk2Connect as e:
                if k == 2:
                    raise
                log(f'  light load: {e}; frontend endpoints {json.dumps(endpoints_state())[:400]}; again in 5 s')
                time.sleep(5)
    k6_start(tag, rate, 1, seconds, 0)
    return k6_wait(tag, timeout=seconds + 120)


BPF = r'''
tracepoint:raw_syscalls:sys_enter { @sys[cgroup] = count(); }
tracepoint:sched:sched_switch { @sw[cgroup, args->prev_state == 0 ? 1 : 0] = count(); }
tracepoint:irq:softirq_entry { @sirq[args->vec] = count(); }
interval:s:%d { exit(); }
'''


def measure(cfg, rate, d, ctrs):
    if rate == 0:
        return measure_idle(cfg, d, ctrs)
    os.makedirs(d, exist_ok=True)
    outside0 = wait_quiet(ctrs)
    tag = f'{cfg}-{rate}-{int(time.time())}'
    t0 = (wrk2_start if LOADGEN == 'wrk2' else k6_start)(tag, rate, WARM_S, MEASURE_S, PROF_S)
    until = lambda s: time.sleep(max(0, t0 + s - time.time()))
    if time.time() - t0 > 5:
        raise RuntimeError(f'k6 start took {time.time() - t0:.0f} s')
    until(A0); a = snap(ctrs); ps = perfstat(d, A1 - A0 - 0.5)
    until(A1); b = snap(ctrs)
    if ps:
        ps.wait()
    if PROFILE:
        until(B0)
        sh([SUDO, 'perf', 'record', '-q', '-a', '-e', 'cycles', '-F', '499', '--call-graph', 'lbr', '--all-cgroups',
            '-o', f'{d}/perf.data', '--', 'sleep', str(B_S)])
    bpf = ''
    if PROFILE and C_S > 0:
        until(C0)
        bpf = sh([SUDO, 'bpftrace', '-f', 'json', '-e', BPF % C_S], check=False)
    res = wrk2_wait(tag, d=d) if LOADGEN == 'wrk2' else k6_wait(tag)
    k6_csv(tag, d)
    json.dump(res, open(f'{d}/k6.json', 'w'), indent=1)
    json.dump({'a': a, 'b': b}, open(f'{d}/snap.json', 'w'))
    open(f'{d}/bpf.json', 'w').write(bpf)
    host, outside = busy_cores(a, b)
    dt = b['t'] - a['t']
    side = sum(b['cg'][k].get('usage_usec', 0) - a['cg'][k].get('usage_usec', 0) for k, v in ctrs.items() if v['role'] == 'sidecar') / 1e6 / dt
    app = sum(b['cg'][k].get('usage_usec', 0) - a['cg'][k].get('usage_usec', 0) for k, v in ctrs.items() if v['role'] != 'sidecar') / 1e6 / dt
    # the mesh proxies by kind (sidecar, ztunnel, waypoint, cilium-envoy) and the node agents
    by_kind = {}
    for k, v in ctrs.items():
        if v['role'] == 'sidecar':
            by_kind[v['kind']] = by_kind.get(v['kind'], 0) + (b['cg'][k].get('usage_usec', 0) - a['cg'][k].get('usage_usec', 0)) / 1e6 / dt
    ctl = {}
    for k, v in MESHCTL.items():
        if k in a['meshctl'] and k in b['meshctl']:
            ctl[v['kind']] = ctl.get(v['kind'], 0) + (b['meshctl'][k].get('usage_usec', 0) - a['meshctl'][k].get('usage_usec', 0)) / 1e6 / dt
    # each proxy kind's busiest thread: the proxy is bounded by its threads when one nears a core
    top, hz = {}, os.sysconf('SC_CLK_TCK')
    for k, v in ctrs.items():
        if v['role'] == 'sidecar':
            ta = a['thr'].get(k, {})
            for tid, (comm, ticks) in b['thr'].get(k, {}).items():
                c = (ticks - ta[tid][1]) / hz / dt if tid in ta else 0
                if c > top.get(v['kind'], [0])[0]:
                    top[v['kind']] = [c, f"{v['pod']}/{comm}"]
    rps = res['reqs']['count'] / MEASURE_S if res.get('reqs') else 0   # k6's rate divides by the whole run
    p99 = res['dur']['p(99)'] if res.get('dur') else None
    fail = res['failed']['rate'] if res.get('failed') else None
    drop = (res.get('dropped') or {}).get('count', 0)
    summ = {'cfg': cfg, 'rate': rate, 'rps': rps, 'p50_ms': res['dur']['p(50)'], 'p99_ms': p99, 'fail_rate': fail,
            'dropped': drop, 'app_cores': app, 'sidecar_cores': side, 'host_busy': host, 'outside': outside,
            'outside_before': outside0, 'ms_per_req': (app + side) * 1000 / rps if rps else None,
            'proxy_cores_by_kind': by_kind, 'meshctl_cores': ctl, 'proxy_max_thread': top}
    json.dump(summ, open(f'{d}/summary.json', 'w'), indent=1)
    log(f'  {cfg} r{rate}: {rps:.0f} rps p50 {res["dur"]["p(50)"]:.1f} p99 {p99:.1f} ms fail {fail:.4f} drop {drop} | '
        f'app {app:.2f} side {side:.2f} host {host:.2f} outside {outside:.2f} cores | {summ["ms_per_req"]:.2f} ms/req'
        + (' | ' + ' '.join(f'{k} {v:.2f}' for k, v in sorted({**by_kind, **ctl}.items())) if set(by_kind) - {'sidecar'} or ctl else '')
        + (' | max thread ' + ' '.join(f'{k} {v[0]:.2f} ({v[1]})' for k, v in sorted(top.items())) if top else ''))
    if not PROFILE:
        return summ
    # symbolize while the containers (and their binaries) are still there
    t = time.time()
    sh(f"{SUDO} nice -n 10 perf script -i {d}/perf.data --no-inline -F comm,pid,tid,cpu,time,period,ip,sym,dso,cgroup "
       f"2>/dev/null | gzip -1 > {d}/perf.txt.gz && {SUDO} rm -f {d}/perf.data", check=False)
    log(f'  perf script {time.time() - t:.0f} s, {os.path.getsize(d + "/perf.txt.gz") >> 20} MB')
    return summ


def main():
    global LOG
    ap = argparse.ArgumentParser()
    ap.add_argument('res')
    ap.add_argument('--reps', default='1,2,3')
    ap.add_argument('--rates', default='1000,2000')
    ap.add_argument('--only', default='')
    ap.add_argument('--dry', action='store_true')
    a = ap.parse_args()
    os.makedirs(a.res, exist_ok=True)
    LOG = f'{a.res}/run.log'
    rates = [int(x) for x in a.rates.split(',')]
    only = set(a.only.split(',')) - {''}
    log('start', json.dumps(vars(a)), 'cpu:', sh('cat /sys/devices/system/cpu/smt/control /sys/devices/system/cpu/intel_pstate/no_turbo '
        '/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor').split())
    for rep in a.reps.split(','):
        for dep, group, pre, cfgs in PLAN:
            cfgs = [c for c in cfgs if not only or c[0] in only]
            if not cfgs:
                continue
            mesh = mesh_of(group)
            try:
                log(f'== rep{rep} deploy {dep} ({group}, pre {pre})')
                deploy(group, mesh)
                apply_steps(group, pre)
                if pre:
                    time.sleep(15)
                bad = smoke()
                if bad:
                    raise RuntimeError(f'smoke failed: {bad[:4]}')
                ctrs = containers()
                check_containers(ctrs, group, pre)
                light_load(40)                       # warm the runtimes and connections
                for cfg, steps in cfgs:
                    if steps:
                        apply_steps(group, steps)
                        light_load(25 if mesh == 'l5d' else 50)   # settle: drained listeners, policy watches
                        bad = smoke()
                        if bad:
                            raise RuntimeError(f'smoke failed after {steps}: {bad[:4]}')
                    meta = {'cfg': cfg, 'deployment': dep, 'group': group, 'pre': pre, 'steps': steps, 'rep': rep,
                            'containers': ctrs, 'mesh': mesh}
                    for rate in rates:
                        d = f'{a.res}/{cfg}/rep{rep}/r{rate}'
                        os.makedirs(d, exist_ok=True)
                        json.dump(meta, open(f'{d}/meta.json', 'w'), indent=1)
                        measure(cfg, rate, d, ctrs)
            except Exception as e:
                log(f'!! rep{rep} {dep}: {e}')
    kubectl('delete', 'ns', NS, '--ignore-not-found', '--wait=false', check=False)
    log('done')


if __name__ == '__main__':
    main()
