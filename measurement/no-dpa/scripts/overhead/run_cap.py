#!/usr/bin/env python3
"""run_cap.py RESULTS_DIR CFG: the DPU capacity microbench (DPUMesh measurement/microbench, 2026-11-19).

One HTTP/2 request type, light on the host so the DPU proxy fills before the host does: h2load (nghttp2) GETs a
64-byte object from nghttpd (nghttp2's server), both in pods on jet2 (chrooted into the host, as the OB pods).
CAP_SERVERS server pods behind one Service (ClusterIP 10.99.7.1:8080); CAP_CLIENTS client pods open CAP_CONNS
connections in all (an even share each) to that ClusterIP. Per point every client runs h2load for CAP_WARM s
of warm-up and CAP_DUR s measured with k streams outstanding per connection (closed loop), for k in CAP_KS.

CFGs (the DPU side as run_dpucp.py's configurations of the same step; policies as measurement/two_node/rpc):
  N0          no mesh: the client pods reach the ClusterIP over kube-proxy and the pod network (no DPU)
  L1-l7       step 1, stock Linkerd on the DPU over host-DPU TCP (run_dpucp L2-l7: STRAWMAN_OB=ob-bench-l5dnode)
  S2-l7       step 2, DPUMesh's node proxy over host-DPU TCP (run_dpucp S2-l7: the TCP entrance)
  D3-l7       step 3, DPUMesh over DMA (run_dpucp D2-l7); h2load and nghttpd through libdpumesh_preload.so
  *all-all    the same with every policy of the earlier measurements on the server: HTTPRoute (path regex + header
              match, a request header added, 90/10 to a canary Service of the same pods, 10 s timeout), authorization
              (Server, HTTPRoute, AuthorizationPolicy requiring the namespace's mesh identities), a local rate limit far
              above the load, retries and timeout, failure accrual (Service annotations), and the proxy's access log
              (json) and tracing. The stock proxy applies only the outbound ones (it serves no inbound pass).
Environment as run_dpucp.py for the DPU (STRAWMAN_OB, STRAWMAN_PROXY_ENV, STRAWMAN_IRQ_CPUS, STRAWMAN_RFS, DPU_OB,
DPU_PROXY_ENV, START_ENV, IRQ_CPUS, DPU_REV). Per point: h2load's requests/s, outcomes and request-time statistics
summed over the clients; jet2's busy cores minus login sessions, the server and client pods' cores; the DPU's busy
cores per CPU with user / system / softirq, the proxy's cores and its threads. The CPU window lies inside every
client's measured window."""
import json, os, re, subprocess, sys, threading, time

import run as R
import run_dpucp as P
import vfpath as V
import run_dpumesh as D
import run_wake as W

NS = R.NS                       # boutique: the DPU proxies' identities and policy lookups are set up for it
HOME = '/home/jukebox'
SVC, PORT = 'h2srv', 8080
# CAP_SERVICES Services, each with its own server pods and its own share of the connections (one Service would leave the
# stock proxy's one per-Service request queue as the limit; the applications measured so far have many Services)
N_SVC = int(os.environ.get('CAP_SERVICES', '15'))
SRV_PER_SVC = int(os.environ.get('CAP_SERVERS_PER_SVC', '1'))
SVCS = [{'name': f'{SVC}{i}', 'ip': f'10.99.7.{i}', 'canary': f'{SVC}{i}-canary', 'canary_ip': f'10.99.8.{i}'}
        for i in range(1, N_SVC + 1)]
URL = lambda sv: f"http://{sv['ip']}:{PORT}/x"
IDENTITY = 'default.boutique.serviceaccount.identity.linkerd.cluster.local'
WWW = os.environ.get('CAP_WWW', f'{HOME}/opt/capbench/www')
LIB = os.environ.get('CAP_LIB', f'{HOME}/DPUMesh-allpr/build/lib')
N_SRV = N_SVC * SRV_PER_SVC
SRV_THREADS = int(os.environ.get('CAP_SERVER_THREADS', '2'))
N_CLI = int(os.environ.get('CAP_CLIENT_PODS', '2'))
CONNS = int(os.environ.get('CAP_CONNS', '60'))
PROC_CONNS = 30            # the host library opens at most 32 DPUMesh connections per process
CLI_THREADS = int(os.environ.get('CAP_CLIENT_THREADS', '2'))
KS = [int(x) for x in os.environ.get('CAP_KS', '1,2,4,8,16,32,64').split(',')]
# h2load counts its warm-up from each thread's start, while it connects: the DPU opens a DMA flow in ~0.15 s, one after
# another, so 60 connections take ~9 s and the warm-up must cover that
WARM, DUR = int(os.environ.get('CAP_WARM', '15')), int(os.environ.get('CAP_DUR', '10'))
PRIME_S = int(os.environ.get('CAP_PRIME_S', '25'))   # the unmeasured run before the sweep (every worker's backend flows)
# the CPU window: from 1 s after the last h2load thread started its measured phase to 1 s before the first one ends
W_IN, W_OUT = 1.0, 1.0
POLICY_STEPS = ['gw-all', 'l5d-authz', 'l5d-traffic', 'l5d-retry', 'l5d-cb']
POLICY_PENV = os.environ.get('CAP_POLICY_PENV', 'ACCESS_LOG=json TRACE=1')
# cfg -> (kind, stock, policies)
CFGS = {'N0': ('tcp', False, False)}
for p, pol in (('l7', False), ('all', True)):
    name = lambda s: f'{s}-l7' if not pol else f'{s}all-all'
    CFGS[name('L1')] = ('strawman', True, pol)
    CFGS[name('S2')] = ('strawman', False, pol)
    CFGS[name('D3')] = ('l5d', False, pol)
PLACE = {'nodeSelector': {'kubernetes.io/hostname': 'jet2'},
         'tolerations': [{'key': 'dpumesh.io/bench', 'operator': 'Exists', 'effect': 'NoSchedule'}]}
# the DPU proxy's policy lookups as one of these pods (the env.sh defaults name OB pods)
CP_OVERRIDE = (f"CP_POLICY_WORKLOAD='{{\"ns\":\"{NS}\",\"pod\":\"{SVC}1-1\"}}' "
               f"CP_DESTINATION_CONTEXT='{{\"ns\":\"{NS}\",\"nodeName\":\"jet2\",\"pod\":\"h2cli-1\"}}'")
WORKLOADS = ''.join(f'{ip} {json.dumps({"ns": NS, "pod": f"{sv['name']}-1"}, separators=(",", ":"))}\n'
                    for sv in SVCS for ip in (sv['ip'], sv['canary_ip']))


def dmesh_env(server, sv=None):
    e = {'LD_PRELOAD': f'{LIB}/libdpumesh_preload.so', 'LD_LIBRARY_PATH': LIB, 'DPUMESH_WORKLOAD': IDENTITY,
         'DPUMESH_PCI_ADDR': '0b:00.1', 'DPUMESH_REVERSE': 'dpu-dma', 'DPUMESH_BROKER': 'off', 'DPUMESH_POD_IP': '$POD_IP'}
    if server:
        e.update(DPUMESH_PORT=str(PORT), DPUMESH_BACKEND_MAX='16')
    else:
        e['DPUMESH_TARGETS'] = f"{sv['ip']}:{PORT}"
    return e


def shell(env, cmd):
    envs = ' '.join(f'{k}="{v}"' for k, v in env.items())
    return f'export HOME={HOME}; cd {HOME} && exec env {envs} {cmd}'


def pod(name, app, script, labels=None, annotations=None):
    return {'apiVersion': 'v1', 'kind': 'Pod',
            'metadata': {'name': name, 'namespace': NS, 'labels': {'app': app, **(labels or {})}, 'annotations': annotations or {}},
            'spec': {'terminationGracePeriodSeconds': 5, 'restartPolicy': 'Never', **PLACE,
                     'containers': [{'name': 'main', 'image': 'docker.io/library/redis:alpine',
                                     'command': ['chroot', '/host', '/bin/bash', '-c',
                                                 'ulimit -l unlimited && exec /usr/bin/setpriv --reuid=1002 --regid=1002 '
                                                 '--init-groups /bin/bash -c "$0"', script],
                                     'env': [{'name': 'POD_IP', 'valueFrom': {'fieldRef': {'fieldPath': 'status.podIP'}}}],
                                     'securityContext': {'privileged': True},
                                     'resources': {'requests': {'cpu': '100m', 'memory': '64Mi'}},
                                     'volumeMounts': [{'name': 'host', 'mountPath': '/host'}]}],
                     'volumes': [{'name': 'host', 'hostPath': {'path': '/'}}]}}


def service(name, ip, app, ann=None):
    return {'apiVersion': 'v1', 'kind': 'Service', 'metadata': {'name': name, 'namespace': NS, 'annotations': ann or {}},
            'spec': {'clusterIP': ip, 'selector': {'app': app}, 'ports': [{'name': 'http', 'port': PORT, 'targetPort': PORT}]}}


def policy_objects():
    """mk_fortio.py's Linkerd steps (measurement/two_node/rpc) for every Service: gw-all, l5d-authz, l5d-traffic;
    l5d-retry and l5d-cb are the Service annotations (service())."""
    hit = {'path': {'type': 'RegularExpression', 'value': '/[a-z]+'},
           'headers': [{'type': 'RegularExpression', 'name': 'user-agent', 'value': 'h2load.*'}]}
    add = [{'type': 'RequestHeaderModifier', 'requestHeaderModifier': {'add': [{'name': 'x-mesh-route', 'value': 'canary'}]}}]
    out = [{'apiVersion': 'policy.linkerd.io/v1alpha1', 'kind': 'MeshTLSAuthentication', 'metadata': {'name': 'cap-mesh', 'namespace': NS},
            'spec': {'identities': [f'*.{NS}.serviceaccount.identity.linkerd.cluster.local']}}]
    for sv in SVCS:
        n = sv['name']
        sel = {'matchExpressions': [{'key': 'app', 'operator': 'In', 'values': [n]}]}
        split = [{'name': n, 'port': PORT, 'weight': 90}, {'name': sv['canary'], 'port': PORT, 'weight': 10}]
        out += [
            {'apiVersion': 'gateway.networking.k8s.io/v1', 'kind': 'HTTPRoute', 'metadata': {'name': n, 'namespace': NS},
             'spec': {'parentRefs': [{'group': '', 'kind': 'Service', 'name': n, 'port': PORT}],
                      'rules': [{'matches': [hit], 'filters': add, 'backendRefs': split, 'timeouts': {'request': '10s'}}]}},
            {'apiVersion': 'policy.linkerd.io/v1beta3', 'kind': 'Server', 'metadata': {'name': n, 'namespace': NS},
             'spec': {'podSelector': sel, 'port': PORT}},
            {'apiVersion': 'policy.linkerd.io/v1beta3', 'kind': 'HTTPRoute', 'metadata': {'name': f'{n}-inbound', 'namespace': NS},
             'spec': {'parentRefs': [{'group': 'policy.linkerd.io', 'kind': 'Server', 'name': n}],
                      'rules': [{'matches': [{'path': {'type': 'PathPrefix', 'value': '/'}}]}]}},
            {'apiVersion': 'policy.linkerd.io/v1alpha1', 'kind': 'AuthorizationPolicy', 'metadata': {'name': n, 'namespace': NS},
             'spec': {'targetRef': {'group': 'policy.linkerd.io', 'kind': 'HTTPRoute', 'name': f'{n}-inbound'},
                      'requiredAuthenticationRefs': [{'group': 'policy.linkerd.io', 'kind': 'MeshTLSAuthentication', 'name': 'cap-mesh'}]}},
            {'apiVersion': 'policy.linkerd.io/v1alpha1', 'kind': 'HTTPLocalRateLimitPolicy', 'metadata': {'name': n, 'namespace': NS},
             'spec': {'targetRef': {'group': 'policy.linkerd.io', 'kind': 'Server', 'name': n}, 'total': {'requestsPerSecond': 1000000}}}]
    return out


SVC_ANN = {'retry.linkerd.io/http': '5xx', 'retry.linkerd.io/grpc': 'unavailable', 'retry.linkerd.io/limit': '2',
           'timeout.linkerd.io/request': '10s', 'balancer.linkerd.io/failure-accrual': 'consecutive',
           'balancer.linkerd.io/failure-accrual-consecutive-max-failures': '5'}


def deploy(kind, policy, setup=None):
    """servers, Services, client pods; with STRAWMAN_VF=1 on a TCP strawman configuration (2026-11-22) every pod gets the
    vf-wait init container and setup() (vfpath.setup: VFs, DPU rules, ready marks) runs once their sandboxes exist"""
    vf = V.VF and kind == 'strawman'
    R.kubectl('delete', 'ns', NS, '--ignore-not-found', '--wait=true', '--timeout=180s', check=False)
    R.kubectl('create', 'ns', NS)
    dm = kind == 'l5d'
    docs = []
    ann = SVC_ANN if policy else None
    for sv in SVCS:
        for j in range(1, SRV_PER_SVC + 1):
            env = dmesh_env(True) if dm else {}
            docs.append(pod(f"{sv['name']}-{j}", sv['name'], shell(env, f'nghttpd --no-tls -a 0.0.0.0 -n {SRV_THREADS} -d {WWW} {PORT}'),
                            labels={'linkerd.io/control-plane-ns': 'linkerd'},
                            annotations={'config.linkerd.io/skip-inbound-ports': str(PORT)}))
        docs.append(service(sv['name'], sv['ip'], sv['name'], ann))
        if policy:
            docs.append(service(sv['canary'], sv['canary_ip'], sv['name'], ann))
    for i in range(1, N_CLI + 1):
        docs.append(pod(f'h2cli-{i}', 'h2cli', 'exec sleep infinity'))
    if vf:
        for d in docs:
            if d['kind'] == 'Pod':
                V.add_init(d['spec'])
    R.kubectl('apply', '-f', '-', inp='\n---\n'.join(json.dumps(d) for d in docs))
    if vf:
        setup()
    R.kubectl('-n', NS, 'wait', '--for=condition=Ready', 'pod', '--all', '--timeout=300s')
    if policy:
        R.kubectl('apply', '-f', '-', inp='\n---\n'.join(json.dumps(d) for d in policy_objects()))
        time.sleep(15)


def h2load_cmd(conns, k, warm, dur, sv):
    # line-buffered, so its phase lines ("Main benchmark duration is started for thread #n") arrive as they happen
    return f'stdbuf -oL h2load -c {conns} -m {k} -t {min(CLI_THREADS, conns)} -D {dur} --warm-up-time {warm} {URL(sv)}'


def exec_client(i, cmd, env):
    script = shell(env, cmd)
    return subprocess.Popen(['kubectl', '-n', NS, 'exec', f'h2cli-{i}', '--', 'chroot', '/host', '/bin/bash', '-c',
                             'ulimit -l unlimited && exec /usr/bin/setpriv --reuid=1002 --regid=1002 --init-groups /bin/bash -c "$0"',
                             script], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)


UNIT = {'us': 1e-3, 'ms': 1.0, 's': 1e3}


def parse_h2load(out):
    r = {}
    m = re.search(r'finished in ([0-9.]+)s, ([0-9.]+) req/s', out)
    if m:
        r['secs'], r['rps'] = float(m.group(1)), float(m.group(2))
    m = re.search(r'requests: (\d+) total, (\d+) started, (\d+) done, (\d+) succeeded, (\d+) failed, (\d+) errored, (\d+) timeout', out)
    if m:
        r.update(zip(('total', 'started', 'done', 'succeeded', 'failed', 'errored', 'timeout'), map(int, m.groups())))
    m = re.search(r'status codes: (\d+) 2xx, (\d+) 3xx, (\d+) 4xx, (\d+) 5xx', out)
    if m:
        r.update(zip(('s2xx', 's3xx', 's4xx', 's5xx'), map(int, m.groups())))
    m = re.search(r'time for request:\s+([0-9.]+)(us|ms|s)\s+([0-9.]+)(us|ms|s)\s+([0-9.]+)(us|ms|s)\s+([0-9.]+)(us|ms|s)', out)
    if m:
        g = m.groups()
        r['req_ms'] = {n: float(g[2 * j]) * UNIT[g[2 * j + 1]] for j, n in enumerate(('min', 'max', 'mean', 'sd'))}
    return r


def client_env(kind, sv):
    return dmesh_env(False, sv) if kind == 'l5d' else {}


class Client:
    """One h2load process (kubectl exec into a client pod) whose output lines are read, with their arrival times,
    as they come."""
    def __init__(self, pod, kind, conns, k, warm, dur, sv):
        self.threads = min(CLI_THREADS, conns)
        self.p = exec_client(pod, h2load_cmd(conns, k, warm, dur, sv), client_env(kind, sv))
        self.lines = []
        self.t = threading.Thread(target=self.read, daemon=True)
        self.t.start()

    def read(self):
        for l in iter(self.p.stdout.readline, ''):
            self.lines.append((time.time(), l.rstrip('\n')))

    def marks(self, what):
        # h2load's threads write to stdout at once, so a line may hold pieces of several messages: count occurrences
        key = f'Main benchmark duration is {what}'
        return [t for t, l in list(self.lines) for _ in range(l.count(key))]

    def wait(self, timeout):
        self.p.wait(timeout=timeout)
        self.t.join(timeout=10)
        return '\n'.join(l for _, l in self.lines)


def client_plan(conns=CONNS):
    """(service, connections) per h2load process: an even share of the connections per Service, split into processes of
    at most PROC_CONNS."""
    plan = []
    for i, sv in enumerate(SVCS):
        c = conns // N_SVC + (1 if i < conns % N_SVC else 0)
        n = -(-c // PROC_CONNS)
        plan += [(sv, c // n + (1 if j < c % n else 0)) for j in range(n)]
    return plan


def run_clients(kind, k, warm, dur, conns=CONNS):
    plan = client_plan(conns)
    return [Client(j % N_CLI + 1, kind, c, k, warm, dur, sv) for j, (sv, c) in enumerate(plan)], [c for _, c in plan]


DPU_PERF, PERF_S, PERF_DATA = os.environ.get('CAP_DPU_PERF') == '1', 4.5, '/tmp/dmesh-cap-perf.data'
START_TRIES, RETRY_WAIT_S = int(os.environ.get('CAP_START_TRIES', '3')), 20


def stop_clients(clients):
    """Ends every h2load of a point that did not start: in the client pods, then the local kubectl execs."""
    for i in range(1, N_CLI + 1):
        R.kubectl('-n', NS, 'exec', f'h2cli-{i}', '--', 'pkill', '-x', 'h2load', check=False)
    for c in clients:
        try:
            c.p.wait(timeout=15)
        except subprocess.TimeoutExpired:
            c.p.kill()
        c.t.join(timeout=5)


def collect(clients):
    outs = [c.wait(WARM + DUR + 180) for c in clients]
    return outs, [parse_h2load(o) for o in outs]


def prime(kind, d):
    """All connections at one stream each for PRIME_S s, unmeasured: every DPU worker opens its backend flows to every
    server (DPUMesh) or connections (TCP) before the first point; every request must succeed."""
    clients, _ = run_clients(kind, 1, PRIME_S - 5, 5)
    outs, res = collect(clients)
    open(f'{d}/prime.txt', 'w').write('\n====\n'.join(outs))
    for o, r in zip(outs, res):
        if not r.get('succeeded') or r.get('s2xx') != r.get('succeeded') or r.get('failed') or r.get('errored'):
            raise RuntimeError(f'prime failed: {o[-600:]}')
    R.log(f"  prime: {sum(r['succeeded'] for r in res)} requests, {sum(r['rps'] for r in res):.0f} req/s over the last 5 s, "
          f"mean {max(r['req_ms']['mean'] for r in res):.2f} ms")


def dpu_split(da, db):
    """Per DPU CPU: busy fraction and user / system / softirq cores (USER_HZ 100) between two dpu_stat()s."""
    ddt = db['up'] - da['up']
    out = {}
    for c, v1 in db['cpu_raw'].items():
        v0 = da['cpu_raw'].get(c)
        if not v0:
            continue
        d = [y - x for x, y in zip(v0, v1)]
        tot = sum(d) or 1
        out[c] = {'busy': (tot - d[3] - d[4]) / tot, 'user': (d[0] + d[1]) / 100 / ddt, 'system': d[2] / 100 / ddt,
                  'irq': d[5] / 100 / ddt, 'softirq': d[6] / 100 / ddt}
    return out


def log_size(tag):
    return int(D.dpu(f'stat -c %s {D.OB}/run/proxy-{tag}.log 2>/dev/null || echo 0', check=False).strip() or 0)


def placements(tag, offset):
    """The DMA dispatcher's client-flow placements written to the proxy log since offset: worker -> count."""
    t = D.dpu(f"tail -c +{offset + 1} {D.OB}/run/proxy-{tag}.log | grep -a -o 'dispatcher. session=.\\{{0,600\\}}' ", check=False)
    out = {}
    for s in t.split('dispatcher] session=')[1:] if 'dispatcher] session=' in t else t.splitlines():
        o, b = re.search(r'owner=(\d+)', s), re.search(r'backend=(\d)', s)
        if o and b and b.group(1) == '0':
            out[int(o.group(1))] = out.get(int(o.group(1)), 0) + 1
    return dict(sorted(out.items()))


def point(cfg, kind, k, d, ctrs, on_dpu, tag=None):
    os.makedirs(d, exist_ok=True)
    P.wait_clear()
    outside0 = R.wait_quiet(ctrs)
    retries = []
    for attempt in range(1, START_TRIES + 1):
        off = log_size(tag) if kind == 'l5d' else 0
        clients, share = run_clients(kind, k, WARM, DUR)
        want = sum(c.threads for c in clients)
        t_end = time.time() + WARM + 120
        failed = None
        while sum(len(c.marks('started')) for c in clients) < want:
            if time.time() > t_end or any(c.p.poll() is not None for c in clients):
                failed = ' | '.join(l for c in clients if c.p.poll() is not None for _, l in c.lines[-2:])[:600]
                break
            time.sleep(0.05)
        if failed is None:
            break
        # a client could not open its connections (DPUMesh: an OPEN left unanswered under connection churn, 2026-11-19):
        # keep its output, stop every client of this attempt, wait and start the point again
        a_dir = f'{d}/failed-attempt{attempt}'
        os.makedirs(a_dir, exist_ok=True)
        stop_clients(clients)
        for i, c in enumerate(clients):
            open(f'{a_dir}/h2load-{i + 1}.txt', 'w').write('\n'.join(f'{t:.3f} {l}' for t, l in c.lines))
        retries.append({'attempt': attempt, 'error': failed, 'placement': placements(tag, off) if kind == 'l5d' else None})
        R.log(f'  {cfg} k{k}: attempt {attempt} did not start ({failed[:200]}); clients stopped' +
              ('' if attempt == START_TRIES else f', again in {RETRY_WAIT_S} s'))
        if attempt == START_TRIES:
            raise RuntimeError(f'k{k}: h2load never started its measured phase in {START_TRIES} attempts: {failed}')
        time.sleep(RETRY_WAIT_S)
    t_s = max(t for c in clients for t in c.marks('started'))
    first = min(t for c in clients for t in c.marks('started'))
    time.sleep(max(0, t_s + W_IN - time.time()))
    a, ua = R.snap(ctrs), P.user_usec()
    da = W.dpu_stat() if on_dpu else None
    dperf = None
    if on_dpu and DPU_PERF:
        # diagnosis only (CAP_DPU_PERF=1): the DPU's perf over part of the CPU window, all CPUs at 999 Hz
        dperf = threading.Thread(target=D.dpu_sudo, args=(f'perf record -q -a -F 999 -o {PERF_DATA} -- sleep {PERF_S}',),
                                 kwargs={'check': False}, daemon=True)
        dperf.start()
    time.sleep(max(0, first + DUR - W_OUT - time.time()))
    b, ub = R.snap(ctrs), P.user_usec()
    db = W.dpu_stat() if on_dpu else None
    if dperf:
        dperf.join(timeout=60)
    outs, res = collect(clients)
    if dperf:
        D.dpu_sudo(f"sh -c 'perf script -i {PERF_DATA} --no-inline -F comm,pid,tid,cpu,time,period,ip,sym,dso 2>/dev/null "
                   f"| gzip -1 > {PERF_DATA}.txt.gz; chmod 644 {PERF_DATA}.txt.gz; rm -f {PERF_DATA}'", check=False)
        subprocess.run(['scp', '-q', f'{D.DPU}:{PERF_DATA}.txt.gz', f'{d}/dpu_perf.txt.gz'], check=False)
        D.dpu_sudo(f'rm -f {PERF_DATA}.txt.gz', check=False)
    ends = [t for c in clients for t in c.marks('over')]
    for i, o in enumerate(outs):
        open(f'{d}/h2load-{i + 1}.txt', 'w').write(o)
    window_ok = bool(ends) and min(ends) >= b['t'] and t_s - first < 2.0
    json.dump({'a': a, 'b': b}, open(f'{d}/snap.json', 'w'))
    dt = b['t'] - a['t']
    host, outside = R.busy_cores(a, b)
    user = (b['user'].get('usage_usec', 0) - a['user'].get('usage_usec', 0)) / 1e6 / dt
    cores = lambda pref: sum((b['cg'][c].get('usage_usec', 0) - a['cg'][c].get('usage_usec', 0)) / 1e6 / dt
                             for c, v in ctrs.items() if v['pod'].startswith(pref))
    ok = all(r.get('rps') is not None for r in res)
    rps = sum(r.get('rps', 0) for r in res)
    n = sum(r.get('succeeded', 0) for r in res) or 1
    summ = {'cfg': cfg, 'k': k, 'conns': sum(share), 'inflight': sum(share) * k, 'clients_ok': ok, 'rps': rps,
            'succeeded': sum(r.get('succeeded', 0) for r in res),
            'failed': sum(r.get('failed', 0) + r.get('errored', 0) + r.get('timeout', 0) for r in res),
            'non2xx': sum(r.get('s3xx', 0) + r.get('s4xx', 0) + r.get('s5xx', 0) for r in res),
            'req_mean_ms': sum(r.get('req_ms', {}).get('mean', 0) * r.get('succeeded', 0) for r in res) / n,
            'req_max_ms': max((r.get('req_ms', {}).get('max', 0) for r in res), default=0),
            'host': host - user, 'host_busy': host, 'user_slice': user,
            'users': {u: round((ub[u] - ua[u]) / 1e6 / dt, 3) for u in ua}, 'outside': outside, 'outside_before': outside0,
            'server_cores': cores(SVC), 'client_cores': cores('h2cli'), 'cpu_window_s': dt, 'processes': len(clients),
            'window_ok': window_ok, 'start_spread_s': t_s - first, 'start_retries': retries,
            'window_in_measured': [a['t'] - t_s, (min(ends) - b['t']) if ends else None]}
    if kind == 'l5d':
        summ['placement'] = placements(tag, off)
    summ['net'] = P.net_cost(a, b, da, db)
    line = (f"  {cfg} k{k}: {rps:.0f} req/s ({summ['inflight']} outstanding) mean {summ['req_mean_ms']:.2f} ms "
            f"fail {summ['failed']} non2xx {summ['non2xx']} | host {host - user:.2f} (login {user:.2f}) "
            f"servers {summ['server_cores']:.2f} clients {summ['client_cores']:.2f}"
            + ('' if window_ok else ' WINDOW-NOT-INSIDE')
            + (f" | flows/worker {min(summ['placement'].values(), default=0)}-{max(summ['placement'].values(), default=0)}"
               f" on {len(summ['placement'])}" if kind == 'l5d' else ''))
    if on_dpu and da and db:
        json.dump({'a': da, 'b': db}, open(f'{d}/dpu.json', 'w'))
        busy, per_cpu, thr = W.dpu_cores(da, db)
        if busy is not None:
            ddt = db['up'] - da['up']
            proxy = sum(x - da['thr'][t][1] for t, (c, x, v) in db['thr'].items() if t in da['thr']) / 100 / ddt
            split = dpu_split(da, db)
            shards = sorted((v[0] for t, v in thr.items() if t.startswith('dmesh-shard')), reverse=True)
            summ.update(dpu_busy=busy, dpu_proxy=proxy, dpu_cpu=per_cpu, dpu_split=split, dpu_proxy_threads=thr,
                        dpu_user=split['all']['user'], dpu_kernel=split['all']['system'] + split['all']['softirq'] + split['all']['irq'],
                        shard_max=shards[0] if shards else None, shard_min=shards[-1] if shards else None)
            # (2026-11-22) the DPU's network ports other than lo (the PF1 SF: the TCP path) and the workers' sleeps
            pk = sum(sum(v) - sum(da['netdev'][n]) for n, v in db.get('netdev', {}).items() if n != 'lo' and n in da.get('netdev', {}))
            summ.update(dpu_sf_pkts_per_s=pk / ddt,
                        dpu_worker_sleeps_per_s=sum(v[1] for t, v in thr.items() if t.startswith('dmesh-shard')))
            line += (f" | dpu {busy:.2f} (user {summ['dpu_user']:.2f} kernel {summ['dpu_kernel']:.2f}, proxy {proxy:.2f}) "
                     f"cpu {min(per_cpu):.2f}-{max(per_cpu):.2f}"
                     + (f" shards {shards[-1]:.2f}-{shards[0]:.2f} ({len(shards)})" if shards else '')
                     + (f" | sf {summ['dpu_sf_pkts_per_s'] / max(summ.get('rps') or 0, 1):.2f} pkts/req sleeps "
                        f"{summ['dpu_worker_sleeps_per_s'] / max(summ.get('rps') or 0, 1):.3f}/req"))
    json.dump(summ, open(f'{d}/summary.json', 'w'), indent=1)
    R.log(line)
    return summ


def metrics(pat):
    """The DPU proxy's metrics lines matching pat; with 15 workers and many Services the page is large, so a longer
    timeout than run_dpucp's and up to three tries. The page goes to a file first, so an empty answer leaves curl's
    HTTP status, the bytes it got and its exit status in the log."""
    for _ in range(3):
        if P.STRAWMAN['on']:
            f = f'{HOME}/.cache/cap-metrics.txt'
            cmd = (f"mkdir -p {HOME}/.cache; curl -s -m 20 -o {f} -w '%{{http_code}} %{{size_download}}' "
                   f"http://{P.STRAWMAN_ADMIN}/metrics; echo \" rc=$?\"; grep -E '{pat}' {f}")
            out = R.sh(cmd, check=False)
        else:
            f = '/tmp/cap-metrics.txt'
            cmd = (f"curl -s -m 20 -o {f} -w '%{{http_code}} %{{size_download}}' "
                   f"http://{P.PROXY_ADMIN}/metrics; echo \" rc=$?\"; grep -E '{pat}' {f}")
            out = D.dpu(cmd, check=False)
        head, _, body = out.partition('\n')
        if body.strip():
            return body
        R.log(f'  metrics {pat[:40]!r}: nothing (curl http status, bytes, exit: {head.strip()})')
        time.sleep(3)
    return ''


def evidence(cfg, kind, stock, policy, tag, d):
    ev, bad = {}, []

    def need(name, ok, val):
        ev[name] = val
        if not ok:
            bad.append(f'{name}: {val}')
    count = lambda pat: sum(float(l.rsplit(' ', 1)[1]) for l in metrics(pat).splitlines() if l and not l.startswith('#'))
    if kind == 'strawman' and V.STATE['pods']:
        # the dedicated-VF path (vfpath.py): the pods' calls left through their VFs, none through jet2's kernel path
        c = P.strawman_counters()
        vc = V.counters(NS)
        need('every meshed pod on its own VF', vc['pods_with_vf'] >= len(V.STATE['pods']), f"{vc['pods_with_vf']} of {len(V.STATE['pods'])}")
        need('the pods send to the DPU over their VFs', vc['vf_tx_pkts'] > 0, f"{vc['vf_tx_pkts']} packets out, {vc['vf_rx_pkts']} in")
        need('no connection through jet2\'s kernel forwarding (host-net.sh capture, the trap)', c['host_captured_conns'] == 0,
             f"{c['host_captured_conns']} connections")
        need('the DPU redirects the VF connections to the proxy', c['dpu_redirected_conns'] > 0, f"{c['dpu_redirected_conns']} connections")
        json.dump({'vf': vc, 'redirect': {k: v for k, v in c.items() if k not in ('host', 'dpu')}}, open(f'{d}/vf-counters.json', 'w'), indent=1)
    elif kind == 'strawman':
        c = P.strawman_counters()
        need('jet2 captures the client pods\' connections to the ClusterIP', c['host_captured_conns'] > 0, f"{c['host_captured_conns']} connections")
        need('the DPU redirects them to the proxy', c['dpu_redirected_conns'] >= c['host_captured_conns'] > 0, f"{c['dpu_redirected_conns']} connections")
    if V.STATE['perpod']:
        # Linkerd as is per pod: every proxy certified; the client pods' proxies serve outbound, the server pods' inbound
        pm = lambda pat: sum(float(l.rsplit(' ', 1)[1]) for l in V.perpod_metrics(pat).splitlines() if l and not l.startswith('#'))
        n = pm(f'^control_response_total.addr="{P.STRAWMAN["id_addr"]}".*grpc_status="0"')
        need('every per-pod proxy certified by linkerd-identity', n >= len(V.STATE['pods']), f'{n:.0f} Certify answers for {len(V.STATE["pods"])} proxies')
        out = pm('^outbound_http_route_request_statuses_total')
        need('per-pod proxies: outbound requests', out > 0, f'{out:.0f}')
        inb = pm('^inbound_http_authz_allow_total')
        need('per-pod proxies: inbound requests authorized', inb > 0, f'{inb:.0f}')
        tls = V.perpod_metrics('^inbound_tcp_authz_allow_total|^inbound_http_authz_allow_total')
        ids = sorted(set(re.findall(r'client_id="([^"]*)"', tls)))
        ev['per-pod proxies: inbound connections by TLS (Linkerd default mTLS between proxies)'] = (
            f"tls={sorted(set(re.findall(r'tls=\"([^\"]*)\"', tls)))}, client ids {ids[:3]}")
        R.log('  per-pod status: ' + V.perpod_status().replace('\n', '; ')[:600])
        json.dump({'evidence': ev, 'failed': bad}, open(f'{d}/evidence.json', 'w'), indent=1)
        R.log(f'  {cfg} evidence: ' + '; '.join(f'{k}={v}' for k, v in ev.items())[:900])
        if bad:
            raise RuntimeError(f'not in effect: {bad}')
        return
    id_addr = P.STRAWMAN['id_addr'] if kind == 'strawman' else '127.0.0.1:28080'
    n = count(f'^control_response_total.addr="{id_addr}".*grpc_status="0"')
    need('dpu proxy certificate issued by linkerd-identity', n > 0, f'{n:.0f}')
    routes = metrics('^outbound_http_route_.*(request|backend).*_total')
    kinds = sorted(set(re.findall(r'route_kind="([^"]*)"', routes)))
    need('dpu proxy outbound route series', len(routes.splitlines()) > 0, f'{len(routes.splitlines())} series, kinds {kinds}')
    if policy:
        need('outbound requests on our HTTPRoute', 'HTTPRoute' in kinds, kinds)
    if not stock:
        authz = metrics('^inbound_http_authz_allow_total')
        srv = sorted(set(re.findall(r'srv_kind="([^"]*)"', authz)))
        names = sorted(set(re.findall(r'authz_name="([^"]*)"', authz)))
        need('per-request inbound authorization', len(authz.splitlines()) > 0, f'server kinds {srv}, authz {names[:4]}')
        if policy:
            need('authorized on our Servers with our AuthorizationPolicies', 'server' in srv and any(x.startswith(SVC) for x in names),
                 f'{srv} {names[:4]}')
            if 'ACCESS_LOG' in POLICY_PENV:
                nlog = D.dpu(f"grep -c '\"client.addr\"' {D.OB}/run/proxy-{tag}.log", check=False).strip()
                need('access log lines', nlog.isdigit() and int(nlog) > 0, nlog)
    json.dump({'evidence': ev, 'failed': bad}, open(f'{d}/evidence.json', 'w'), indent=1)
    R.log(f'  {cfg} evidence: ' + '; '.join(f'{k}={v}' for k, v in ev.items())[:900])
    if bad:
        raise RuntimeError(f'not in effect: {bad}')


def trim_access_log(tag):
    """The access log grows by tens of MB/s at these rates: keep its line count, empty the file (sparse after)."""
    n = D.dpu(f"f={D.OB}/run/proxy-{tag}.log; c=$(grep -c '\"client.addr\"' $f); grep -v '\"client.addr\"' $f > $f.keep; "
              f"cat $f.keep >> $f.rest; rm -f $f.keep; : > $f; echo $c", check=False)
    return n.strip()


def run_cfg(res, cfg):
    kind, stock, policy = CFGS[cfg]
    on_dpu = kind != 'tcp'
    strawman = kind == 'strawman'
    penv = POLICY_PENV if policy else ''
    tag = f'{cfg}-{int(time.time())}'
    d0 = f'{res}/{cfg}'
    os.makedirs(d0, exist_ok=True)
    ob = D.OB
    if strawman:
        D.OB = P.STRAWMAN_OB
        P.STRAWMAN['on'] = True
    R.log(f'== {cfg}', json.dumps({'kind': kind, 'stock': stock, 'policy': policy, 'ks': KS, 'services': N_SVC, 'servers': N_SRV,
                                   'server_threads': SRV_THREADS, 'client_pods': N_CLI, 'processes': len(client_plan()), 'conns': CONNS,
                                   'client_threads': CLI_THREADS, 'warm': WARM, 'dur': DUR}))
    meta = {'cfg': cfg, 'kind': kind, 'stock': stock, 'policy': policy, 'policy_steps': POLICY_STEPS if policy else [],
            'proxy_env_extra': penv, 'services': SVCS, 'url': URL(SVCS[0]), 'object_bytes': os.path.getsize(f'{WWW}/x'),
            'servers': N_SRV, 'servers_per_service': SRV_PER_SVC, 'client_plan': [(sv['name'], c) for sv, c in client_plan()],
            'server_cmd': f'nghttpd --no-tls -a 0.0.0.0 -n {SRV_THREADS} -d {WWW} {PORT}', 'clients': N_CLI, 'conns': CONNS,
            'client_cmd': f'h2load -c <conns> -m <k> -t min({CLI_THREADS},<conns>) -D {DUR} --warm-up-time {WARM} http://<service ClusterIP>:{PORT}/x', 'preload_lib': LIB if kind == 'l5d' else None,
            'h2load': R.sh('h2load --version', check=False).strip(), 'nghttpd': R.sh('nghttpd --version', check=False).strip(),
            'dpu_rev': P.DPU_REV}
    vfsetup = None
    try:
        P.wait_clear()
        if strawman:
            P.dpu_guard(cfg, 6 if policy else 0)
            st = R.sh(['bash', P.CP_SETUP, 'status'], check=False)
            R.log('  control plane:', st.replace('\n', ';'))
            if 'forwarding up' not in st:
                raise RuntimeError('cp-setup.sh up has not run (the DPU proxy has no identity)')
            svcs = f'{d0}/backend-services.txt'
            open(svcs, 'w').write(WORKLOADS)
            R.log('  host net:', R.sh([R.SUDO, 'bash', P.HOST_NET, 'up', svcs]).replace('\n', ';')[:600])
            R.log('  dpu net:', D.dpu_sudo(f'env PORT={P.STRAWMAN_PORT} bash {D.OB}/net.sh up').replace('\n', ';')[:600])
            if P.STRAWMAN_IRQ_CPUS != 'none':
                R.log('  dpu irq:', D.dpu_sudo(f'env PORT={P.STRAWMAN_PORT} bash {D.OB}/net.sh irq pin {P.STRAWMAN_IRQ_CPUS}'))
            if P.STRAWMAN_RFS:
                R.log('  dpu rfs:', D.dpu_sudo(f'env PORT={P.STRAWMAN_PORT} bash {D.OB}/net.sh rfs on {P.STRAWMAN_RFS}'))
            subprocess.run(['ssh', '-o', 'BatchMode=yes', D.DPU, f'mkdir -p {D.OB}/run && cat > {D.OB}/run/inbound-workloads.txt'],
                           input=WORKLOADS, text=True, check=True)
            cpa = P.strawman_cp()
            P.STRAWMAN['id_addr'] = cpa['CP_ID_ADDR']
            cp = ' '.join(f'{k}={v}' for k, v in cpa.items()) + f' {CP_OVERRIDE}' + (f' {penv}' if penv else '')
            started = D.dpu(f'cd {D.OB} && {cp} {P.STRAWMAN_PROXY_ENV} {P.START_ENV} ./start.sh proxy {tag}', sudo_pw=True)
            R.log('dpu proxy:', started)
            if V.VF:
                pods = [f"{sv['name']}-{j}" for sv in SVCS for j in range(1, SRV_PER_SVC + 1)] + [f'h2cli-{i}' for i in range(1, N_CLI + 1)]
                vfsetup = lambda: meta.update(vf=V.setup(NS, pods, svcs, D.OB, P.STRAWMAN_PORT, tag=tag, log_dir=d0)[0])
            if stock:
                m = re.search(r'stock proxy \d+ .*: (\d+) runtime workers .* listening (\d+), admin (\S+)', started)
                if not m or int(m.group(2)) < 1 or m.group(3) != 'ready':
                    raise RuntimeError(f'the stock proxy is not serving: {started[-200:]}')
            else:
                w = int(re.search(r'\bW=(\d+)', P.STRAWMAN_PROXY_ENV).group(1))
                m = re.search(r'(\d+) shards pinned .* listening (\d+), admin (\S+)', started)
                if not m or int(m.group(1)) < w or int(m.group(2)) < 1 or m.group(3) != 'ready':
                    raise RuntimeError(f'the strawman proxy is not serving: {started[-200:]}')
            meta['dpu'] = {'proxy_env': f'{cp} {P.STRAWMAN_PROXY_ENV}', 'start_env': P.START_ENV, 'irq_cpus': P.STRAWMAN_IRQ_CPUS,
                           'rfs': P.STRAWMAN_RFS, 'ob': D.OB, 'proxy_log': f'proxy-{tag}.log'}
        elif on_dpu:
            P.dpu_guard(cfg, 6 if policy else 0)
            D.dpu_sudo(f'env CPUS={P.IRQ_CPUS} bash {D.OB}/irq.sh pin')
            st = R.sh(['bash', P.CP_SETUP, 'status'], check=False)
            R.log('  control plane:', st.replace('\n', ';'))
            if 'forwarding up' not in st or 'CLOSED' in st:
                raise RuntimeError('the control plane is not reachable from the DPU (cp-setup.sh up)')
            subprocess.run(['ssh', '-o', 'BatchMode=yes', D.DPU, f'mkdir -p {D.OB}/run && cat > {D.OB}/run/inbound-workloads.txt'],
                           input=WORKLOADS, text=True, check=True)
            cp = f'CP=l5d {CP_OVERRIDE}' + (f' {penv}' if penv else '')
            started = D.dpu(f'cd {D.OB} && {cp} {D.PROXY_ENV} {P.START_ENV} ./start.sh proxy {tag}', sudo_pw=True)
            R.log('dpu proxy:', started)
            w = int(re.search(r'\bW=(\d+)', D.PROXY_ENV).group(1))
            mux = int(re.search(r'DMESH_DPA_MUX=(\d+)', D.PROXY_ENV).group(1))
            m = re.search(r'(\d+) DPA pools and (\d+) mux workers', started)
            if not m or int(m.group(1)) < w or (mux and int(m.group(2)) < w):
                raise RuntimeError(f'DPU proxy has fewer DPA pools or mux workers than W={w}: {started[-160:]}')
            meta['host_lib'] = R.sh(['md5sum', f'{LIB}/libdpumesh.so.6', f'{LIB}/libdpumesh_preload.so']).strip()
            meta['dpu'] = {'proxy_env': f'{cp} {D.PROXY_ENV}', 'start_env': P.START_ENV, 'irq_cpus': P.IRQ_CPUS, 'ob': D.OB,
                           'pci': 'DPU 03:00.1 / host 0b:00.1', 'proxy_log': f'proxy-{tag}.log'}
        deploy(kind, policy, setup=vfsetup)
        ctrs = R.containers()
        assert len(ctrs) == N_SRV + N_CLI, f'{len(ctrs)} containers'
        meta['containers'] = ctrs
        json.dump(meta, open(f'{d0}/meta.json', 'w'), indent=1)
        prime(kind, d0)
        if on_dpu:
            # the DPU proxy's metrics page has come back empty right after the prime run (2026-11-19, D3all-all):
            # read it again before giving up
            for tries in range(1, 4):
                try:
                    evidence(cfg, kind, stock, policy, tag, d0)
                    break
                except RuntimeError as e:
                    if tries == 3:
                        raise
                    R.log(f'  {cfg}: evidence attempt {tries} failed ({str(e)[:160]}); again in 20 s')
                    time.sleep(20)
        for k in KS:
            ctrs = R.containers()
            summ = point(cfg, kind, k, f'{d0}/k{k}', ctrs, on_dpu, tag)
            if on_dpu and 'alive' not in D.dpu(f'test -d /proc/$(cat {D.OB}/run/proxy.pid) && echo alive', check=False):
                raise RuntimeError(f'the DPU proxy died during or after k{k}')
            if on_dpu and policy and not stock:
                R.log(f'  access log lines at k{k}: {trim_access_log(tag)}')
            if not summ['clients_ok'] or summ['failed'] > 0.001 * max(summ['succeeded'], 1):
                R.log(f'  {cfg}: failures at k{k}; stopping this configuration')
                break
        if strawman:
            c = P.strawman_counters()
            json.dump(c, open(f'{d0}/redirect.json', 'w'), indent=1)
            R.log(f"  {cfg} redirect: jet2 captured {c['host_captured_conns']} connections, the DPU redirected {c['dpu_redirected_conns']}")
    except Exception as e:
        R.log(f'!! {cfg}: {e}')
        if on_dpu:
            try:
                open(f'{d0}/fail-proxy-metrics.txt', 'w').write(metrics('.'))
                with open(f'{d0}/fail-pod-logs.txt', 'w') as f:
                    for p in (f'{SVC}1-1', 'h2cli-1'):
                        f.write(f'=== {p}\n' + R.kubectl('-n', NS, 'logs', p, '--tail=40', check=False) + '\n')
            except Exception as e2:
                R.log(f'   (failure dump: {e2})')
    finally:
        R.kubectl('delete', 'ns', NS, '--ignore-not-found', '--wait=true', '--timeout=180s', check=False)
        if V.STATE['ob'] or V.STATE['vfs']:
            V.fetch_logs(tag, d0)
            R.log('vf path down:', V.teardown())
        if strawman:
            stop_env = ' '.join(f'{k}=-' for k in ('CP_ID_ADDR', 'CP_DST_ADDR', 'CP_POL_ADDR'))
            R.log('dpu stop:', D.dpu(f'cd {D.OB} && {stop_env} ./start.sh stop', sudo_pw=True, check=False))
            if P.STRAWMAN_IRQ_CPUS != 'none':
                R.log('dpu irq restore:', D.dpu_sudo(f'env PORT={P.STRAWMAN_PORT} bash {D.OB}/net.sh irq restore', check=False))
            if P.STRAWMAN_RFS:
                R.log('dpu rfs:', D.dpu_sudo(f'env PORT={P.STRAWMAN_PORT} bash {D.OB}/net.sh rfs off', check=False))
            R.log('dpu net down:', D.dpu_sudo(f'env PORT={P.STRAWMAN_PORT} bash {D.OB}/net.sh down', check=False))
            R.log('host net down:', R.sh([R.SUDO, 'bash', P.HOST_NET, 'down'], check=False))
        elif on_dpu:
            R.log('dpu stop:', D.dpu(f'cd {D.OB} && ./start.sh stop', sudo_pw=True, check=False))
            R.log('dpu irq restore:', D.dpu_sudo(f'bash {D.OB}/irq.sh restore', check=False))
        if on_dpu:
            plog = f'{D.OB}/run/proxy-{tag}.log'
            n = D.dpu(f"grep -c '\"client.addr\"' {plog}; grep -v '\"client.addr\"' {plog} >> {plog}.rest; "
                      f"ls -l {plog} | awk '{{print $5}}'", check=False)
            R.log(f'  proxy log: access-log lines left and size on the DPU: {" ".join(n.split())}')
            subprocess.run(['scp', '-q', f'{D.DPU}:{plog.removeprefix("~/")}.rest', f'{d0}/proxy-{tag}.log'], check=False)
            D.dpu(f'rm -f {plog} {plog}.rest', check=False)
            log = f'{d0}/proxy-{tag}.log'
            if os.path.exists(log) and kind == 'l5d':
                fc = subprocess.run([sys.executable, D.FLOW_CHECK, log], capture_output=True, text=True)
                open(f'{d0}/flow_check.txt', 'w').write(fc.stdout + fc.stderr)
                R.log(f'flow_check exit {fc.returncode}:', (fc.stdout + fc.stderr).strip()[-400:])
        D.OB = ob
        P.STRAWMAN['on'] = False


def main():
    res, cfgs = sys.argv[1], sys.argv[2].split(',')
    os.makedirs(res, exist_ok=True)
    R.LOG = f'{res}/run.log'
    R.log('start cap run', json.dumps({'cfgs': cfgs, 'ks': KS, 'dpu_ob': D.OB, 'proxy_env': D.PROXY_ENV,
                                        'strawman_ob': P.STRAWMAN_OB, 'strawman_proxy_env': P.STRAWMAN_PROXY_ENV}), 'cpu:',
          R.sh('cat /sys/devices/system/cpu/smt/control /sys/devices/system/cpu/intel_pstate/no_turbo '
               '/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor /sys/devices/system/cpu/cpu0/cpuidle/state3/disable').split())
    for cfg in cfgs:
        run_cfg(res, cfg)
    R.log('done')


if __name__ == '__main__':
    main()
