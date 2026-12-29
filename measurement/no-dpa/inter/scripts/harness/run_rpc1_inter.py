#!/usr/bin/env python3
"""run_rpc1_inter.py RESULTS_DIR MODE (nodpainter-20261208): measurement/no-dpa's one-DPU-core Go gRPC microbench across two
nodes. The client pod on jet1, the server pod (behind Service rpcsrv, ClusterIP 10.99.7.1:9000) on jet2; each node's DPUMesh
proxy has one worker on its DPU's CPU 1 (main runtime, dispatcher and peer control on CPU 0); a call goes jet1 client ->
(PF1 DMA) -> jet1 DPU proxy -> (node-H2 over RDMA on PF0, inline IPsec) -> jet2 DPU proxy -> (PF1 DMA) -> jet2 server, and
back. Everything else as ../intra's run_rpc1 (rpc-size 64 B unary echo, 4 connections, open loop, RATES in order, WARM s +
DUR s per point, a new client process per point, the same stop rule).

MODE (both DPUs the same): M DPUMesh (main: the DPA moves host <-> DPU both ways and posts the RDMA), B Host-driven forward
(DMESH_HOST_FWD=1 DMESH_ARM_DMA=rev DMESH_ARM_RDMA=1; the pods DPUMESH_HOST_FWD=1), As Arm transfers (DMESH_ARM_DMA=both
DMESH_ARM_SLEEP=1 DMESH_ARM_RDMA=1). DMESH_BUSY_POLL=0 in all three (DPUMesh's worker setting).

Before a run (inter-chain.sh): the controller on rapids4, dpumeshd on both hosts, the feed receivers, the DPU proxies'
Linkerd identity, the crypto owners, the host side of each DPU's control plane path (host-net.sh), the interrupts.

Per point summary.json (read by measurement/no-dpa/inter/scripts/nodpa_inter.py): achieved, errors, p50/p90/p99_ms, and per
node (keys jet1, jet2): host (busy cores minus login sessions), user_slice, dpu ({dt, per_cpu}), dpu_proxy,
dpu_worker_sleeps_per_s, cpu0_busy; client_cores (jet1) and server_cores (jet2). DPU_INST=1: after each point a second
client at the same rate (WARM s + 8 s) and perf stat instructions,cycles on CPU 1 of both DPUs over 5 s from 1.5 s after
its warm-up (dpu_inst.json)."""
import json, os, re, shlex, subprocess, sys, threading, time

sys.path.insert(0, os.path.expanduser('~/microservices-demo/mesh-bench/overhead'))
os.environ.setdefault('HELPERS', os.path.join(os.path.dirname(os.path.abspath(__file__)), 'helpers'))
os.environ.setdefault('MB_NS', 'jukebox-rpc')     # intra's namespace in the shared cluster
import run as R          # noqa: E402  jet2-local helpers: kubectl, log, snap, busy_cores, containers

H = os.path.dirname(os.path.abspath(__file__))
ON = f'{H}/on'
NS = R.NS
PORT, SVC, SVC_IP = 9000, 'rpcsrv', '10.99.7.1'
TARGET = f'{SVC_IP}:{PORT}'
CONNS = int(os.environ.get('RPC1_CONNS', '4'))
SIZE = int(os.environ.get('RPC1_SIZE', '64'))
RATES = [int(x) for x in os.environ.get('RPC1_RATES', ','.join(map(str, range(500, 30001, 500)))).split(',')]
WARM, DUR = int(os.environ.get('RPC1_WARM', '5')), int(os.environ.get('RPC1_DUR', '10'))
STOP_P99_MS, STOP_ACHIEVED = 1000.0, 0.9
DPU_INST = os.environ.get('DPU_INST') == '1'
NODES = ('jet1', 'jet2')
ROLE_POD = {'jet1': 'rpccli', 'jet2': f'{SVC}-1'}
BIN = {'jet1': '/home/jukebox/nodpainter/bin/rpc-size',
       'jet2': '/home/jukebox/DPUMesh-nodpainter/integrations/grpc/go/bin/rpc-size'}
LIB = {'jet1': '/home/jukebox/nodpainter/lib', 'jet2': '/home/jukebox/DPUMesh-nodpainter/build/lib'}
MODES = {'M': ('DMESH_BUSY_POLL=0', ''),
         'B': ('DMESH_BUSY_POLL=0 DMESH_HOST_FWD=1 DMESH_ARM_DMA=rev DMESH_ARM_RDMA=1', 'DPUMESH_HOST_FWD=1'),
         'As': ('DMESH_BUSY_POLL=0 DMESH_ARM_DMA=both DMESH_ARM_SLEEP=1 DMESH_ARM_RDMA=1', ''),
         # user 2026-12-08: host <-> DPU on the DPA as main (M), only DPU <-> DPU on the worker's Arm core
         'R': ('DMESH_BUSY_POLL=0 DMESH_ARM_RDMA=1', ''),
         # user 2026-12-08 15:5x: the same four with the worker busy-polling; Arm transfers busy-polling = intra's A (no sleep)
         'Mbp': ('DMESH_BUSY_POLL=1', ''),
         'Bbp': ('DMESH_BUSY_POLL=1 DMESH_HOST_FWD=1 DMESH_ARM_DMA=rev DMESH_ARM_RDMA=1', 'DPUMESH_HOST_FWD=1'),
         'A': ('DMESH_BUSY_POLL=1 DMESH_ARM_DMA=both DMESH_ARM_RDMA=1', ''),
         'Rbp': ('DMESH_BUSY_POLL=1 DMESH_ARM_RDMA=1', '')}
# as intra's chain (capenv.sh RST): the HTTP/2 reset limit, the DPA pod mux
BASE_ENV = ('W=1 DMESH_DPA_MUX=64 LINKERD2_PROXY_OUTBOUND_SERVER_HTTP2_MAX_PENDING_ACCEPT_RESET_STREAMS=100000 '
            'DMESH_ARM_RDMA_STATS_MS=10000')
# RPC1_PROXY_LOG: the DPU proxies' log filter for a diagnosis run (the measurement keeps env-inter.sh's warn, as intra)
if os.environ.get('RPC1_PROXY_LOG'):
    BASE_ENV += ' LINKERD2_PROXY_LOG=' + shlex.quote(os.environ['RPC1_PROXY_LOG'])
NETNS = os.environ.get('DPU_NETNS', '')     # empty: the proxy stays in the DPU's root namespace (see NETPATH)
# each DPU's control plane path, in the DPU's root namespace: the peer runtime creates its RDMA QPs at run time on mlx5_2,
# whose netdev is there (from another namespace DOCA's connection pool fails, ENODEV), so the proxy does not enter a namespace
# (DMESH_NETNS) as intra's does. jet2: intra's path (PF1's SF sfnum 0, 10.201.0.0/24, net-root.sh); jet1: an SF of our own
# (sfnum 1, 10.202.0.0/24, net-root-sf1.sh: sfnum 0 is in another user's namespace), kept across runs
NETPATH = {'jet2': 'ROOT_NET_SH=$HOME/nodpainter/net-root.sh SF=enp3s0f1s0',
           'jet1': 'ROOT_NET_SH=$HOME/nodpainter/net-root-sf1.sh SF=enp3s0f1s1 KEEP_NETNS=1'}
REG_DIR = '/run/nodpainter-pods'     # host path of each pod's registration socket, bound inside its own mount namespace
SAMPLER = '''#!/bin/sh
# DPU sampler (as intra's): every 0.5 s the clock, every CPU's /proc/stat line, the proxy's stat, the worker's sleeps
pf=$1; out=$2; : > "$out"
while :; do
  p=$(cat "$pf" 2>/dev/null)
  { echo "T $(date +%s.%N)"; grep '^cpu' /proc/stat; [ -n "$p" ] && echo "P $(cat /proc/$p/stat 2>/dev/null)"
    [ -n "$p" ] && echo "S $(for t in /proc/$p/task/*; do case "$(cat $t/comm 2>/dev/null)" in dmesh-shard*) awk '/^voluntary_ctxt_switches/ {print $2}' $t/status 2>/dev/null;; esac; done | awk '{s+=$1} END {print s+0}')"
  } >> "$out"
  sleep 0.5
done
'''
HOST_SAMPLER = '''#!/bin/sh
# jet1 host sampler: every 0.5 s the clock, /proc/stat's cpu line, user.slice's and the client pod's cpu usage (usec)
uid=$1; out=$2; : > "$out"
cg=$(ls -d /sys/fs/cgroup/kubepods.slice/*/*pod$(echo $uid | tr - _).slice /sys/fs/cgroup/kubepods.slice/*pod$(echo $uid | tr - _).slice 2>/dev/null | head -1)
while :; do
  { echo "T $(date +%s.%N)"; head -1 /proc/stat; echo "O $(cat /sys/devices/system/cpu/online)"
    echo "U $(awk '/^usage_usec/ {print $2}' /sys/fs/cgroup/user.slice/cpu.stat)"
    echo "C $(awk '/^usage_usec/ {print $2}' $cg/cpu.stat 2>/dev/null)"; } >> "$out"
  sleep 0.5
done
'''


def on(machine, cmd, sudo=False, inp=None, check=True, timeout=600):
    args = [ON] + (['-s'] if sudo else []) + [machine, cmd]
    p = subprocess.run(args, input=inp or '', capture_output=True, text=True, timeout=timeout)
    if check and p.returncode:
        raise RuntimeError(f'{machine}: {cmd[:120]}: exit {p.returncode}: {(p.stdout + p.stderr)[-400:]}')
    return p.stdout + p.stderr


def pw():
    return open(f'{H}/helpers/.pw').read().strip()


# RPC1_CP=mock (user 2026-12-08: as youngmin's repro-23k): each DPU's mock control plane (start-inter.sh mocks up) instead
# of the cluster's Linkerd; MOCK_POLICY_ECHO_TARGET=1 forwards every flow to its original destination (the Service address,
# which the peer path resolves through the signed topology)
MOCK_CP = os.environ.get('RPC1_CP') == 'mock'


def cp_env(node):
    if MOCK_CP:
        wl = json.dumps({'ns': NS, 'pod': ROLE_POD['jet2']}, separators=(',', ':'))
        ctx = json.dumps({'ns': NS, 'nodeName': node, 'pod': ROLE_POD[node]}, separators=(',', ':'))
        return ('CP_MODE=mock CP_ID_ADDR=127.0.0.1:27088 CP_DST_ADDR=127.0.0.1:27089 CP_POL_ADDR=127.0.0.1:27087 '
                f'CP_POLICY_WORKLOAD={shlex.quote(wl)} CP_DESTINATION_CONTEXT={shlex.quote(ctx)}')
    ident = R.kubectl('-n', 'linkerd', 'get', 'svc', 'linkerd-identity', '-o', 'jsonpath={.spec.clusterIP}').strip()
    dst = R.kubectl('-n', 'linkerd', 'get', 'svc', 'linkerd-dst', '-o', 'jsonpath={.spec.clusterIP}').strip()
    pol = R.kubectl('-n', 'linkerd', 'get', 'pod', '-l', 'linkerd.io/control-plane-component=destination', '-o',
                    'jsonpath={.items[0].status.podIP}').strip()
    wl = json.dumps({'ns': NS, 'pod': ROLE_POD['jet2']}, separators=(',', ':'))
    ctx = json.dumps({'ns': NS, 'nodeName': node, 'pod': ROLE_POD[node]}, separators=(',', ':'))
    return (f'CP_ID_ADDR={ident}:8080 CP_DST_ADDR={dst}:8086 CP_POL_ADDR={pol}:8090 '
            f'CP_POLICY_WORKLOAD={shlex.quote(wl)} CP_DESTINATION_CONTEXT={shlex.quote(ctx)}')


def start_proxies(mode, tag):
    """both DPU proxies at once (the node-H2 lane needs both), each as intra's start.sh plus the peer runtime"""
    out = {}
    def one(n):
        wl = f'{SVC_IP} ' + json.dumps({'ns': NS, 'pod': ROLE_POD['jet2']}, separators=(',', ':')) + '\n'
        on(f'{n}dpu', f'mkdir -p ~/nodpainter/run && cat > ~/nodpainter/run/inbound-workloads.txt', inp=wl)
        mocks = f'env NODE={n} {cp_env(n)} bash start-inter.sh mocks up && ' if MOCK_CP else ''
        cmd = (f'read -r SUDO_PW; export SUDO_PW; cd ~/nodpainter && {mocks}env NODE={n} {BASE_ENV} {MODES[mode][0]} {cp_env(n)} '
               f'DPU_NETNS={NETNS} {NETPATH[n]} bash start-inter.sh proxy {tag}')
        try:
            out[n] = on(f'{n}dpu', cmd, inp=pw() + '\n', timeout=400)
        except Exception as e:      # reported by the caller with the other DPU's result
            out[n] = f'START FAILED: {e}'

    th = [threading.Thread(target=one, args=(n,)) for n in NODES]
    [t.start() for t in th]
    [t.join() for t in th]
    return out


def stop_proxies(tag, d0):
    for n in NODES:
        keep = 'KEEP_NETNS=1 ' if n == 'jet1' else ''
        R.log(f'dpu stop {n}:', on(f'{n}dpu', 'read -r SUDO_PW; export SUDO_PW; cd ~/nodpainter && ' + keep + 'NODE=' + n +
                                   ' CP_ID_ADDR=- CP_DST_ADDR=- CP_POL_ADDR=- CP_POLICY_WORKLOAD=- CP_DESTINATION_CONTEXT=- '
                                   'bash start-inter.sh stop' + ('; NODE=' + n + ' CP_ID_ADDR=- CP_DST_ADDR=- CP_POL_ADDR=- '
                                   'CP_POLICY_WORKLOAD=- CP_DESTINATION_CONTEXT=- bash start-inter.sh mocks down' if MOCK_CP else ''),
                                   inp=pw() + '\n', check=False).replace('\n', '; ')[-200:])
        log = on(f'{n}dpu', f'cat ~/nodpainter/run/proxy-{tag}.log', check=False)
        open(f'{d0}/proxy-{n}-{tag}.log', 'w').write(log)


def pod(name, node, script, extra_env=None, labels=None, annotations=None):
    """intra's pod (privileged, the host at /host, chroot, run as jukebox) on <node>, with one dpumesh.io/channel: before the
    chroot the pod binds the registration socket the device plugin mounted onto REG_DIR/<name>.sock (inside its own mount
    namespace only), so the chrooted library reaches it there"""
    sock = f'{REG_DIR}/{name}.sock'
    pre = (f'mkdir -p /host{REG_DIR} && touch /host{sock} && mount --bind /run/dpumesh/channel.sock /host{sock} && '
           f'exec chroot /host /bin/bash -c ' + shlex.quote(
               'ulimit -l unlimited && exec /usr/bin/setpriv --reuid=1002 --regid=1002 --init-groups /bin/bash -c "$0"') + ' "$1"')
    return {'apiVersion': 'v1', 'kind': 'Pod',
            'metadata': {'name': name, 'namespace': NS, 'labels': {'app': name.split('-')[0] if name != 'rpccli' else 'rpccli',
                                                                    **(labels or {})},
                         'annotations': annotations or {}},
            'spec': {'terminationGracePeriodSeconds': 5, 'restartPolicy': 'Never', 'nodeSelector': {'kubernetes.io/hostname': node},
                     # dpumeshd refuses a workload with a mounted ServiceAccount token
                     'automountServiceAccountToken': False,
                     'containers': [{'name': 'main', 'image': 'docker.io/library/redis:alpine',
                                     'command': ['sh', '-c', pre, 'pod', script],
                                     'env': [{'name': 'POD_IP', 'valueFrom': {'fieldRef': {'fieldPath': 'status.podIP'}}}]
                                            + [{'name': k, 'value': v} for k, v in (extra_env or {}).items()],
                                     'securityContext': {'privileged': True},
                                     'resources': {'requests': {'cpu': '100m', 'memory': '64Mi', 'dpumesh.io/channel': '1'},
                                                   'limits': {'dpumesh.io/channel': '1'}},
                                     'volumeMounts': [{'name': 'host', 'mountPath': '/host'}]}],
                     'volumes': [{'name': 'host', 'hostPath': {'path': '/'}}]}}


def app_env(node, server, mode):
    e = {'LD_LIBRARY_PATH': LIB[node], 'DPUMESH_ENABLE': '1', 'DPUMESH_WORKLOAD': f'default.{NS}.serviceaccount.identity.linkerd.cluster.local',
         'DPUMESH_PCI_ADDR': '0b:00.1', 'DPUMESH_REVERSE': 'dpu-dma', 'DPUMESH_BROKER': 'off', 'DPUMESH_POD_IP': '$POD_IP',
         'DPUMESH_REGISTRATION_SOCKET': f'{REG_DIR}/{ROLE_POD[node]}.sock'}
    if server:
        e.update(DPUMESH_PORT=str(PORT), DPUMESH_BACKEND_MAX='16', DPUMESH_SERVICE_NAME=SVC)
    if MODES[mode][1]:
        k, _, v = MODES[mode][1].partition('=')
        e[k] = v
    return e


def shell(env, cmd):
    envs = ' '.join(f'{k}="{v}"' for k, v in env.items())
    return f'export HOME=/home/jukebox; cd /home/jukebox && exec env {envs} {cmd}'


def deploy(mode):
    R.kubectl('delete', 'ns', NS, '--ignore-not-found', '--wait=true', '--timeout=180s', check=False)
    R.kubectl('create', 'ns', NS)
    # as intra (overhead/run_rpc1.py, per node): the server pod is labelled meshed and skips its inbound port, so Linkerd's
    # destination serves port 9000 as a plain address (without the skip it looks for an injected proxy's ports in the pod
    # spec and drops the endpoint: "failed to read pod meta ports"); the client pod has no label
    docs = [pod(ROLE_POD['jet2'], 'jet2', shell(app_env('jet2', True, mode), f'{BIN["jet2"]} -role server -port {PORT}'),
                labels={'linkerd.io/control-plane-ns': 'linkerd'},
                annotations={'config.linkerd.io/skip-inbound-ports': str(PORT)}),
            pod('rpccli', 'jet1', 'exec sleep infinity'),
            {'apiVersion': 'v1', 'kind': 'Service', 'metadata': {'name': SVC, 'namespace': NS},
             'spec': {'clusterIP': SVC_IP, 'selector': {'app': SVC}, 'ports': [{'name': 'grpc', 'port': PORT, 'targetPort': PORT}]}}]
    R.kubectl('apply', '-f', '-', inp='\n---\n'.join(json.dumps(d) for d in docs))
    R.kubectl('-n', NS, 'wait', '--for=condition=Ready', 'pod', '--all', '--timeout=300s')
    for _ in range(120):
        if 'serving' in R.kubectl('-n', NS, 'logs', ROLE_POD['jet2'], check=False):
            return
        time.sleep(0.5)
    raise RuntimeError(f'the server never logged "serving": {R.kubectl("-n", NS, "logs", ROLE_POD["jet2"], check=False)[-300:]}')


def client_target():
    # with the mock control plane the policy forwards a flow to its original destination, and the node-H2 path takes only a
    # selected Pod endpoint (peer_node_pool_rpc_source: the endpoint must be a topology pod), so the client calls the server
    # pod's address; with the cluster's Linkerd the client calls the Service and Linkerd picks the endpoint
    if not MOCK_CP:
        return TARGET
    ip = R.kubectl('-n', NS, 'get', 'pod', ROLE_POD['jet2'], '-o', 'jsonpath={.status.podIP}').strip()
    return f'{ip}:{PORT}'


def client(mode, rate, warm, dur):
    cmd = (f'{BIN["jet1"]} -role client -target {client_target()} -sizes {SIZE} -phases rate -rates {rate} -conns {CONNS} '
           f'-warm {warm}s -dur {dur}s')
    script = shell(app_env('jet1', False, mode), cmd)
    sock = f'{REG_DIR}/rpccli.sock'
    # kubectl exec starts in the container's mount namespace, where the pod's start bound the socket under /host
    p = subprocess.run(['kubectl', '-n', NS, 'exec', 'rpccli', '--', 'chroot', '/host', '/bin/bash', '-c',
                        'ulimit -l unlimited && exec /usr/bin/setpriv --reuid=1002 --regid=1002 --init-groups /bin/bash -c "$0"',
                        script], capture_output=True, text=True, timeout=warm + dur + 300)
    out = p.stdout + p.stderr
    m = re.search(r'RESULT_JSON (\{.*\})', out)
    return (json.loads(m.group(1)) if m else None), out, p.returncode


class HostSampler(threading.Thread):
    def __init__(self, ctrs):
        super().__init__(daemon=True)
        self.ctrs, self.stop, self.s = ctrs, False, []

    def run(self):
        while not self.stop:
            try:
                self.s.append(R.snap(self.ctrs))
            except Exception:
                pass
            time.sleep(0.5)


def clock_offset(machine):
    best = None
    for _ in range(5):
        t0 = time.time()
        v = float(on(machine, 'date +%s.%N'))
        t1 = time.time()
        if best is None or t1 - t0 < best[0]:
            best = (t1 - t0, v - (t0 + t1) / 2)
    return best[1]


def samples(path):
    out, cur = [], None
    for l in open(path):
        if l.startswith('T '):
            cur = {'t': float(l.split()[1]), 'cpu': {}}
            out.append(cur)
        elif cur is None:
            continue
        elif l.startswith('cpu'):
            f = l.split()
            cur['cpu']['all' if f[0] == 'cpu' else f[0][3:]] = [int(x) for x in f[1:9]]
        elif l.startswith('P '):
            rest = l[2:].rpartition(')')[2].split()
            if len(rest) > 12:
                cur['proxy'] = int(rest[11]) + int(rest[12])
        elif l.startswith('S '):
            v = l.split()[1:]
            cur['sleeps'] = int(v[0]) if v else None
        elif l.startswith('O '):
            cur['online'] = l.split()[1]
        elif l.startswith('U '):
            v = l.split()[1:]
            cur['user'] = int(v[0]) if v else None
        elif l.startswith('C '):
            v = l.split()[1:]
            cur['pod'] = int(v[0]) if v else None
    return [s for s in out if 'all' in s['cpu']]


def window(ss, off, t0, t1):
    a = max((s for s in ss if s['t'] <= t0 + off), key=lambda s: s['t'], default=None)
    b = min((s for s in ss if s['t'] >= t1 + off), key=lambda s: s['t'], default=None)
    return (a, b) if a and b else (None, None)


def dpu_window(ss, off, t0, t1):
    a, b = window(ss, off, t0, t1)
    if not a:
        return None
    dt = b['t'] - a['t']
    per = {}
    for c, v1 in b['cpu'].items():
        v0 = a['cpu'].get(c)
        if not v0:
            continue
        d = [y - x for x, y in zip(v0, v1)]
        tot = sum(d) or 1
        per[c] = {'busy': (tot - d[3] - d[4]) / tot, 'user': (d[0] + d[1]) / 100 / dt, 'system': d[2] / 100 / dt,
                  'irq': d[5] / 100 / dt, 'softirq': d[6] / 100 / dt}
    w = {'dt': dt, 'per_cpu': per,
         'proxy': (b['proxy'] - a['proxy']) / 100 / dt if 'proxy' in a and 'proxy' in b else None}
    if a.get('sleeps') is not None and b.get('sleeps') is not None and b['sleeps'] >= a['sleeps']:
        w['worker_sleeps_per_s'] = (b['sleeps'] - a['sleeps']) / dt
    return w


def jet1_host_window(ss, off, t0, t1):
    a, b = window(ss, off, t0, t1)
    if not a:
        return None
    dt = b['t'] - a['t']
    idle = (b['cpu']['all'][3] + b['cpu']['all'][4] - a['cpu']['all'][3] - a['cpu']['all'][4]) / 100 / dt
    host = R.cpus_online(b.get('online', '0-15')) - idle
    user = ((b.get('user') or 0) - (a.get('user') or 0)) / 1e6 / dt
    podc = ((b.get('pod') or 0) - (a.get('pod') or 0)) / 1e6 / dt if a.get('pod') is not None else None
    return {'host': host - user, 'host_busy': host, 'user_slice': user, 'client_cores': podc, 'dt': dt}


def dpu_inst(mode, rate, d):
    out = {}
    th = threading.Thread(target=lambda: out.update(r=client(mode, rate, WARM, 8)), daemon=True)
    t0 = time.time()
    th.start()
    time.sleep(max(0, t0 + WARM + 1.5 - time.time()))
    res = {}
    def perf(n):
        res[n] = on(f'{n}dpu', 'read -r p; echo "$p" | sudo -S -p "" perf stat -x, -A -C 1 -e instructions,cycles -- sleep 5 2>&1',
                    inp=pw() + '\n', check=False)
    ths = [threading.Thread(target=perf, args=(n,)) for n in NODES]
    [t.start() for t in ths]
    [t.join() for t in ths]
    th.join(timeout=WARM + 8 + 300)
    nodes = {}
    for n, txt in res.items():
        cpus = {}
        for l in txt.splitlines():
            f = l.split(',')
            if len(f) > 3 and f[0].startswith('CPU') and f[1].strip().isdigit():
                cpus.setdefault(f[0][3:], {})[f[3].split(':')[0].strip()] = int(f[1])
        nodes[n] = {'cpus': cpus}
    r = (out.get('r') or (None,))[0] or {}
    q = {'rate': rate, 'rps': r.get('rps'), 'errors': r.get('errors'), 'count_s': 5, 'nodes': nodes}
    json.dump(q, open(f'{d}/dpu_inst.json', 'w'), indent=1)
    return q


def run_mode(res, mode):
    d0 = res
    os.makedirs(d0, exist_ok=True)
    tag = f'inter-{mode}-{int(time.time())}'
    meta = {'mode': mode, 'dpu_proxy_env': f'{BASE_ENV} {MODES[mode][0]}', 'pod_env': MODES[mode][1], 'rates': RATES,
            'conns': CONNS, 'size': SIZE, 'warm': WARM, 'dur': DUR, 'netns': NETNS,
            'bins': {n: on(n, f'md5sum {BIN[n]} {LIB[n]}/libdpumesh.so.6').split() for n in NODES},
            'dpu_bins': {n: on(f'{n}dpu', 'md5sum -b $(readlink -f ~/nodpainter/linkerd2-proxy.nodpainter)').split()[0] for n in NODES}}
    R.log(f'== {mode}', json.dumps({k: meta[k] for k in ('dpu_proxy_env', 'pod_env', 'conns', 'size', 'warm', 'dur')}))
    samp = None
    try:
        started = start_proxies(mode, tag)
        meta['dpu_started'] = started
        for n in NODES:
            R.log(f'dpu proxy {n}:', started[n].strip().splitlines()[-1][:300])
            if 'node-H2 lanes' not in started[n] or ' 0 node-H2 lanes' in started[n]:
                raise RuntimeError(f'{n}: the DPU proxy did not bring its node-H2 lane up: {started[n][-300:]}')
        # each host's dpumeshd reports its channels healthy once its DPU's local control answers
        for _ in range(120):
            alloc = {n: R.kubectl('get', 'node', n, '-o', 'jsonpath={.status.allocatable.dpumesh\\.io/channel}').strip()
                     for n in NODES}
            if all(v not in ('', '0') for v in alloc.values()):
                break
            time.sleep(1)
        else:
            raise RuntimeError(f'dpumesh.io/channel never allocatable: {alloc}')
        deploy(mode)
        meta['containers'] = ctrs = R.containers()
        json.dump(meta, open(f'{d0}/meta.json', 'w'), indent=1)
        for tries in range(1, 6):
            r0, out0, _ = client(mode, 500, 2, 3)
            open(f'{d0}/prime.txt', 'a').write(f'=== try {tries}\n{out0}\n')
            if r0 and not r0['errors'] and r0['calls']:
                break
            if tries == 5:
                raise RuntimeError(f'prime failed: {out0[-500:]}')
            R.log(f'  prime try {tries} failed ({out0.strip()[-160:]}); again in 5 s')
            time.sleep(5)
        R.log(f"  prime: {r0['rps']:.0f} calls/s p50 {r0['p50_us'] / 1e3:.2f} ms")
        off = {f'{n}dpu': clock_offset(f'{n}dpu') for n in NODES}
        off['jet1'] = clock_offset('jet1')
        meta['clock_offsets_s'] = off
        for n in NODES:
            on(f'{n}dpu', 'cat > /tmp/nodpainter-sampler.sh', inp=SAMPLER)
            on(f'{n}dpu', 'nohup taskset -c 0 sh /tmp/nodpainter-sampler.sh ~/nodpainter/run/proxy.pid /tmp/nodpainter-dpusamp.txt '
                          '> /dev/null 2>&1 < /dev/null &')
        cli_uid = R.kubectl('-n', NS, 'get', 'pod', 'rpccli', '-o', 'jsonpath={.metadata.uid}').strip()
        on('jet1', 'cat > /tmp/nodpainter-hostsamp.sh', inp=HOST_SAMPLER)
        on('jet1', f'nohup sh /tmp/nodpainter-hostsamp.sh {cli_uid} /tmp/nodpainter-hostsamp.txt > /dev/null 2>&1 < /dev/null &')
        json.dump(meta, open(f'{d0}/meta.json', 'w'), indent=1)
        samp = HostSampler(ctrs)
        samp.start()
        for rate in RATES:
            d = f'{d0}/r{rate}'
            os.makedirs(d, exist_ok=True)
            res_, out, rc = client(mode, rate, WARM, DUR)
            open(f'{d}/client.txt', 'w').write(out)
            if not res_:
                R.log(f'  r{rate}: no result (exit {rc}): {out.strip()[-200:]}')
                break
            t0, t1 = res_['start_ns'] / 1e9, res_['end_ns'] / 1e9
            time.sleep(1.5)
            s = {'mode': mode, 'rate': rate, 'result': res_, 'achieved': res_['rps'], 'errors': res_['errors'],
                 'p50_ms': res_['p50_us'] / 1e3, 'p90_ms': res_['p90_us'] / 1e3, 'p99_ms': res_['p99_us'] / 1e3,
                 'host': {}, 'user_slice': {}, 'dpu': {}, 'dpu_proxy': {}, 'dpu_worker_sleeps_per_s': {}, 'cpu0_busy': {}}
            a = max((x for x in samp.s if x['t'] <= t0), key=lambda x: x['t'], default=None)
            b = min((x for x in samp.s if x['t'] >= t1), key=lambda x: x['t'], default=None)
            if a and b:
                dt = b['t'] - a['t']
                host, _ = R.busy_cores(a, b)
                user = (b['user'].get('usage_usec', 0) - a['user'].get('usage_usec', 0)) / 1e6 / dt
                s['host']['jet2'], s['user_slice']['jet2'] = host - user, user
                s['server_cores'] = sum((b['cg'][c].get('usage_usec', 0) - a['cg'][c].get('usage_usec', 0)) / 1e6 / dt
                                        for c, v in ctrs.items() if v['pod'] == ROLE_POD['jet2'])
            subprocess.run([ON, 'jet1', 'cat /tmp/nodpainter-hostsamp.txt'], stdout=open(f'{d0}/jet1_host_samples.txt', 'w'))
            hw = jet1_host_window(samples(f'{d0}/jet1_host_samples.txt'), off['jet1'], t0, t1)
            if hw:
                s['host']['jet1'], s['user_slice']['jet1'], s['client_cores'] = hw['host'], hw['user_slice'], hw['client_cores']
            line = f"  {mode} r{rate}: {res_['rps']:.0f} calls/s p50 {s['p50_ms']:.2f} p99 {s['p99_ms']:.2f} ms err {res_['errors']}"
            for n in NODES:
                subprocess.run([ON, f'{n}dpu', 'cat /tmp/nodpainter-dpusamp.txt'], stdout=open(f'{d0}/dpu_{n}_samples.txt', 'w'))
                w = dpu_window(samples(f'{d0}/dpu_{n}_samples.txt'), off[f'{n}dpu'], t0, t1)
                if w:
                    s['dpu'][n], s['dpu_proxy'][n] = w, w['proxy']
                    s['dpu_worker_sleeps_per_s'][n] = w.get('worker_sleeps_per_s')
                    s['cpu0_busy'][n] = w['per_cpu'].get('0', {}).get('busy')
                    line += f" | {n} cpu1 {w['per_cpu'].get('1', {}).get('busy', 0):.2f}"
            line += f" | host jet1 {s['host'].get('jet1', float('nan')):.2f} jet2 {s['host'].get('jet2', float('nan')):.2f}"
            if DPU_INST:
                q = dpu_inst(mode, rate, d)
                line += f" | inst load {q.get('rps') or 0:.0f} calls/s"
            json.dump(s, open(f'{d}/summary.json', 'w'), indent=1)
            R.log(line)
            ends = s['errors'] or s['p99_ms'] >= STOP_P99_MS or s['achieved'] < STOP_ACHIEVED * rate
            dead = [n for n in NODES if 'alive' not in on(f'{n}dpu', 'test -d /proc/$(cat ~/nodpainter/run/proxy.pid) && echo alive',
                                                         check=False)]
            if ends:
                R.log(f'  {mode}: r{rate} ends the curve' + (f' (the {", ".join(dead)} DPU proxy died with it)' if dead else ''))
                break
            if dead:
                raise RuntimeError(f'the {", ".join(dead)} DPU proxy died during or after r{rate}')
    except Exception as e:
        R.log(f'!! {mode}: {e}')
    finally:
        if samp:
            samp.stop = True
        for n in NODES:
            on(f'{n}dpu', 'pkill -f nodpainter-sampler.sh', check=False)
        on('jet1', 'pkill -f nodpainter-hostsamp.sh', check=False)
        R.kubectl('delete', 'ns', NS, '--ignore-not-found', '--wait=true', '--timeout=180s', check=False)
        on('jet1', f'rm -f {REG_DIR}/rpccli.sock', sudo=True, check=False)
        on('jet2', f'rm -f {REG_DIR}/{ROLE_POD["jet2"]}.sock', sudo=True, check=False)
        stop_proxies(tag, d0)


def main():
    import signal
    # a stopped chain (TERM) still stops both DPU proxies and the pods: the finally of run_mode runs
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    res, mode = sys.argv[1], sys.argv[2]
    os.makedirs(res, exist_ok=True)
    R.LOG = f'{res}/run.log'
    R.log('start inter rpc1 run', json.dumps({'mode': mode, 'rates': RATES}))
    run_mode(res, mode)
    R.log('done')


if __name__ == '__main__':
    main()
