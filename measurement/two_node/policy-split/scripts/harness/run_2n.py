#!/usr/bin/env python3
"""run_2n.py RESULTS_DIR: run_mi.py's measurement with the application placed on two nodes (NODE_LAYOUT, mk2n.py).

APP=ob (default): Online Boutique, as run_mi.py runs it. APP=dsb: DeathStarBench hotelReservation, as
../dsb/run_dsb.py runs it (its phased deployment, its checks, its k6 scripts; LOADGEN=wrk2 for DeathStarBench's
wrk2 and workload script). APP=dsbp: the choibar fork's hotelReservation, as ../dsb-choibar/run_dsb.py runs it
(its chart and image, every load DeathStarBench's wrk2: LOADGEN=wrk2 WRK2_ALL=1); NODE_LAYOUT split puts the
frontend Deployment on NODE_B (mk.py HR_NODES), one keeps every pod on NODE_A.

What stays as in the one-node sets (DPUMesh/measurement/ob, dsb): the configurations (run.py PLAN, picked with
MI_CFGS), each on a fresh deployment with its policies read back (run.py evidence), latency1 (one request
outstanding, 2 s warm + 13 s), then every load of MI_RATES: 20 s of k6 open loop (2 s warm, CPU over 2.5-10 s,
k6's latency over 2-15 s), or with LOADGEN=wrk2 one wrk2 per frontend (10 s calibration, then the recorded part;
the CPU window follows the calibration, run_dsb.py). MI_STOP_P50_MS / MI_STOP_P99_MS end a configuration's loads
as in run_mi.py (a load curve; MI_STOP_LOW as there too). No profiler runs at any point.

What two nodes change:
  placement    mk2n.py NODE_LAYOUT (one | split | spread; dsbp: one | split); every pod is checked to run on its node.
  CPU          nodesnap.py takes the two CPU snapshots on each node at the same two times (the driver's clock,
               corrected by each node's measured clock offset), so every point has, per node, what run.py has
               for jet2: host busy cores, the login sessions (user.slice), app and proxy containers, node
               agents, the busiest proxy thread; and also the mesh control-plane pods on that node, the packets
               on the node's network device (what crosses nodes), C6/C6P entries and the load generator's own
               CPU. With OB_APP_THREADS=1 also every application thread's CPU and each application container's
               wait for a CPU (run.py's thr and wait), on both nodes.
  waypoint     WP_PLACE says where the ambient waypoint replicas run: a = all on NODE_A, b = all on NODE_B,
               ab = spread over both (OB_WAYPOINT_REPLICAS must then be even). Checked on the running pods.
               They are placed right after the waypoint step, so with APP=dsb before the services start (a
               waypoint pod replaced later would close the connections the services keep, run_dsb.py).
  shared proxy ztunnel and cilium-envoy are expected once on each node (mesh2n.sh installs them on both).

Environment (besides run.py's, run_mi.py's and the application's: HELPERS, MI_CFGS, MI_RATES, MI_STOP_*, LOADGEN,
WRK2_*, OB_N_CAT, OB_N_CUR, OB_N_REC, HR_LAYOUT, HR_MEMC_TIMEOUT, OB_APP_THREADS, OB_WAYPOINT_*):
  APP               ob | dsb
  NODE_LAYOUT       one | split | spread (default spread; not LAYOUT, which gen.py reads as its DPUMesh worker file)
  NODE_A, NODE_B    the measured nodes (jet2, jet1); this script runs on NODE_A
  NB                a program that runs its argument as a shell command on NODE_B (default HELPERS/j1)
  LG                the same for the load generator's host (default HELPERS/j1); it must reach the frontends'
                    ClusterIPs (a cluster node, or a machine with a route to them through a node: run_2n.sh)
  LG_NODE           the measured node the load generator runs on, or empty when it is a third machine
                    (default: NODE_B when LG is NB). k6's CPU is then recorded on that node. On a third machine
                    nodesnap.py runs there too: k6's CPU, the machine's busy cores and, with LG_NIC, the bytes on
                    its network device (summary.json loadgen, snap-loadgen.json)
  LG_CPUS           the CPUs k6 is pinned to (default 4-15, as in the one-node sets; wrk2 is always on 4-15)
  LG_NIC            a third machine's network device towards the cluster
  NIC_A, NIC_B      each node's network device towards the other node (default ens4f0np0)
  WP_PLACE          a | b | ab (default ab)
  STOP_AFTER_DROPS  N: a configuration's loads end after N loads in a row that dropped or failed requests
  MI_REDO_CORES     C: a point whose CPU window had C cores or more of the login sessions (user.slice) plus pods of
                    other namespaces on either measured node is measured again once both are quiet, up to
                    MI_REDO_MAX (2) times; each busy attempt stays as r<rate>.busy<k> (run_mi.py's rule)
  DRY=1             print the plan and the placement, touch nothing

Per point, in RESULTS_DIR/<config>/rep1/r<rate>/: k6.json, meta.json, restarts.json, summary.json (latency, the
two nodes' sums and each node's values), and per node snap-<node>.json / summary-<node>.json in run.py's
format (hostdp.py and cpu_split.py read them as they read a jet2 point).

PERF2N=1 (2026-11-23, the two-node policy split): after each point's CPU window a perf record of all CPUs runs on
both measured nodes over the same R.B_S seconds (cycles, 499 Hz, LBR call graphs, every cgroup: run.py's PROFILE
on jet2), from PERF_LAG s after the window's planned end (each node's own clock, corrected by its offset), so the
CPU window stays profiler-free; right after the point, while the containers and their binaries are still there,
perf script on each node into perf-<node>.txt.gz in the point's directory. Without it nothing changes."""
import json, os, shlex, subprocess, sys, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
APP = os.environ.get('APP', 'ob')
assert APP in ('ob', 'dsb', 'dsbp'), f'APP={APP}'
LAYOUT = os.environ.get('NODE_LAYOUT', 'spread')
D = None
if APP == 'dsbp':           # the frontend's node, for mk.py (its subprocesses inherit it)
    assert LAYOUT in ('one', 'split'), f'APP=dsbp: NODE_LAYOUT one or split, not {LAYOUT}'
    os.environ['HR_NODES'] = f"frontend={os.environ.get('NODE_B', 'jet1')}" if LAYOUT == 'split' else ''
if APP in ('dsb', 'dsbp'):  # run_dsb.py sets run.py's application constants, the phased deployment and R.apply_steps
    sys.path.insert(0, os.path.join(os.path.dirname(HERE), 'dsb' if APP == 'dsb' else 'dsb-choibar'))
    import run_dsb as D
import run as R
import run_mi as M          # sets run.py's 20 s point timing; fresh(), restarts()
import mk2n

AGENT = f'{HERE}/nodesnap.py'
NODE_A, NODE_B = mk2n.NODE_A, mk2n.NODE_B
NODES = (NODE_A, NODE_B)
NB = os.environ.get('NB') or f'{R.HELPERS}/j1'
LG = os.environ.get('LG') or f'{R.HELPERS}/j1'
LG_NODE = os.environ.get('LG_NODE', NODE_B if LG == NB else '')
LG_CPUS = os.environ.get('LG_CPUS', '4-15')
LG_NIC = os.environ.get('LG_NIC', '')
LGN = 'loadgen'             # the load generator's machine when it is not a measured node: its agent and files
LG_THIRD = not LG_NODE
NIC = {NODE_A: os.environ.get('NIC_A', 'ens4f0np0'), NODE_B: os.environ.get('NIC_B', 'ens4f0np0')}
REMOTE = os.environ.get('REMOTE_DIR', R.K6)
WP_PLACE = os.environ.get('WP_PLACE', 'ab')
STOP_AFTER_DROPS = int(os.environ.get('STOP_AFTER_DROPS', '0'))
REDO_CORES = float(os.environ['MI_REDO_CORES']) if os.environ.get('MI_REDO_CORES') else None
REDO_MAX = int(os.environ.get('MI_REDO_MAX', 2))
MGMT_NS = ('kube-system', 'kube-flannel')     # the cluster's own pods: part of the host, not another user's
DRY = os.environ.get('DRY') == '1'
WRK2 = R.LOADGEN == 'wrk2'
assert not WRK2 or LG_CPUS == '4-15', 'run.py wrk2_start pins wrk2 to CPUs 4-15'
WHERE = {}                  # the waypoint pods' nodes, set when the waypoint step is applied
LATE_S = 0.3                # a snapshot taken this much off its planned time repeats the point
K6_START_S = 1.5            # k6 must be started within this time of the point's time zero
WP_SEL = 'gateway.networking.k8s.io/gateway-name=waypoint'
# mesh pods outside the boutique namespace: pod name prefix -> (role, kind). 'sidecar' = a proxy on the data
# path, 'meshctl' = a node agent (run.py's MESHCTL), 'meshcp' = a control-plane pod (on a measured node now)
MESH_PODS = {'istio-system': [('ztunnel', 'sidecar', 'ztunnel'), ('istio-cni-node', 'meshctl', 'istio-cni'),
                              ('istiod', 'meshcp', 'istiod')],
             'kube-system': [('cilium-envoy', 'sidecar', 'cilium-envoy'), ('cilium-operator', 'meshcp', 'cilium-operator'),
                             ('cilium-', 'meshctl', 'cilium-agent')],
             'linkerd': [('linkerd-', 'meshcp', 'linkerd-cp')],
             'otel': [('otel-collector', 'meshcp', 'otel-collector')]}

R.J1 = LG                   # run.py's j1(): k6_wait, k6_csv and the light load talk to the load generator
PERF2N = os.environ.get('PERF2N') == '1'
PERF_LAG = 0.3              # s after the CPU window's planned end (a snapshot may be up to LATE_S late)
PERF_REC = ['-q', '-a', '-e', 'cycles', '-F', '499', '--call-graph', 'lbr', '--all-cgroups']
PERF_SCRIPT = '--no-inline -F comm,pid,tid,cpu,time,period,ip,sym,dso,cgroup'
RPERF = '/home/jukebox/perf2n'      # NODE_B's perf files while a point is symbolized (removed once fetched)


def ncpus(spec):
    n = 0
    for part in spec.split(','):
        lo, _, hi = part.partition('-')
        n += int(hi or lo) - int(lo) + 1
    return n


# ---------------------------------------------------------------- the node agent

def agent_cmd(node, args):
    if node == NODE_A:
        return [sys.executable, AGENT, *args]
    return [LG if node == LGN else NB, f"python3 {REMOTE}/nodesnap.py {' '.join(args)}"]


def agent_start(node, args, spec):
    p = subprocess.Popen(agent_cmd(node, args), stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        p.stdin.write(json.dumps({'containers': spec}))
        p.stdin.close()
    except BrokenPipeError:
        pass
    p.stdin = None
    return p


def agent_end(p, node):
    out, err = p.communicate()
    if p.returncode or '{' not in out:
        raise RuntimeError(f'nodesnap on {node} -> {p.returncode}: {err[-500:]}')
    return json.loads(out[out.index('{'):])


def agent(node, args, spec=None):
    return agent_end(agent_start(node, args, spec or {}), node)


def clock_offset(node):
    """(node's clock - this clock, round trip) in seconds, from the fastest of five round trips"""
    if node == NODE_A:
        return 0.0, 0.0
    best = None
    for _ in range(5):
        t0 = time.time()
        t = agent(node, ['--now'])['t']
        t1 = time.time()
        if best is None or t1 - t0 < best[1]:
            best = (t - (t0 + t1) / 2, t1 - t0)
    return best


# ---------------------------------------------------------------- deployment

def deploy2(group, mesh):
    """run.py deploy with mk2n.py's placement, checked on the running pods."""
    R.kubectl('delete', 'ns', R.NS, '--ignore-not-found', '--wait=true', '--timeout=180s', check=False)
    R.kubectl('create', 'ns', R.NS)
    if mesh == 'istio':
        R.kubectl('label', 'ns', R.NS, 'istio-injection=enabled')
    elif mesh == 'ambient':
        R.kubectl('label', 'ns', R.NS, 'istio.io/dataplane-mode=ambient')
    R.kubectl('apply', '-f', '-', inp=R.sh([sys.executable, f'{HERE}/mk2n.py', LAYOUT, group]))
    R.kubectl('-n', R.NS, 'wait', '--for=condition=Ready', 'pod', '--all', '--timeout=420s')
    pods = json.loads(R.kubectl('-n', R.NS, 'get', 'pods', '-o', 'json'))['items']
    assert len(pods) == R.NPODS, f'{len(pods)} pods'
    want = {'l5d': 'linkerd-proxy', 'istio': 'istio-proxy'}.get(mesh)
    for p in pods:
        names = [c['name'] for c in p['spec'].get('initContainers', []) + p['spec']['containers']]
        if want:
            assert want in names, f"{p['metadata']['name']} has no {want}: {names}"
        else:
            assert not {'linkerd-proxy', 'istio-proxy'} & set(names), names
    if mesh == 'ambient':       # istio-cni redirected every pod to its node's ztunnel
        for _ in range(30):
            pods = json.loads(R.kubectl('-n', R.NS, 'get', 'pods', '-o', 'json'))['items']
            off = [p['metadata']['name'] for p in pods
                   if p['metadata'].get('annotations', {}).get('ambient.istio.io/redirection') != 'enabled']
            if not off:
                break
            time.sleep(1)
        assert not off, f'not redirected to ztunnel: {off}'
    if mesh == 'cilium':        # every pod is a Cilium endpoint on its node
        eps = json.loads(R.kubectl('-n', R.NS, 'get', 'ciliumendpoints', '-o', 'json'))['items']
        assert len(eps) == R.NPODS, f'{len(eps)} cilium endpoints'


def apply_tier2(group, tier):
    """run_dsb.py apply_tier with mk2n.py's placement"""
    text = R.sh([sys.executable, f'{D.HERE}/mk.py', group], env=dict(os.environ, HR_TIER=tier))
    R.kubectl('apply', '-f', '-', inp=mk2n.place_text(text, LAYOUT))


def want_nodes():
    """{pod: the node the layout names} for the application's pods (dsbp: its Deployments' running pods)"""
    if APP != 'dsbp':
        return {p: mk2n.node_of(p, LAYOUT) for p in mk2n.pod_names()}
    out = {}
    for p in json.loads(R.kubectl('-n', R.NS, 'get', 'pods', '-o', 'json'))['items']:
        if p['metadata'].get('deletionTimestamp'):
            continue
        kind = p['metadata'].get('labels', {}).get('app', '')
        kind = kind[:-len('-' + D.MK.FULL)] if kind.endswith('-' + D.MK.FULL) else kind
        if p['metadata'].get('labels', {}).get('hr') == '1':
            out[p['metadata']['name']] = D.MK.NODES.get(kind, NODE_A) if LAYOUT == 'split' else NODE_A
    return out


def check_placement():
    """every application pod runs, on the node the layout names"""
    on = {p['metadata']['name']: p['spec'].get('nodeName')
          for p in json.loads(R.kubectl('-n', R.NS, 'get', 'pods', '-o', 'json'))['items']}
    want = want_nodes()
    wrong = [(p, on.get(p)) for p, n in want.items() if on.get(p) != n]
    assert not wrong, f'pods missing or on the wrong node: {wrong}'
    assert len(want) == R.NPODS, f'{len(want)} application pods, not {R.NPODS}'


def nb_root(script):
    """script as root on NODE_B (the sudo password from HELPERS/.pw, as lib2n.sh nb_root)"""
    pw = open(f'{R.HELPERS}/.pw').read().strip()
    return R.sh([NB, 'read -r PW; S=$(cat); echo "$PW" | sudo -S -p "" bash -c "$S"'], input=f'{pw}\n{script}', check=False)


def raise_nofile2():
    """run_dsb.py raise_nofile on both nodes: every process of the measured containers (application, sidecars, node
    proxies) gets its open-file soft limit raised to the hard limit 524,288 (containerd 2.x starts them at 1,024)"""
    ctrs = containers2()
    lims = {}
    for n in NODES:
        paths = sorted({c['cgroup'] for c in ctrs[n].values() if c['role'] in ('app', 'redis', 'sidecar')})
        script = ('for g in ' + ' '.join(paths) + '; do for p in $(cat $g/cgroup.procs 2>/dev/null); do '
                  'prlimit --pid $p --nofile=524288:524288 2>/dev/null; echo "$(awk \'/Max open files/{print $4}\' /proc/$p/limits)"; '
                  'done; done')
        if not paths:           # no measured container on this node (layout one: jet1 has none)
            lims[n] = [], 0
            continue
        out = R.sh([f'{R.HELPERS}/sudo2', 'bash', '-c', script], check=False) if n == NODE_A else nb_root(script)
        lims[n] = sorted(set(out.split())), len(out.split())
    R.log('  open-file limit raised to 524288: ' + ', '.join(f'{n} {c} processes, soft limits now {v}' for n, (v, c) in lims.items()))
    bad = {n: v for n, (v, c) in lims.items() if c and v != ['524288']}
    assert not bad, f'open-file limits not raised: {bad}'


def with_waypoint(apply):
    """apply_steps that places the waypoint replicas as soon as the waypoint step is in"""
    def f(group, steps):
        apply(group, steps)
        if 'amb-waypoint' in steps:
            WHERE.clear()
            WHERE.update(place_waypoint())
            R.log(f'  waypoint {WP_PLACE}: ' + ' '.join(f'{p}@{n}' for p, n in sorted(WHERE.items())))
    return f


def place_waypoint():
    """Put the waypoint replicas (run.py apply_steps scaled them) on the nodes WP_PLACE names: {pod: node}."""
    spec = {'tolerations': [{'key': 'dpumesh.io/bench', 'operator': 'Exists', 'effect': 'NoSchedule'}]}
    if WP_PLACE in ('a', 'b'):
        spec['nodeSelector'] = {'kubernetes.io/hostname': NODE_A if WP_PLACE == 'a' else NODE_B}
    elif WP_PLACE == 'ab':
        assert R.WAYPOINT_REPLICAS % 2 == 0, f'WP_PLACE=ab needs an even OB_WAYPOINT_REPLICAS, not {R.WAYPOINT_REPLICAS}'
        # only the pods of the new ReplicaSet count (matchLabelKeys), so the rollout's old pods do not skew it
        spec['topologySpreadConstraints'] = [{'maxSkew': 1, 'topologyKey': 'kubernetes.io/hostname',
                                              'whenUnsatisfiable': 'DoNotSchedule', 'matchLabelKeys': ['pod-template-hash'],
                                              'labelSelector': {'matchLabels': dict([WP_SEL.split('=')])}}]
    else:
        raise RuntimeError(f'WP_PLACE={WP_PLACE}')
    R.kubectl('-n', R.NS, 'patch', 'deploy', 'waypoint', '--type', 'merge', '-p', json.dumps({'spec': {'template': {'spec': spec}}}))
    R.kubectl('-n', R.NS, 'rollout', 'status', 'deploy/waypoint', '--timeout=180s')
    # every waypoint pod of the new ReplicaSet Ready and the old ReplicaSet's pods gone (kubectl wait -l also picks the
    # terminating pods and fails when one of them disappears while it waits; a terminating pod still listed when the
    # containers are collected has no cgroup by the time the node agent looks)
    t = time.time()
    while True:
        allp = json.loads(R.kubectl('-n', R.NS, 'get', 'pods', '-l', WP_SEL, '-o', 'json'))['items']
        ps = [p for p in allp if not p['metadata'].get('deletionTimestamp')]
        ready = [p for p in ps if any(c['type'] == 'Ready' and c['status'] == 'True' for c in p['status'].get('conditions', []))]
        if len(ps) == R.WAYPOINT_REPLICAS and len(ready) == len(ps) and len(allp) == len(ps):
            break
        if time.time() - t > 180:
            raise RuntimeError(f'waypoint pods not ready: {len(ready)}/{len(ps)} of {R.WAYPOINT_REPLICAS}, '
                               f'{len(allp) - len(ps)} terminating')
        time.sleep(2)
    where = waypoints()
    on = {n: sum(1 for v in where.values() if v == n) for n in NODES}
    want = {'a': {NODE_A: R.WAYPOINT_REPLICAS, NODE_B: 0}, 'b': {NODE_A: 0, NODE_B: R.WAYPOINT_REPLICAS},
            'ab': {n: R.WAYPOINT_REPLICAS // 2 for n in NODES}}[WP_PLACE]
    assert on == want, f'waypoint replicas per node {on}, want {want} (WP_PLACE={WP_PLACE})'
    return where


def waypoints():
    pods = json.loads(R.kubectl('-n', R.NS, 'get', 'pods', '-l', WP_SEL, '-o', 'json'))['items']
    return {p['metadata']['name']: p['spec'].get('nodeName') for p in pods if not p['metadata'].get('deletionTimestamp')}


def containers2():
    """{node: {container id: {pod, ns, container, role, kind, cgroup}}}: the boutique containers and the mesh
    pods (MESH_PODS) on the two nodes, from the API server; each node's agent finds the cgroups."""
    out = {n: {} for n in NODES}
    for p in json.loads(R.kubectl('get', 'pods', '-A', '-o', 'json'))['items']:
        node, pod, ns = p['spec'].get('nodeName'), p['metadata']['name'], p['metadata']['namespace']
        if node not in out:
            continue
        fixed = None
        if ns != R.NS:
            fixed = next((x[1:] for x in MESH_PODS.get(ns, []) if pod.startswith(x[0])), None)
            if not fixed and ns not in MGMT_NS:     # another user's pod on a measured node: its CPU is recorded
                fixed = ('other', f'{ns}/{pod}')
            if not fixed:
                continue
        for st in p['status'].get('initContainerStatuses', []) + p['status'].get('containerStatuses', []):
            cid = (st.get('containerID') or '').split('://')[-1]
            if not cid or not st.get('state', {}).get('running'):
                continue
            if fixed:
                role, kind = fixed
            elif st['name'] in ('linkerd-proxy', 'istio-proxy'):
                role = 'sidecar'
                kind = 'waypoint' if p['metadata'].get('labels', {}).get(WP_SEL.split('=')[0]) else 'sidecar'
            else:
                role, kind = ('redis' if pod == 'redis-cart' else 'app'), None
            out[node][cid] = {'pod': pod, 'ns': ns, 'container': st['name'], 'role': role, 'kind': kind, 'node': node}
    for n in NODES:
        r = agent(n, ['--resolve'], out[n])
        missing = [k for k in r['missing'] if out[n][k]['role'] != 'other']
        if missing:
            raise RuntimeError(f"{n}: no cgroup for {[out[n][k]['pod'] + '/' + out[n][k]['container'] for k in missing][:5]}")
        for k in r['missing']:
            del out[n][k]
        for cid, path in r['cgroups'].items():
            out[n][cid]['cgroup'] = path
    return out


def check_containers2(ctrs, group, steps):
    """One app container per pod on the node the layout names, and the proxies this configuration should have."""
    mesh = R.mesh_of(group)
    apps = {n: sum(1 for c in ctrs[n].values() if c['role'] in ('app', 'redis')) for n in NODES}
    kinds = {n: {} for n in NODES}
    for n in NODES:
        for c in ctrs[n].values():
            if c['role'] == 'sidecar':
                kinds[n][c['kind']] = kinds[n].get(c['kind'], 0) + 1
    tot = lambda k: sum(kinds[n].get(k, 0) for n in NODES)
    want = want_nodes()
    layout = {n: sum(1 for v in want.values() if v == n) for n in NODES}
    ok = apps == layout
    if mesh in ('l5d', 'istio'):
        ok = ok and tot('sidecar') == R.NPODS
    elif mesh == 'ambient':
        ok = ok and all(kinds[n].get('ztunnel', 0) == 1 for n in NODES) and \
            tot('waypoint') == (R.WAYPOINT_REPLICAS if 'amb-waypoint' in steps else 0)
    elif mesh == 'cilium':
        ok = ok and all(kinds[n].get('cilium-envoy', 0) == 1 for n in NODES)
    else:
        ok = ok and not any(kinds[n] for n in NODES)
    assert ok, f'app containers {apps} (layout {layout}), proxies {kinds}'


# ---------------------------------------------------------------- measurement

def wait_quiet2(ctrs, off, limit=1.0):
    """run.py wait_quiet on both nodes: each node's busy cores outside the boutique and proxy containers < limit."""
    for _ in range(60):
        o = R.others_running()
        if o:
            R.log('  WAIT another user is running:', o.splitlines()[0][:120])
            time.sleep(30)
            continue
        now = time.time()
        ps = {n: agent_start(n, ['--at', f'{now + 1 + off[n][0]:.3f}', '--at', f'{now + 6 + off[n][0]:.3f}'], ctrs[n]) for n in NODES}
        out = {}
        for n in NODES:
            a, b = agent_end(ps[n], n)['snaps']
            out[n] = R.busy_cores(a, b)[1]
        if all(v < limit for v in out.values()):
            return out
        R.log('  WAIT host busy outside the pods ' + ' '.join(f'{n} {v:.2f}' for n, v in out.items()) + ' cores')
        time.sleep(10)
    raise RuntimeError('hosts never quiet')


def k6_start2(tag, rate, warm, measure, prof):
    """run.py k6_start on the load generator, pinned to LG_CPUS."""
    ts = time.time()
    csv = f'--out csv={R.K6}/out-{tag}.csv.gz ' if R.K6CSV else ''
    R.j1(f"cd {R.K6}; rm -f out-{tag}.json; GOMAXPROCS={ncpus(LG_CPUS)} nohup taskset -c {LG_CPUS} ./k6 run -q --no-color "
         f"-e TARGET={','.join(R.FRONTENDS)} -e RATE={rate} -e WARM_S={warm} -e MEASURE_S={measure} -e PROF_S={prof} "
         f"-e OUT={R.K6}/out-{tag}.json {R.K6_ENV}{csv}{R.K6_SCRIPT} > k6-{tag}.log 2>&1 < /dev/null & echo $! > {R.K6}/pid-{tag}")
    return ts


def lg_smoke():
    """run.py smoke from the load generator: every frontend answers it over the path the load takes"""
    urls = sorted({fe + path for fe in R.FRONTENDS for path in R.SMOKE_PATHS})
    out = R.sh([LG, f'for u in {" ".join(shlex.quote(u) for u in urls)}; do echo "$u $(curl -s -o /dev/null -w "%{{http_code}}" --max-time 20 "$u")"; done'],
               check=False)
    got = dict(l.split() for l in out.splitlines() if len(l.split()) == 2)
    return [(u, got.get(u)) for u in urls if got.get(u) not in ('200', '302')]


R.k6_start = k6_start2      # run.py's light_load uses it too
if APP == 'dsb':
    D.apply_tier = apply_tier2
    D.OB_APPLY = with_waypoint(D.OB_APPLY)
elif APP == 'dsbp':         # mk.py places the pods itself (HR_NODES)
    D.OB_APPLY = with_waypoint(D.OB_APPLY)
    D.raise_nofile = raise_nofile2
else:
    R.apply_steps = with_waypoint(R.apply_steps)


def node_summary(out, ctrs):
    """One node's cores between its two snapshots, in run.py measure()'s keys plus the two-node ones."""
    a, b = out['snaps']
    dt, hz = b['t'] - a['t'], out['hz']
    host, outside = R.busy_cores(a, b)

    def used(group, k):
        if k not in a.get(group, {}) or k not in b.get(group, {}):
            return 0.0      # a container that restarted during the window
        return (b[group][k].get('usage_usec', 0) - a[group][k].get('usage_usec', 0)) / 1e6 / dt
    app = side = other = 0.0
    by_kind, ctl, cp, top, others = {}, {}, {}, {}, {}
    for k, v in ctrs.items():
        if v['role'] == 'sidecar':
            c = used('cg', k)
            side += c
            by_kind[v['kind']] = by_kind.get(v['kind'], 0) + c
            ta = a['thr'].get(k, {})
            for tid, (comm, ticks) in b['thr'].get(k, {}).items():
                c = (ticks - ta[tid][1]) / hz / dt if tid in ta else 0
                if c > top.get(v['kind'], [0])[0]:
                    top[v['kind']] = [c, f"{v['pod']}/{comm}"]
        elif v['role'] in ('app', 'redis'):
            app += used('cg', k)
        elif v['role'] == 'meshctl':
            ctl[v['kind']] = ctl.get(v['kind'], 0) + used('meshctl', k)
        elif v['role'] == 'meshcp':
            cp[v['kind']] = cp.get(v['kind'], 0) + used('meshcp', k)
        elif v['role'] == 'other':
            c = used('other', k)
            other += c
            others[v['kind']] = others.get(v['kind'], 0) + c
    user = (b['user'].get('usage_usec', 0) - a['user'].get('usage_usec', 0)) / 1e6 / dt
    nic = rx = tx = None
    if a.get('nic') and b.get('nic'):
        nic = sum(b['nic'][k] - a['nic'][k] for k in ('rx_packets', 'tx_packets')) / dt
        rx, tx = ((b['nic'][k] - a['nic'][k]) * 8 / 1e6 / dt for k in ('rx_bytes', 'tx_bytes'))
    c6 = sum(b['cpuidle'][s][0] - a['cpuidle'].get(s, [0])[0] for s in b['cpuidle'] if s.startswith('C6'))
    k6 = k6_user = None
    if a.get('proc') and b.get('proc') and a['proc']['pid'] == b['proc']['pid']:
        k6 = (b['proc']['ticks'] - a['proc']['ticks']) / hz / dt
        k6_user = 'user.slice' in b['proc']['cgroup']
    return {'window_s': dt, 'host_busy': host, 'user_slice': user, 'host': host - user, 'outside': outside,
            'app_cores': app, 'sidecar_cores': side, 'proxy_cores_by_kind': by_kind, 'meshctl_cores': ctl,
            'meshcp_cores': cp, 'proxy_max_thread': top, 'nic_pkts_per_s': nic, 'nic_rx_mbps': rx, 'nic_tx_mbps': tx,
            'c6_entries': c6, 'other_pods_cores': other, 'other_pods': others,
            'k6_cores': k6, 'k6_in_user_slice': k6_user, 'online_cpus': R.cpus_online(b['online'])}


def perf_start(d, tag, t0, off):
    """PERF2N: perf record on both nodes from PERF_LAG s after the CPU window's planned end, each on its own clock;
    returns (threads, results, tag) for perf_join / perf_script"""
    at = t0 + max(R.B0, R.A1) + PERF_LAG
    rc = {}

    def local():
        R.sh([R.SUDO, 'rm', '-f', f'{d}/perf-{NODE_A}.data', f'{d}/perf-{NODE_A}.data.old'], check=False)
        time.sleep(max(0, at - time.time()))
        r = subprocess.run([R.SUDO, 'perf', 'record', *PERF_REC, '-o', f'{d}/perf-{NODE_A}.data', '--', 'sleep', str(R.B_S)],
                           capture_output=True, text=True)
        rc[NODE_A] = (r.returncode, time.time() - R.B_S - at, r.stderr[-300:])

    def remote():
        out = nb_root(f"rm -f {RPERF}/*.data {RPERF}/*.data.old; "     # an earlier attempt's (a point measured again)
                      f"python3 -c 'import time; time.sleep(max(0, {at + off[NODE_B][0]:.3f} - time.time()))'; "
                      f"t=$(date +%s.%N); perf record {' '.join(PERF_REC)} -o {RPERF}/{tag}.data -- sleep {R.B_S} 2>&1 | tail -3; "
                      f"echo \"rc=${{PIPESTATUS[0]}} start=$t\"")
        rc[NODE_B] = out.strip()[-300:]
    ths = [threading.Thread(target=f, daemon=True) for f in (local, remote)]
    for t in ths:
        t.start()
    return ths, rc, tag


def perf_join(pf):
    if pf:
        for t in pf[0]:
            t.join(timeout=R.B_S + 120)


def perf_script(d, pf):
    """PERF2N: each node's perf.data -> perf-<node>.txt.gz in d (NODE_B's symbolized there, then fetched)"""
    _, rc, tag = pf
    t = time.time()

    def local():
        R.sh(f"{R.SUDO} nice -n 10 perf script -i {d}/perf-{NODE_A}.data {PERF_SCRIPT} 2>/dev/null | gzip -1 > "
             f"{d}/perf-{NODE_A}.txt.gz && {R.SUDO} rm -f {d}/perf-{NODE_A}.data {d}/perf-{NODE_A}.data.old", check=False)

    def remote():
        nb_root(f"cd {RPERF} && nice -n 10 perf script -i {tag}.data {PERF_SCRIPT} 2>/dev/null | gzip -1 > {tag}.txt.gz; "
                f"chown jukebox {tag}.txt.gz; rm -f {tag}.data {tag}.data.old")
        with open(f'{d}/perf-{NODE_B}.txt.gz', 'wb') as f:
            subprocess.run([NB, f'cat {RPERF}/{tag}.txt.gz && rm -f {RPERF}/{tag}.txt.gz'], stdout=f, check=False)
    ths = [threading.Thread(target=f, daemon=True) for f in (local, remote)]
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=600)
    size = {n: (os.path.getsize(f'{d}/perf-{n}.txt.gz') >> 20) if os.path.exists(f'{d}/perf-{n}.txt.gz') else None for n in NODES}
    json.dump({'record': {n: rc.get(n) for n in NODES}, 'mb': size, 'script_s': time.time() - t,
               'b0_s': max(R.B0, R.A1) + PERF_LAG, 'b_s': R.B_S}, open(f'{d}/perf2n.json', 'w'), indent=1)
    R.log(f'  perf script {time.time() - t:.0f} s, ' + ', '.join(f'{n} {size[n]} MB' for n in NODES) +
          f" | record {NODE_A} {rc.get(NODE_A, ('?',))[0]} start {rc.get(NODE_A, (0, 0))[1]:+.2f} s, {NODE_B} {rc.get(NODE_B, '?')[-60:]}")


def measure2(cfg, rate, d, ctrs, off):
    os.makedirs(d, exist_ok=True)
    pf = None
    for attempt in (1, 2):
        outside0 = wait_quiet2(ctrs, off)
        tag = f'{cfg}-{rate}-{int(time.time())}'
        t0 = time.time()
        plan, ps = {}, {}
        for n in NODES:     # the agents first: their two snapshot times do not depend on how fast k6 starts
            plan[n] = [t0 + R.A0 + off[n][0], t0 + R.A1 + off[n][0]]
            args = ['--at', f'{plan[n][0]:.3f}', '--at', f'{plan[n][1]:.3f}', '--dev', NIC[n]]
            if n == LG_NODE:    # the load generator's pids: k6's, or one wrk2 per frontend
                args += ['--pidfile', f'{R.WRK2 if WRK2 else R.K6}/pid-{tag}']
            if R.APP_THREADS:
                args += ['--app-threads']
            ps[n] = agent_start(n, args, ctrs[n])
        if LG_THIRD:        # the load generator's machine: its own CPU and network device over the same window
            ps[LGN] = agent_start(LGN, ['--at', f'{t0 + R.A0 + off[LGN][0]:.3f}', '--at', f'{t0 + R.A1 + off[LGN][0]:.3f}',
                                        *(['--dev', LG_NIC] if LG_NIC else []),
                                        '--pidfile', f'{R.WRK2 if WRK2 else R.K6}/pid-{tag}'], {})
        (R.wrk2_start if WRK2 else k6_start2)(tag, rate, R.WARM_S, R.MEASURE_S, R.PROF_S)
        started = time.time() - t0
        pf = perf_start(d, tag, t0, off) if PERF2N else None
        try:
            res = R.wrk2_wait(tag, d=d) if WRK2 else R.k6_wait(tag)
        except Exception as e:
            perf_join(pf)
            if not (WRK2 and isinstance(e, R.Wrk2Connect)) or attempt == 2:
                raise
            for n in ps:
                agent_end(ps[n], n)
            R.log(f'  {cfg} r{rate}: {e}: again in 5 s')
            time.sleep(5)
            continue
        outs = {n: agent_end(ps[n], n) for n in ps}
        perf_join(pf)
        late = max(abs(s['t'] - t) for n in NODES for s, t in zip(outs[n]['snaps'], plan[n]))
        if started <= K6_START_S and late <= LATE_S:
            break
        R.log(f'  {cfg} r{rate}: the load generator started after {started:.1f} s, a snapshot {late:.2f} s off its time' +
              (': again' if attempt == 1 else ': kept, marked in summary.json'))
    R.k6_csv(tag, d)
    s = write_point(cfg, rate, d, res, outs, ctrs, off, outside0, started, late)
    if pf:
        perf_script(d, pf)
    return s


def write_point(cfg, rate, d, res, outs, ctrs, off, outside0, started, late):
    """One point's files from k6's summary (res) and each node's two snapshots (outs): k6.json, snap-<node>.json,
    summary-<node>.json and summary.json; returns the summary."""
    json.dump(res, open(f'{d}/k6.json', 'w'), indent=1)
    reqs_s = res['reqs']['count'] / R.MEASURE_S if res.get('reqs') else 0   # k6's rate divides by the whole run
    nodes = {}
    for n in NODES:
        a, b = outs[n]['snaps']
        json.dump({'a': a, 'b': b}, open(f'{d}/snap-{n}.json', 'w'))
        s = node_summary(outs[n], ctrs[n])
        s['nic_pkts_per_req'] = s['nic_pkts_per_s'] / reqs_s if s['nic_pkts_per_s'] is not None and reqs_s else None
        nodes[n] = s
        json.dump(dict(s, cfg=cfg, rate=rate, rps=reqs_s, node=n), open(f'{d}/summary-{n}.json', 'w'), indent=1)
    tot = lambda k: sum(nodes[n][k] for n in NODES)
    lg = None
    if LGN in outs:
        a, b = outs[LGN]['snaps']
        json.dump({'a': a, 'b': b}, open(f'{d}/snap-{LGN}.json', 'w'))
        s = node_summary(outs[LGN], {})
        lg = {k: s[k] for k in ('window_s', 'host_busy', 'online_cpus', 'k6_cores', 'nic_pkts_per_s', 'nic_rx_mbps', 'nic_tx_mbps')}
        lg['node'] = outs[LGN].get('node')
    kinds = {}
    for n in NODES:
        for k, v in nodes[n]['proxy_cores_by_kind'].items():
            kinds[f'{k}@{n}'] = v
    summ = {'cfg': cfg, 'layout': LAYOUT, 'rate': rate, 'rps': reqs_s, 'p50_ms': res['dur']['p(50)'],
            'p99_ms': res['dur']['p(99)'] if res.get('dur') else None,
            'fail_rate': res['failed']['rate'] if res.get('failed') else None,
            'dropped': (res.get('dropped') or {}).get('count', 0),
            'host': tot('host'), 'host_busy': tot('host_busy'), 'user_slice': tot('user_slice'),
            'app_cores': tot('app_cores'), 'sidecar_cores': tot('sidecar_cores'), 'proxy_cores_by_kind_node': kinds,
            'outside_before': outside0, 'k6_started_s': started, 'snapshot_late_s': late,
            'clock_offset_s': {n: off[n][0] for n in off}, 'clock_round_trip_s': {n: off[n][1] for n in off},
            'loadgen': lg, 'nodes': nodes}
    json.dump(summ, open(f'{d}/summary.json', 'w'), indent=1)
    per = ' | '.join(f"{n} host {nodes[n]['host']:.2f} app {nodes[n]['app_cores']:.2f} proxy {nodes[n]['sidecar_cores']:.2f}"
                     + (f" k6 {nodes[n]['k6_cores']:.2f}" if nodes[n]['k6_cores'] is not None else '')
                     + (f" C6 {nodes[n]['c6_entries']}" if nodes[n]['c6_entries'] else '') for n in NODES)
    top = max((v for n in NODES for v in nodes[n]['proxy_max_thread'].values()), key=lambda v: v[0], default=None)
    R.log(f"  {cfg} {LAYOUT} r{rate}: {reqs_s:.0f} rps p50 {summ['p50_ms']:.1f} p99 {summ['p99_ms']:.1f} ms fail {summ['fail_rate']:.4f} "
          f"drop {summ['dropped']} | both nodes host {summ['host']:.2f} | {per}"
          + (' | ' + ' '.join(f'{k} {v:.2f}' for k, v in sorted(kinds.items())) if kinds else '')
          + (f' | max thread {top[0]:.2f} ({top[1]})' if top else '')
          + (f" | loadgen {lg['node']}: k6 {lg['k6_cores'] or 0:.2f} busy {lg['host_busy']:.2f}/{lg['online_cpus']} cores"
             + (f", rx {lg['nic_rx_mbps']:.0f} tx {lg['nic_tx_mbps']:.0f} Mbit/s" if lg['nic_rx_mbps'] is not None else '') if lg else ''))
    return summ


def latency1_2n(cfg, d, ctrs, off):
    """run_mi.py latency1 (one request outstanding to frontend-1), from the load generator."""
    os.makedirs(d, exist_ok=True)
    wait_quiet2(ctrs, off)
    if R.WRK2_ALL:              # run_mi.py: one wrk2 connection at LAT1_R req/s
        try:
            return M.latency1_wrk2(cfg, d)
        except R.Wrk2Connect as e:
            R.log(f'  {cfg} latency1: {e}; again in 5 s')
            time.sleep(5)
            return M.latency1_wrk2(cfg, d)
    tag = f'lat1-{cfg}-{int(time.time())}'
    R.j1(f"cd {R.K6}; rm -f out-{tag}.json; nohup taskset -c {LG_CPUS} ./k6 run -q --no-color -e TARGET={R.FRONTENDS[0]} "
         f"-e WARM_S=2 -e MEASURE_S=13 -e OUT={R.K6}/out-{tag}.json {R.K6_SCRIPT1} > k6-{tag}.log 2>&1 < /dev/null & echo $! > {R.K6}/pid-{tag}")
    res = R.k6_wait(tag, timeout=120)
    json.dump(res, open(f'{d}/k6.json', 'w'), indent=1)
    dur = res['dur']
    R.log(f"  {cfg} {LAYOUT} latency1: {res['reqs']['count'] / 13:.0f} req/s  avg {dur['avg']:.2f} p50 {dur['p(50)']:.2f} "
          f"p90 {dur['p(90)']:.2f} p99 {dur['p(99)']:.2f} ms  fail {res['failed']['rate']:.4f}")


def busy_of(s):
    """{node: login sessions + other users' pods (cores)} of a point's summary"""
    return {n: s['nodes'][n]['user_slice'] + s['nodes'][n].get('other_pods_cores', 0) for n in NODES}


def wait_users_quiet(ctrs, off, limit, timeout=300):
    """until both nodes' login sessions plus other users' pods use less than limit cores twice in a row (5 s each)"""
    t, ok, last = time.time(), 0, {}
    while time.time() - t < timeout:
        now = time.time()
        ps = {n: agent_start(n, ['--at', f'{now + 0.5 + off[n][0]:.3f}', '--at', f'{now + 5.5 + off[n][0]:.3f}'], ctrs[n]) for n in NODES}
        last = {}
        for n in NODES:
            o = agent_end(ps[n], n)
            a, b = o['snaps']
            dt = b['t'] - a['t']
            last[n] = ((b['user'].get('usage_usec', 0) - a['user'].get('usage_usec', 0)) / 1e6 / dt +
                       sum((b.get('other', {}).get(k, {}).get('usage_usec', 0) - a.get('other', {}).get(k, {}).get('usage_usec', 0))
                           for k in b.get('other', {})) / 1e6 / dt)
        ok = ok + 1 if all(v < limit for v in last.values()) else 0
        if ok >= 2:
            break
    return last


def main():
    res = sys.argv[1]
    assert LAYOUT in mk2n.LAYOUTS, LAYOUT
    assert M.RATES, 'MI_RATES=rate,rate,... (the loads are given, never searched)'
    plan = [(dep, group, pre, [c for c in cfgs if not M.ONLY or c[0] in M.ONLY]) for dep, group, pre, cfgs in M.fresh(R.PLAN)]
    plan = [x for x in plan if x[3]]
    if DRY:
        if APP == 'dsbp':
            print(f'layout {LAYOUT}: HR_NODES={os.environ["HR_NODES"]!r}, replicas {D.MK.LAYOUT}')
        else:
            print(f'layout {LAYOUT}: ' + ', '.join(f'{n} {sum(1 for p in mk2n.pod_names() if mk2n.node_of(p, LAYOUT) == n)} pods' for n in NODES))
        print(f'{APP}, {R.NPODS} pods; {R.LOADGEN} on {LG_NODE or "a third machine (" + LG + ", device " + (LG_NIC or "-") + ")"} (CPUs {LG_CPUS}); waypoint {R.WAYPOINT_REPLICAS} x {os.environ.get("OB_WAYPOINT_WORKERS", "4")} placed {WP_PLACE}')
        for dep, group, pre, cfgs in plan:
            print(f'{cfgs[0][0]:22s} deployment {dep} ({group}), steps {pre}, latency1 + loads {M.RATES}')
        return
    os.makedirs(res, exist_ok=True)
    R.LOG = f'{res}/run.log'
    R.sh([NB, f'mkdir -p {REMOTE} && cat > {REMOTE}/nodesnap.py'], input=open(AGENT).read())
    if PERF2N:
        R.sh([NB, f'mkdir -p {RPERF}'])
    if LG_THIRD:
        R.sh([LG, f'mkdir -p {REMOTE} && cat > {REMOTE}/nodesnap.py'], input=open(AGENT).read())
    off = {n: clock_offset(n) for n in NODES + ((LGN,) if LG_THIRD else ())}
    R.log('start two nodes', json.dumps({'app': APP, 'pods': R.NPODS, 'loadgen': R.LOADGEN, 'layout': LAYOUT, 'nodes': NODES, 'load_generator_node': LG_NODE, 'lg_cpus': LG_CPUS,
                                         'wp_place': WP_PLACE, 'rates': M.RATES, 'only': sorted(M.ONLY) if M.ONLY else None,
                                         'stop_after_drops': STOP_AFTER_DROPS, 'stop_p50_p99_ms': [M.STOP_P50, M.STOP_P99],
                                         'app_threads': R.APP_THREADS, 'redo_cores': REDO_CORES,
                                         'clock_offset_s': {n: round(off[n][0], 4) for n in off},
                                         'clock_round_trip_s': {n: round(off[n][1], 4) for n in off}}))
    for dep, group, pre, cfgs in plan:
        mesh, cfg = R.mesh_of(group), cfgs[0][0]
        while R.others_running():   # another user's experiment: wait for it before deploying
            R.log('  WAIT another user is running:', R.others_running().splitlines()[0][:100])
            time.sleep(60)
        try:
            R.log(f'== deploy {dep} ({group}, pre {pre}) layout {LAYOUT}')
            WHERE.clear()
            (D.deploy if APP in ('dsb', 'dsbp') else deploy2)(group, mesh)
            R.apply_steps(group, pre)       # APP=dsb: the service pods start here, after the steps
            check_placement()
            where = dict(WHERE)
            if pre:
                time.sleep(15)
            bad = R.smoke()
            if bad:
                raise RuntimeError(f'smoke failed: {bad[:4]}')
            if LG_THIRD:        # again for up to 60 s while a path fails (as run_dsb.py smoke_retry)
                t = time.time()
                while True:
                    bad = lg_smoke()
                    if not bad or time.time() - t > 60:
                        break
                    R.log(f'  smoke from the load generator: {bad[:2]}; again')
                    time.sleep(3)
                if bad:
                    raise RuntimeError(f'smoke from the load generator failed: {bad[:4]}')
            ctrs = containers2()
            check_containers2(ctrs, group, pre)
            R.light_load(30)
            ev, bad = R.evidence(group, pre, cfg)     # the policies are in effect (each mesh's own view)
            os.makedirs(f'{res}/{cfg}', exist_ok=True)
            json.dump({'pre': pre, 'evidence': ev, 'failed': bad}, open(f'{res}/{cfg}/evidence.json', 'w'), indent=1)
            if ev:
                R.log(f'  {cfg} evidence: ' + '; '.join(f'{k}={v}' for k, v in ev.items())[:600])
            if bad:
                raise RuntimeError(f'policy not in effect: {bad}')
            meta = {'cfg': cfg, 'app': APP, 'loadgen': R.LOADGEN, 'deployment': dep, 'group': group, 'pre': pre, 'mesh': mesh, 'layout': LAYOUT,
                    'nodes': NODES, 'load_generator_node': LG_NODE, 'lg_cpus': LG_CPUS, 'nic': NIC,
                    'wp_place': WP_PLACE if where else None,
                    'waypoint': f"{R.WAYPOINT_REPLICAS}x{os.environ.get('OB_WAYPOINT_WORKERS', '4')}" if where else None}
            latency1_2n(cfg, f'{res}/{cfg}/latency1', ctrs, off)
            json.dump(meta, open(f'{res}/{cfg}/latency1/meta.json', 'w'), indent=1)
            drops, hit50, hit99 = 0, False, False
            for rate in M.RATES:
                d = f'{res}/{cfg}/rep1/r{rate}'
                os.makedirs(d, exist_ok=True)
                ctrs = containers2()        # a container its probe restarted has a new cgroup
                r0 = M.restarts()
                json.dump(dict(meta, containers=ctrs, waypoints=waypoints() if where else {}), open(f'{d}/meta.json', 'w'), indent=1)
                s = measure2(cfg, rate, d, ctrs, off)
                for k in range(1, REDO_MAX + 1) if REDO_CORES is not None else ():
                    busy = busy_of(s)
                    if max(busy.values()) < REDO_CORES:
                        break
                    top = {n: max(s['nodes'][n].get('other_pods', {}).items(), key=lambda x: x[1], default=('-', 0)) for n in NODES}
                    R.log(f'  {cfg} r{rate}: other processes in the CPU window: ' +
                          ', '.join(f"{n} {busy[n]:.2f} cores (login {s['nodes'][n]['user_slice']:.2f}, largest pod {top[n][0]} {top[n][1]:.2f})"
                                    for n in NODES) + f': measured again ({k}/{REDO_MAX}) once they are quiet')
                    os.rename(d, f'{d}.busy{k}')
                    q = wait_users_quiet(ctrs, off, REDO_CORES)
                    R.log(f'  {cfg} r{rate}: now ' + ', '.join(f'{n} {v:.2f}' for n, v in q.items()) + ' cores')
                    os.makedirs(d)
                    ctrs = containers2()
                    json.dump(dict(meta, containers=ctrs, waypoints=waypoints() if where else {}, redo=k), open(f'{d}/meta.json', 'w'), indent=1)
                    s = measure2(cfg, rate, d, ctrs, off)
                if REDO_CORES is not None and max(busy_of(s).values()) >= REDO_CORES:
                    with open(f'{res}/busy-points.txt', 'a') as f:
                        f.write(f"{cfg} {rate} {json.dumps(busy_of(s))}\n")
                    R.log(f'  {cfg} r{rate}: still busy {busy_of(s)}: listed in busy-points.txt')
                r1 = M.restarts()
                json.dump({'before': r0, 'after': r1}, open(f'{d}/restarts.json', 'w'), indent=1)
                if r1 != r0:
                    R.log(f'  {cfg} r{rate}: containers restarted during the point:',
                          json.dumps({k: v - r0.get(k, 0) for k, v in r1.items() if v != r0.get(k, 0)}))
                drops = drops + 1 if s['dropped'] or s['fail_rate'] else 0
                if STOP_AFTER_DROPS and drops >= STOP_AFTER_DROPS:
                    R.log(f'  {cfg}: {drops} loads in a row dropped or failed requests, the higher loads are not run')
                    break
                if M.STOP_P50 is not None and M.STOP_P99 is not None:       # run_mi.py's load-curve end
                    hit50 |= s['p50_ms'] >= M.STOP_P50
                    hit99 |= (s['p99_ms'] or 0) >= M.STOP_P99
                    low = M.STOP_LOW is not None and hit99 and s['rps'] * (1 - (s.get('fail_rate') or 0)) < M.STOP_LOW * rate
                    if (s.get('fail_rate') or 0) >= 0.05 or (hit50 and hit99) or low:
                        R.log(f'  {cfg}: load curve stops at {rate} req/s (p50 {s["p50_ms"]:.0f} ms, p99 {s["p99_ms"] or 0:.0f} ms, '
                              f'failed {100 * (s.get("fail_rate") or 0):.1f}%)')
                        break
        except Exception as e:
            R.log(f'!! {dep}: {e}')
    R.kubectl('delete', 'ns', R.NS, '--ignore-not-found', '--wait=false', check=False)
    R.log('done')


if __name__ == '__main__':
    main()
