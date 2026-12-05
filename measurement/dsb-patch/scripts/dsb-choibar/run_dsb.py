#!/usr/bin/env python3
"""run_dsb.py RESULTS_DIR: ../overhead/run_mi.py on DeathStarBench hotelReservation as the choibar fork deploys it
(mk.py here: the fork's helm chart, build.sh's image of the fork).

The procedure, the measured windows, the configurations (run.py PLAN: N0-nosidecar, L2-l7, I2all-all, ...) and
the policy checks are run_mi.py's and run.py's; MI_RATES, MI_CFGS, MI_FRESH, NO_PROFILE, OB_WAYPOINT_REPLICAS
and HELPERS mean what they mean there. LOADGEN=wrk2 and WRK2_ALL=1: every load (points, warm-ups, latency1) is
DeathStarBench's wrk2 with its mixed-workload_type_1.lua, unchanged, sent to the frontend Service. Only what depends
on the application is set here:
  - the namespace, the frontend Service (FRONTENDS: the same URL once per wrk2 process), the smoke paths, the backend
    the policy checks read back (profile-hotelres, 8081, profile.Profile) and its pod (POD_OF);
  - the deployment, which runs in phases:
      1. Services, ConfigMaps, consul, jaeger, memcached and MongoDB; wait until each MongoDB and consul answer;
      2. the eight Go services (the fork's seeding is idempotent, so every replica starts at once); wait until every
         replica is registered in consul under its Service DNS name (the fork's patch 4).
    Every policy step of the configuration is in place before phase 2 (an ambient waypoint first). The services
    open their gRPC, MongoDB and memcached connections at start and keep them: a connection opened earlier would
    stay off a waypoint, and a proxy that reloads its listeners for a later policy closes the open TCP connections,
    on which the services' memcached clients exit (log.Panic on any memcached error, upstream).
  - after a deployment: the frontend Service answers, searches return hotels, and jet1 (wrk2) reaches it."""
import json, os, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), 'overhead'))
sys.path.insert(0, HERE)        # this directory's mk.py, not ../overhead's
import run as R
import run_mi as M
import mk as MK

R.NS, R.HERE = MK.NS, HERE
R.FRONTENDS, R.NPODS = MK.FRONTENDS, MK.NPODS
SEARCH = '/hotels?inDate=2015-04-09&outDate=2015-04-10&lat=38.0235&lon=-122.095'
R.SMOKE_PATHS = (SEARCH, '/recommendations?require=rate&lat=38.0235&lon=-122.095')
R.L5D_SKIP_SVC = ('frontend', 'memcached', 'mongodb', 'jaeger', 'consul')
R.PROBE, R.PROBE_PORT, R.PROBE_SVC = MK.svc('profile'), 8081, 'profile.Profile'
R.PLAN = [p for p in R.PLAN if p[1] in MK.GROUPS]
if R.LOADGEN == 'wrk2':     # wrk2 records latency only after its calibration: the CPU window (7.5 s, as k6's) follows it
    R.A0 = R.wrk2_cal_s(max(M.RATES or [10000])) + 0.5
    R.A1 = R.A0 + 7.5
OB_APPLY = R.apply_steps
PENDING = {}        # the group whose service pods are not started yet (between deploy and its first apply_steps)
FIRST = ('amb-waypoint',)     # applied before the other steps (they may attach to the waypoint)
PROXIES = ('linkerd-proxy', 'istio-proxy')


def pods(selector):
    return json.loads(R.kubectl('-n', R.NS, 'get', 'pods', '-l', selector, '-o', 'json'))['items']


def pod_of(name):
    """the pod evidence() reads for a pod name of the old layout: frontend-1 -> a frontend pod, <service>-hotelres (the
    probe Service) -> one of its pods"""
    app = MK.svc('frontend') if name == 'frontend-1' else name
    ps = sorted(p['metadata']['name'] for p in pods(f'app={app}') if p['status'].get('phase') == 'Running')
    assert ps, f'no running pod of {app}'
    return ps[0]


R.POD_OF = pod_of
_SMOKE = R.smoke


def smoke_retry():
    """run.py's smoke, again for up to 60 s while a path fails (right after a start a replica can still refuse)"""
    t = time.time()
    while True:
        bad = _SMOKE()
        if not bad or time.time() - t > 60:
            return bad
        time.sleep(2)


R.smoke = smoke_retry


def app_container(p):
    return next(c['name'] for c in p['spec']['containers'] if c['name'] not in PROXIES)


def wait_ready(selector, timeout=420):
    """Every pod of the selector Ready; a container in CrashLoopBackOff stops the wait with the end of its log."""
    t = time.time()
    while time.time() - t < timeout:
        ps = pods(selector)
        for p in ps:
            for c in p['status'].get('containerStatuses', []):
                if c.get('state', {}).get('waiting', {}).get('reason') == 'CrashLoopBackOff':
                    name = p['metadata']['name']
                    raise RuntimeError(f"{name}/{c['name']} crash-looping: " +
                                       R.kubectl('-n', R.NS, 'logs', name, '-c', c['name'], '--previous', '--tail=5', check=False)[-600:])
        if ps and all(any(c['type'] == 'Ready' and c['status'] == 'True' for c in p['status'].get('conditions', [])) for p in ps):
            return ps
        time.sleep(2)
    raise RuntimeError(f'pods {selector} not ready in {timeout} s')


def until(what, ok, timeout=180):
    t = time.time()
    while time.time() - t < timeout:
        if ok():
            return
        time.sleep(1)
    raise RuntimeError(f'{what}: not after {timeout} s')


def exec_in(p, *cmd):
    return R.kubectl('-n', R.NS, 'exec', p['metadata']['name'], '-c', app_container(p), '--', *cmd, check=False)


def consul_pod():
    return pods(f"app={MK.svc('consul')}")[0]


def registered(kind):
    """consul's entries of srv-<kind>: their addresses"""
    out = exec_in(consul_pod(), 'wget', '-qO-', f'http://127.0.0.1:8500/v1/catalog/service/srv-{kind}')
    try:
        return [f"{e['ServiceAddress']}:{e['ServicePort']}" for e in json.loads(out)]
    except ValueError:
        return []


def apply_tier(group, tier):
    R.kubectl('apply', '-f', '-', inp=R.sh([sys.executable, f'{HERE}/mk.py', group], env=dict(os.environ, HR_TIER=tier)))


def deploy(group, mesh):
    """Phase 1; the service pods start in the first apply_steps after it (start_services)."""
    R.kubectl('delete', 'ns', R.NS, '--ignore-not-found', '--wait=true', '--timeout=180s', check=False)
    R.kubectl('create', 'ns', R.NS)
    if mesh == 'istio':
        R.kubectl('label', 'ns', R.NS, 'istio-injection=enabled')
    elif mesh == 'ambient':
        R.kubectl('label', 'ns', R.NS, 'istio.io/dataplane-mode=ambient')
    apply_tier(group, 'infra')
    for p in wait_ready('hrtier=db'):
        name = p['metadata']['name']
        if name.startswith('mongodb-'):
            until(f'{name} answers', lambda: exec_in(p, 'mongo', '--quiet', '--eval', 'db.adminCommand("ping").ok').strip().endswith('1'))
        elif name.startswith('consul-'):
            until(f'{name} has a leader', lambda: exec_in(p, 'consul', 'operator', 'raft', 'list-peers').count('leader') >= 1)
    PENDING.update(group=group, mesh=mesh)


def start_services(group, mesh):
    apply_tier(group, 'app')
    ps = wait_ready('hr=1')
    assert len(ps) == R.NPODS, f'{len(ps)} pods'
    want = {'l5d': 'linkerd-proxy', 'istio': 'istio-proxy'}.get(mesh)
    for p in ps:
        names = [c['name'] for c in p['spec'].get('initContainers', []) + p['spec']['containers']]
        if want:
            assert want in names, f"{p['metadata']['name']} has no {want}: {names}"
        else:
            assert not set(PROXIES) & set(names), names
    if mesh == 'ambient':       # istio-cni redirected every pod to ztunnel (it annotates them)
        off = [p['metadata']['name'] for p in ps
               if p['metadata'].get('annotations', {}).get('ambient.istio.io/redirection') != 'enabled']
        assert not off, f'not redirected to ztunnel: {off}'
    if mesh == 'cilium':        # every pod is a Cilium endpoint (the chained plugin ran; the agent writes the
        # CiliumEndpoint objects shortly after the pods turn Ready)
        until(f'{R.NPODS} cilium endpoints', lambda: len(json.loads(R.kubectl(
            '-n', R.NS, 'get', 'ciliumendpoints', '-o', 'json'))['items']) == R.NPODS, timeout=120)
    # every replica registered, all under the Service's DNS name (a restarted replica registers again: >=)
    for k in MK.KINDS:
        addr = f'{MK.svc(k)}.{MK.NS}.svc.cluster.local:{MK.KINDS[k][0]}'
        until(f'srv-{k} registered {MK.LAYOUT[k]}x as {addr}',
              lambda: (lambda a: len(a) >= MK.LAYOUT[k] and set(a) == {addr})(registered(k)))
    raise_nofile()
    serving()
    l7_check(group, mesh)
    imgs = sorted({f"{c['name']}={c['imageID']}" for p in pods('hr=1') for c in p['status'].get('containerStatuses', [])})
    R.log('  images:', ' '.join(imgs))
    restarted = {f"{p['metadata']['name']}/{c['name']}": c['restartCount'] for p in pods('hr=1')
                 for c in p['status'].get('containerStatuses', []) if c.get('restartCount')}
    if restarted:
        R.log('  containers restarted while the services started:', json.dumps(restarted))


def l7_check(group, mesh):
    """The gRPC hops are what the group says (after serving()'s requests): Linkerd's outbound policy for the probe
    Service is Http2 (L4 group: Opaque); an Istio sidecar's calls went to the probe Service's cluster, not passed
    through (the fork's calls carry the consul name as :authority unless HR_AUTHORITY_* is set)."""
    if mesh == 'l5d':
        out = json.loads(R.sh([R.LINKERD, 'diagnostics', 'policy', '-n', R.NS, f'svc/{R.PROBE}', str(R.PROBE_PORT), '-o', 'json']))
        kind = list(out['protocol']['Kind'])[0]
        want = 'Opaque' if group == 'l5d-opaque' else 'Http2'
        R.log(f'  l5d outbound protocol of {R.PROBE}: {kind}')
        assert kind == want, f'Linkerd treats {R.PROBE}:{R.PROBE_PORT} as {kind}, not {want}'
    if mesh == 'istio' and group != 'istio-l4':
        # Envoy's admin /clusters: requests per upstream host of each cluster (Istio keeps per-cluster stats off), summed
        # over every frontend sidecar (serving()'s few searches go through the frontend Service: with several frontend
        # replicas one pod may get none of them)
        fes = sorted(p['metadata']['name'] for p in pods(f"app={MK.svc('frontend')}") if p['status'].get('phase') == 'Running')
        cl = '\n'.join(R.kubectl('-n', R.NS, 'exec', fe, '-c', 'istio-proxy', '--', 'pilot-agent', 'request', 'GET', 'clusters')
                       for fe in fes)
        n = lambda pre: sum(int(l.rsplit('::', 1)[1]) for l in cl.splitlines() if l.startswith(pre) and '::rq_total::' in l)
        svc_n = n(f'outbound|8082||{MK.svc("search")}.{R.NS}.svc.cluster.local::')
        pt = n('PassthroughCluster::')
        R.log(f'  istio frontend sidecars ({len(fes)}): {svc_n} requests to the search Service cluster, {pt} passed through')
        assert svc_n > 0 and pt == 0, f'frontend sidecar: search cluster {svc_n}, PassthroughCluster {pt}'


def raise_nofile():
    """Every process of the measured containers (the application, the sidecars and the mesh's node proxies) gets its
    open-file soft limit raised to the hard limit (prlimit). containerd 2.x starts containers at soft 1,024 / hard
    524,288; the Go services raise their own soft limit at start, the Linkerd proxy does not and refused connections at
    1,024 open files under load ("Too many open files", 2026-11-12), which made the services exit."""
    sudo = f"{os.environ['HELPERS']}/sudo2"
    n, lim = 0, {}
    for c in R.containers().values():
        try:
            pids = open(f"{c['cgroup']}/cgroup.procs").read().split()
        except OSError:
            continue
        for pid in pids:
            R.sh([sudo, 'prlimit', '--pid', pid, '--nofile=524288:524288'], check=False)
            n += 1
            l = R.sh([sudo, 'grep', 'Max open files', f'/proc/{pid}/limits'], check=False).split()
            k = c['kind'] or c['role']
            lim.setdefault(k, set()).add(l[3] if len(l) > 3 else '?')
    R.log(f'  open-file limit raised to 524288 for {n} processes; soft limits now ' +
          ', '.join(f'{k} {sorted(v)}' for k, v in sorted(lim.items())))


def serving():
    """The frontend Service answers; searches return hotels; jet1 (wrk2) reaches it."""
    t = time.time()
    while True:
        bad = R.smoke()
        if not bad:
            break
        if time.time() - t > 180:
            raise RuntimeError(f'frontend not serving: {bad[:3]}')
        time.sleep(2)
    # a replica registers in consul before it listens: right after the start a call can still be refused (k8 layout,
    # 2026-11-12: geo); every search must return hotels within 60 s
    for i in range(2 * max(MK.LAYOUT.values())):
        t = time.time()
        while True:
            body = R.sh(['curl', '-s', '--max-time', '20', R.FRONTENDS[0] + SEARCH], check=False)
            if '"features":[{' in body.replace(' ', ''):
                break
            assert time.time() - t < 60, f'search {i} returned no hotel for 60 s: {body[:200]}'
            time.sleep(1)
    code = R.j1(f"curl -s -o /dev/null -w '%{{http_code}}' --max-time 10 '{R.FRONTENDS[0]}{SEARCH}'", check=False).strip()
    assert code.endswith('200'), f'jet1 cannot reach {R.FRONTENDS[0]}: {code!r}'


def apply_steps(group, steps):
    steps = list(steps)
    if PENDING.get('group') == group:
        mesh = PENDING.pop('mesh')
        del PENDING['group']
        OB_APPLY(group, [s for s in steps if s in FIRST] + [s for s in steps if s not in FIRST])
        start_services(group, mesh)
        return
    OB_APPLY(group, steps)


R.deploy, R.apply_steps = deploy, apply_steps

if __name__ == '__main__':
    M.main()
