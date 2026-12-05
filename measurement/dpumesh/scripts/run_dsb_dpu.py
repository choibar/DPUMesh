#!/usr/bin/env python3
"""run_dsb_dpu.py RESULTS_DIR: run_dsb.py (run_mi.py's procedure on DeathStarBench hotelReservation, wrk2) for the
configurations whose gRPC calls one node proxy on jet2's DPU serves (DPUMesh measurement/strawman_tcp, 2026-11-18):
  S2-l7   group strawman: the services' pods unchanged (no sidecar); jet2 routes their connections to the backend
          Services' ClusterIPs over its BlueField PF1 netdev to the DPU (../dpumesh/dpu-jet2-strawman/host-net.sh, one
          rule per ClusterIP), the DPU redirects them in the PF1 SF's namespace to the proxy's TCP entrance (net.sh);
          STRAWMAN_OB, STRAWMAN_PROXY_ENV, STRAWMAN_IRQ_CPUS as ../overhead/run_dpucp.py
  D2-l7   group dpumesh: the services built by build_dpumesh.sh over DMA to the DPU proxy (DPU_OB's ob-bench-cp,
          DPU_PROXY_ENV, START_ENV, IRQ_CPUS as run_dpucp.py); ../dpumesh/dpu-jet2-cp/cp-setup.sh up before
Both proxies run on the cluster's Linkerd control plane (CP=l5d), asked as hotel's consul pod (mk.py DPU_GROUPS). MI_CFGS
picks the configurations (default both). Each proxy starts after phase 1 (the Services exist, consul runs) and before
the services start, and stops before the next deployment and at the end. The DPU's /proc/stat and the proxy's CPU are
sampled on the DPU every second; each point's summary.json gets them over its CPU window (snap.json a/b, the clocks
compared at the start): dpu_busy (cores of 16), dpu_cpu (per CPU), dpu_proxy (the proxy process's cores)."""
import json, os, re, shlex, subprocess, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import run_dsb as DSB            # noqa: E402 (sets run.py up for DSB; its own sys.path for ../overhead)
R, M, MK = DSB.R, DSB.M, DSB.MK
import run_dpumesh as D          # noqa: E402 (dpu, dpu_sudo)

MB = os.path.dirname(HERE)
HOST_NET = f'{MB}/dpumesh/dpu-jet2-strawman/host-net.sh'
STRAWMAN_OB = os.environ.get('STRAWMAN_OB', '~/DPUMesh-bench/ob-bench-strawman')
STRAWMAN_PORT = os.environ.get('STRAWMAN_PORT', 'enp3s0f1s0')
STRAWMAN_PROXY_ENV = os.environ.get('STRAWMAN_PROXY_ENV', 'W=15 DMESH_TCP_STEAL=1 DMESH_FLOW_STATS=0')
STRAWMAN_IRQ_CPUS = os.environ.get('STRAWMAN_IRQ_CPUS', 'each:0,4,8,12')
DPU_OB = os.environ.get('DPU_OB', '~/DPUMesh-ec/ob-bench-cp')
DPU_PROXY_ENV = os.environ.get('DPU_PROXY_ENV', 'W=15 DMESH_DPA_MUX=64 DMESH_BUSY_POLL=0')
START_ENV = os.environ.get('START_ENV', 'SHARD_BASE=1 MAIN_CPUS=0 MOCK_CPUS=0')
IRQ_CPUS = os.environ.get('IRQ_CPUS', '0')
SAMPLES = '/tmp/dsb-dpu-samples.txt'          # on the DPU
SAMPLER = '/tmp/dsb-dpu-sampler.sh'
R.PLAN = [p for p in [('strawman', 'strawman', [], [('S2-l7', [])]), ('dpumesh', 'dpumesh', [], [('D2-l7', [])])]]
STATE = {'group': None, 'tag': None, 'svcs': None}
OFFSET = [0.0]                # DPU clock - jet2 clock (s)
RES = [None]


def kubectl_json(*a):
    return json.loads(R.kubectl(*a, '-o', 'json'))


def cp_addrs():
    """the control plane as the strawman's proxy reaches it over PF1 (run_dpucp.py strawman_cp)"""
    ip = lambda ns, svc: R.kubectl('-n', ns, 'get', 'svc', svc, '-o', 'jsonpath={.spec.clusterIP}').strip()
    pol = R.kubectl('-n', 'linkerd', 'get', 'pod', '-l', 'linkerd.io/control-plane-component=destination',
                    '-o', 'jsonpath={.items[0].status.podIP}').strip()
    return {'CP_ID_ADDR': f"{ip('linkerd', 'linkerd-identity')}:8080", 'CP_DST_ADDR': f"{ip('linkerd', 'linkerd-dst')}:8086",
            'CP_POL_ADDR': f'{pol}:8090'}


def consul_pod():
    ps = [p['metadata']['name'] for p in kubectl_json('-n', MK.NS, 'get', 'pods', '-l', f"app={MK.svc('consul')}")['items']
          if p['status'].get('phase') == 'Running']
    assert ps, 'no running consul pod'
    return ps[0]


def dpu_up(group):
    """the DPU proxy (and the strawman's capture) for the group, before its services start"""
    tag = f"{'S2' if group == 'strawman' else 'D2'}-{int(time.time())}"
    cpod = consul_pod()
    wl = json.dumps({'ns': MK.NS, 'pod': cpod}, separators=(',', ':'))
    ctx = json.dumps({'ns': MK.NS, 'nodeName': 'jet2', 'pod': cpod}, separators=(',', ':'))
    svcs = {k: R.kubectl('-n', MK.NS, 'get', 'svc', MK.svc(k), '-o', 'jsonpath={.spec.clusterIP}').strip() for k in MK.KINDS}
    lines = ''.join(f'{ip} {wl}\n' for ip in svcs.values())
    res_dir = f'{RES[0]}/{"S2-l7" if group == "strawman" else "D2-l7"}'
    os.makedirs(res_dir, exist_ok=True)
    open(f'{res_dir}/backend-services.txt', 'w').write(''.join(f'{ip} {k}\n' for k, ip in svcs.items()))
    common = f"CP_POLICY_WORKLOAD={shlex.quote(wl)} CP_DESTINATION_CONTEXT={shlex.quote(ctx)} {START_ENV}"
    STATE.update(group=group, tag=tag, svcs=svcs)
    if group == 'strawman':
        nets = ' '.join(f'{ip}/32' for ip in svcs.values())
        f = f'{res_dir}/host-services.txt'
        open(f, 'w').write(lines)
        R.log('  host net:', R.sh([R.SUDO, 'env', f'SVC_NET={nets}', 'bash', HOST_NET, 'up', f]).replace('\n', ';')[:500])
        R.log('  dpu net:', D.dpu_sudo(f'env PORT={STRAWMAN_PORT} SVC_NET={shlex.quote(nets)} bash {STRAWMAN_OB}/net.sh up').replace('\n', ';')[:500])
        R.log('  dpu irq:', D.dpu_sudo(f'env PORT={STRAWMAN_PORT} bash {STRAWMAN_OB}/net.sh irq pin {STRAWMAN_IRQ_CPUS}'))
        subprocess.run(['ssh', '-o', 'BatchMode=yes', D.DPU, f'mkdir -p {STRAWMAN_OB}/run && cat > {STRAWMAN_OB}/run/inbound-workloads.txt'],
                       input=lines, text=True, check=True)
        cp = ' '.join(f'{k}={v}' for k, v in cp_addrs().items())
        ident = f'default.{MK.NS}.serviceaccount.identity.linkerd.cluster.local'
        started = D.dpu(f'cd {STRAWMAN_OB} && CP=l5d {cp} DMESH_TCP_WORKLOAD={ident} {common} {STRAWMAN_PROXY_ENV} ./start.sh proxy {tag}',
                        sudo_pw=True)
        R.log('  dpu proxy:', started)
        w = int(re.search(r'\bW=(\d+)', STRAWMAN_PROXY_ENV).group(1))
        m = re.search(r'(\d+) shards pinned .* listening (\d+), admin (\S+)', started)
        if not m or int(m.group(1)) < w or int(m.group(2)) < 1 or m.group(3) != 'ready':
            raise RuntimeError(f'the strawman proxy is not serving: {started[-200:]}')
    else:
        D.dpu_sudo(f'env CPUS={IRQ_CPUS} bash {DPU_OB}/irq.sh pin')
        subprocess.run(['ssh', '-o', 'BatchMode=yes', D.DPU, f'mkdir -p {DPU_OB}/run && cat > {DPU_OB}/run/inbound-workloads.txt'],
                       input=lines, text=True, check=True)
        started = D.dpu(f'cd {DPU_OB} && CP=l5d {common} {DPU_PROXY_ENV} ./start.sh proxy {tag}', sudo_pw=True)
        R.log('  dpu proxy:', started)
        w = int(re.search(r'\bW=(\d+)', DPU_PROXY_ENV).group(1))
        m = re.search(r'(\d+) DPA pools and (\d+) mux workers', started)
        if not m or int(m.group(1)) < w or int(m.group(2)) < w:
            raise RuntimeError(f'DPU proxy has fewer DPA pools or mux workers than W={w}: {started[-200:]}')


def counters():
    host = R.sh([R.SUDO, 'bash', HOST_NET, 'status'], check=False)
    dpu = D.dpu_sudo(f'env PORT={STRAWMAN_PORT} bash {STRAWMAN_OB}/net.sh status', check=False)
    rules = lambda text, target: [int(f[0]) for f in map(str.split, text.splitlines()) if len(f) > 2 and f[0].isdigit() and f[2] == target]
    cap = rules(host.split('== nat STRAWMAN-PRE', 1)[-1].split('== nat STRAWMAN-POST', 1)[0], 'ACCEPT')
    return {'host_capture_rules': len(cap), 'host_capture_rules_hit': sum(1 for x in cap if x), 'host_captured_conns': sum(cap),
            'dpu_redirected_conns': sum(rules(dpu, 'REDIRECT')), 'host': host, 'dpu': dpu}


def dpu_down():
    group, tag = STATE['group'], STATE['tag']
    if not group:
        return
    res_dir = f'{RES[0]}/{"S2-l7" if group == "strawman" else "D2-l7"}'
    if group == 'strawman':
        try:
            c = counters()
            json.dump(c, open(f'{res_dir}/redirect.json', 'w'), indent=1)
            R.log(f"  strawman redirect: jet2 captured {c['host_captured_conns']} connections ({c['host_capture_rules_hit']} of "
                  f"{c['host_capture_rules']} ClusterIPs), the DPU redirected {c['dpu_redirected_conns']}")
        except Exception as e:
            R.log('  strawman counters:', e)
        stop_env = ' '.join(f'{k}=-' for k in ('CP_ID_ADDR', 'CP_DST_ADDR', 'CP_POL_ADDR'))
        R.log('  dpu stop:', D.dpu(f'cd {STRAWMAN_OB} && CP=l5d {stop_env} ./start.sh stop', sudo_pw=True, check=False))
        R.log('  dpu irq restore:', D.dpu_sudo(f'env PORT={STRAWMAN_PORT} bash {STRAWMAN_OB}/net.sh irq restore', check=False))
        R.log('  dpu net down:', D.dpu_sudo(f'env PORT={STRAWMAN_PORT} bash {STRAWMAN_OB}/net.sh down', check=False))
        R.log('  host net down:', R.sh([R.SUDO, 'bash', HOST_NET, 'down'], check=False))
        ob = STRAWMAN_OB
    else:
        R.log('  dpu stop:', D.dpu(f'cd {DPU_OB} && CP=l5d ./start.sh stop', sudo_pw=True, check=False))
        R.log('  dpu irq restore:', D.dpu_sudo(f'bash {DPU_OB}/irq.sh restore', check=False))
        ob = DPU_OB
    subprocess.run(['scp', '-q', f'{D.DPU}:{ob.removeprefix("~/")}/run/proxy-{tag}.log', f'{res_dir}/proxy-{tag}.log'], check=False)
    STATE.update(group=None, tag=None)


def sampler_start():
    pidfiles = f'{STRAWMAN_OB}/run/proxy.pid {DPU_OB}/run/proxy.pid'
    script = f'''#!/bin/bash
# DSB DPU sampler (run_dsb_dpu.py): every second the time, the proxy's utime stime (ticks) and /proc/stat's cpu lines
while :; do
    t=$(date +%s.%N); p=
    for f in {pidfiles}; do pid=$(cat $f 2>/dev/null); [ -n "$pid" ] && [ -d /proc/$pid ] && p=$(awk '{{print $14, $15}}' /proc/$pid/stat) && break; done
    echo "$t|$p|$(grep '^cpu' /proc/stat | paste -sd'|')"
    sleep 1
done >> {SAMPLES}
'''
    subprocess.run(['ssh', '-o', 'BatchMode=yes', D.DPU, f'cat > {SAMPLER} && chmod +x {SAMPLER} && rm -f {SAMPLES} && '
                    f'(nohup {SAMPLER} > /dev/null 2>&1 < /dev/null & echo $! > {SAMPLER}.pid)'], input=script, text=True, check=True)
    # the clock offset: DPU time minus the midpoint of the round trip
    best = None
    for _ in range(5):
        t0 = time.time()
        out = D.dpu('date +%s.%N')
        t1 = time.time()
        if best is None or t1 - t0 < best[0]:
            best = (t1 - t0, float(out) - (t0 + t1) / 2)
    OFFSET[0] = best[1]
    R.log(f'  dpu sampler started; DPU clock - jet2 clock = {OFFSET[0] * 1000:.1f} ms (round trip {best[0] * 1000:.1f} ms)')


def sampler_stop():
    D.dpu(f'kill $(cat {SAMPLER}.pid) 2>/dev/null; cp {SAMPLES} /tmp/dsb-dpu-samples-saved.txt', check=False)
    subprocess.run(['scp', '-q', f'{D.DPU}:{SAMPLES}', f'{RES[0]}/dpu-samples.txt'], check=False)


def dpu_window(t_a, t_b):
    """DPU busy cores, per CPU, and the proxy's cores between jet2 times t_a and t_b"""
    out = D.dpu(f'tail -n 400 {SAMPLES}')
    rows = []
    for l in out.splitlines():
        f = l.split('|')
        if len(f) < 3:
            continue
        cpus = [list(map(int, x.split()[1:])) for x in f[2:]]
        rows.append((float(f[0]) - OFFSET[0], tuple(map(int, f[1].split())) if f[1].strip() else None, cpus))
    a = min(rows, key=lambda r: abs(r[0] - t_a))
    b = min(rows, key=lambda r: abs(r[0] - t_b))
    if b[0] - a[0] < 1:
        return None

    def busy(x, y):
        tot = sum(y) - sum(x)
        idle = (y[3] + y[4]) - (x[3] + x[4])
        return (tot - idle) / tot if tot else 0.0
    per = [busy(x, y) for x, y in zip(a[2][1:], b[2][1:])]
    out = {'dpu_busy': busy(a[2][0], b[2][0]) * len(per), 'dpu_cpu': per, 'dpu_window_s': b[0] - a[0]}
    if a[1] and b[1]:
        out['dpu_proxy'] = (sum(b[1]) - sum(a[1])) / 100 / (b[0] - a[0])
    return out


_START_SERVICES = DSB.start_services


def start_services(group, mesh):
    if group in MK.DPU_GROUPS:
        dpu_up(group)
    _START_SERVICES(group, mesh)


_DEPLOY = R.deploy


def deploy(group, mesh):
    dpu_down()
    _DEPLOY(group, mesh)


_MEASURE = R.measure


def measure(cfg, rate, d, ctrs):
    out = _MEASURE(cfg, rate, d, ctrs)
    try:
        sn = json.load(open(f'{d}/snap.json'))
        w = dpu_window(sn['a']['t'], sn['b']['t'])
        if w:
            s = json.load(open(f'{d}/summary.json'))
            s.update(w)
            json.dump(s, open(f'{d}/summary.json', 'w'), indent=1)
            R.log(f"  {cfg} r{rate}: dpu {w['dpu_busy']:.2f} cores (proxy {w.get('dpu_proxy', 0):.2f}, busiest CPU {max(w['dpu_cpu']):.2f})")
    except Exception as e:
        R.log(f'  {cfg} r{rate}: dpu window: {e}')
    return out


DSB.start_services = start_services
R.deploy = deploy
R.measure = measure

if __name__ == '__main__':
    RES[0] = sys.argv[1]
    os.makedirs(RES[0], exist_ok=True)
    R.LOG = f'{RES[0]}/run.log'
    sampler_start()
    try:
        M.main()
    finally:
        try:
            dpu_down()
        finally:
            sampler_stop()
