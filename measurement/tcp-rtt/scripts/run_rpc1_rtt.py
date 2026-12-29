#!/usr/bin/env python3
"""run_rpc1.py RESULTS_DIR CFG: one DPU worker, Go gRPC unary echo, open loop (DPUMesh measurement/microbench, 2026-11-19).

The application is DPUMesh's rpc-size (grpc-go, integrations/grpc/go/cmd/rpc-size): the server answers /dmesh.Echo/Ping
with the request's bytes (raw codec, no protobuf); the client opens RPC1_CONNS connections and, per point, runs the
open-loop rate phase (one call every 1/R s spread over the connections, latency from each call's scheduled start;
RPC1_WARM s unmeasured, RPC1_DUR s measured) with RPC1_SIZE-byte requests and responses. One server pod behind one
Service (ClusterIP 10.99.7.1:9000) and one client pod on jet2; every point is a new client process.

The DPU proxy of each step runs on ONE DPU core (RPC1_WORKER_CPU, CPU 1), with every interrupt of the path on that CPU:
  N0     no mesh (no DPU)
  L1-l7  stock Linkerd, LINKERD2_PROXY_CORES=1, the whole process on CPU 1 (PROXY_CPUS=1), the SF's interrupts on CPU 1
  S2-l7  DPUMesh's node proxy with the TCP entrance, W=1 (worker on CPU 1, the main runtime on CPU 0), SF interrupts on CPU 1
  D3-l7  DPUMesh over DMA, W=1 (worker on CPU 1, main runtime on CPU 0), the DOCA device's interrupts on CPU 1; the client
         and server use DPUMesh's Go adapter (DPUMESH_ENABLE=1)
(the DPU side's environment as run_cap.py / run_dpucp.py: STRAWMAN_OB, STRAWMAN_PROXY_ENV, STRAWMAN_IRQ_CPUS, DPU_OB,
DPU_PROXY_ENV, START_ENV, IRQ_CPUS.) Rates RPC1_RATES in order; a step stops after the first point with p99 >= RPC1_STOP_P99_MS
(1,000), any failed call, or fewer than 90% of the offered calls completed.

Per point: offered and achieved calls/s, p50/p90/p99; jet2 host busy minus login sessions, server and client pod cores (cgroups,
sampled every 0.5 s, window = rpc-size's measured window); the DPU's CPUs (a sampler on the DPU pinned to CPU 0, /proc/stat
every 0.5 s, its clock mapped to jet2's): each CPU's busy share and user / system / irq / softirq, and the proxy process's
cores."""
# tcprtt-20261208 (user /goal 12-08: gRPC RTT by message size, main + TCP entrance vs DMA, jet2 intra): a copy of
# run_rpc1.py where RPC1_RATES lists message sizes in bytes and each point is rpc-size's latency phase (one connection, one
# call outstanding, closed loop) at that size; the stop rule keeps errors and p99 >= 1 s. S2-l7 (TCP entrance) runs with
# the mock control plane (RPC1_CP=mock) in the strawman namespace, without jet2's PF1 path (host-net.sh): the pods reach the
# DPU only by their VFs. The mock forwards a flow to its original destination (the Service address 10.99.7.1:9000); the
# DPU's namespace translates that address to the server pod's IP (one nat OUTPUT rule, as kube-proxy would), so the
# proxy's connection to the server leaves the SF to the server pod's VF.
import json, os, re, subprocess, sys, threading, time

import run as R
import run_dpucp as P
import run_dpumesh as D
import run_wake as W
import run_cap as C
import vfpath as V
import dmaasis as A      # L1d-l7 / L1pd-l7 (2026-11-25): Linkerd as is over DPUMesh's DMA transport

NS = R.NS
HOME = '/home/jukebox'
BIN = os.environ.get('RPC1_BIN', f'{HOME}/DPUMesh-allpr/integrations/grpc/go/bin/rpc-size')
LIB = os.environ.get('RPC1_LIB', f'{HOME}/DPUMesh-allpr/build/lib')
PORT = 9000
SVC, SVC_IP = 'rpcsrv', '10.99.7.1'
TARGET = f'{SVC_IP}:{PORT}'
# RPC1_CP=mock (nodpainter-20261208, user: as youngmin's repro-23k): the DPU's mock control plane (start.sh mocks, CP=mock,
# MOCK_POLICY_ECHO_TARGET=1: every flow forwarded to its original destination, no Service balancer, no destination
# inbound role); the server serves the Service address (DPUMESH_SERVICE) so the forward lands on its DMA backend
MOCK_CP = os.environ.get('RPC1_CP') == 'mock'
MOCK_BIN_DIR = os.environ.get('RPC1_MOCK_BIN_DIR', '')
IDENTITY = C.IDENTITY
CONNS = int(os.environ.get('RPC1_CONNS', '4'))
SIZE = int(os.environ.get('RPC1_SIZE', '64'))
DEFAULT_RATES = list(range(1000, 10001, 1000)) + list(range(12000, 40001, 2000))
RATES = [int(x) for x in os.environ.get('RPC1_RATES', ','.join(map(str, DEFAULT_RATES))).split(',')]
WARM, DUR = int(os.environ.get('RPC1_WARM', '5')), int(os.environ.get('RPC1_DUR', '10'))
STOP_P99_MS = float(os.environ.get('RPC1_STOP_P99_MS', '1000'))
STOP_ACHIEVED = 0.9
WORKER_CPU = os.environ.get('RPC1_WORKER_CPU', '1')
# RPC1_CONTROL_CPU: the stock proxy's admin thread goes there too (the DPUMesh proxies already keep their main runtime,
# dispatcher and admin on CPU 0); RPC1_IRQ_CPU: the CPU whose busy share is reported as the interrupt core
CONTROL_CPU = os.environ.get('RPC1_CONTROL_CPU', '')
IRQ_CPU = os.environ.get('RPC1_IRQ_CPU', '')
SAMPLER_CPU = os.environ.get('RPC1_SAMPLER_CPU', '0')
# DPU_PERF=1 (2026-11-25): after each measured point, a second client at the same rate (RPC1_WARM s + 8 s) and the DPU's perf
# (all CPUs, 999 Hz, 4.5 s, leaf samples, mmap events) inside its load, as run_dpucp.py's DPU_PERF: the measured window itself
# carries no profiler. dpu_perf.txt.gz + perf_client.json per point; the summary then also holds dpu_cpu (each CPU's busy share
# over the measured window) and rps, the keys strawman-cores' dpu_split.py reads.
DPU_PERF = os.environ.get('DPU_PERF') == '1'
DPU_PERF_DATA = '/tmp/rpc1-dpu-perf.data'
CFGS = {'N0': ('tcp', False), 'L1-l7': ('strawman', True), 'L1p-l7': ('strawman', True), 'S2-l7': ('strawman', False),
        'D3-l7': ('l5d', False), 'L1d-l7': ('dmaasis', False), 'L1pd-l7': ('dmaasis', False)}
# L1p-l7 (user goal 2026-11-20 item 3): Linkerd as is PER POD: the client pod's and the server pod's own stock proxies on
# the DPU (vfpath.py, dpu-jet2-l5dnode/pods.sh), both on the worker CPU, a TCP hop between them inside the DPU; no node proxy
PERPOD_CFGS = {'L1p-l7', 'L1pd-l7'}
# L1d-l7 / L1pd-l7 (2026-11-25, measurement/strawman-cores' "Linkerd as is over DMA" on the microbench): the Linkerd v2.366.0
# source with DPUMesh's DMA transport (dmaasis.py, DPU dir DMAASIS_OB), the pods as D3-l7's (DPUMesh Go adapter). Per node one
# proxy (DMAASIS_PROXY_ENV: CORES=1, the whole process on the worker CPU, W=1, DPA mux 64), Comch server DPUMesh0 (the host
# library's default); per pod each pod's own proxy (DMAASIS_POD_ENV, CORES=1, on the worker CPU), Comch server P<cksum of the
# pod name> (the pod's hostname), a TCP hop with mTLS between the two proxies inside the DPU. DMAASIS_NETNS: the TCP strawman's
# namespace (dmaasis.net_up); the DOCA device's interrupts on IRQ_CPUS, the SF's on DMAASIS_SF_IRQ_CPUS.
DMA_PROXY_ENV = os.environ.get('DMAASIS_PROXY_ENV', 'CORES=1 PROXY_CPUS=1 W=1 DMESH_DPA_MUX=64 DMESH_BUSY_POLL=0')
DMA_POD_ENV = os.environ.get('DMAASIS_POD_ENV', 'DMESH_DPA_MUX=64 DMESH_BUSY_POLL=0')
DMA_PERPOD = [False]
CP_OVERRIDE = (f"CP_POLICY_WORKLOAD='{{\"ns\":\"{NS}\",\"pod\":\"{SVC}-1\"}}' "
               f"CP_DESTINATION_CONTEXT='{{\"ns\":\"{NS}\",\"nodeName\":\"jet2\",\"pod\":\"rpccli\"}}'")
WORKLOADS = f'{SVC_IP} {json.dumps({"ns": NS, "pod": f"{SVC}-1"}, separators=(",", ":"))}\n'
SF = os.environ.get('RPC1_SF', 'enp3s0f1s0')     # the DPU's PF1 SF: the TCP configurations' path to the pods
SAMPLER = '''#!/bin/sh
# rpc1 DPU sampler: every 0.5 s the DPU clock, every CPU's /proc/stat line, the proxy process's stat, and (2026-11-22)
# "N" the SF's rx/tx packets and bytes (from the proxy's network namespace, /proc/<pid>/net/dev: the TCP configurations'
# SF lives in netns strawman), "S" the voluntary context switches (sleeps) summed over the proxy's dmesh-shard threads
pf=$1; out=$2; sf=$3; : > "$out"
while :; do
  p=$(cat "$pf" 2>/dev/null)
  { echo "T $(date +%s.%N)"; grep '^cpu' /proc/stat; [ -n "$p" ] && echo "P $(cat /proc/$p/stat 2>/dev/null)"
    [ -n "$p" ] && awk -v d="$sf" '{ sub(/^ +/, ""); n = split($0, a, /[: ]+/); if (a[1] == d) print "N", a[3], a[2], a[11], a[10] }' /proc/$p/net/dev 2>/dev/null
    [ -n "$p" ] && echo "S $(for t in /proc/$p/task/*; do case "$(cat $t/comm 2>/dev/null)" in dmesh-shard*) awk '/^voluntary_ctxt_switches/ {print $2}' $t/status 2>/dev/null;; esac; done | awk '{s+=$1} END {print s+0}')"
  } >> "$out"
  sleep 0.5
done
'''


def app_env(kind, server):
    e = {'LD_LIBRARY_PATH': LIB, 'DPUMESH_ENABLE': '1' if kind in ('l5d', 'dmaasis') else '0'}
    if kind == 'dmaasis' and DMA_PERPOD[0]:     # the pod's own proxy's Comch server (dpu-jet2-dmaasis/pods.sh names it so)
        e['DPUMESH_SERVER'] = 'P$(printf %s "$(hostname)" | cksum | cut -d" " -f1)'
    if kind in ('l5d', 'dmaasis'):
        e.update(DPUMESH_WORKLOAD=IDENTITY, DPUMESH_PCI_ADDR='0b:00.1', DPUMESH_REVERSE='dpu-dma', DPUMESH_BROKER='off',
                 DPUMESH_POD_IP='$POD_IP')
        if server:
            # RPC1_BACKEND_MAX (nodpainter-20261208, one-variable checks): the server's backend flows; default 16 as before
            e.update(DPUMESH_PORT=str(PORT), DPUMESH_BACKEND_MAX=os.environ.get('RPC1_BACKEND_MAX', '16'))
            if MOCK_CP:
                e['DPUMESH_SERVICE'] = TARGET
    return e


def deploy(kind, cfg=None, setup=None):
    """the server and client pods; with STRAWMAN_VF=1 on a TCP strawman configuration both pods get the vf-wait init container
    and setup() (vfpath.setup: VFs, DPU rules, per-pod proxies, ready marks) runs once their sandboxes exist"""
    perpod = cfg in PERPOD_CFGS
    vf = (V.VF and kind == 'strawman') or (kind == 'dmaasis' and perpod)
    R.kubectl('delete', 'ns', NS, '--ignore-not-found', '--wait=true', '--timeout=180s', check=False)
    R.kubectl('create', 'ns', NS)
    # per pod: the server pod is a meshed pod whose inbound port its own proxy serves (no skip-inbound-ports); the client
    # pod is meshed too (its proxy's identity, the policy controller indexes it)
    srv_ann = {} if perpod else {'config.linkerd.io/skip-inbound-ports': str(PORT)}
    cli_lab = {'linkerd.io/control-plane-ns': 'linkerd'} if perpod else None
    docs = [C.pod(f'{SVC}-1', SVC, C.shell(app_env(kind, True), f'{BIN} -role server -port {PORT}'),
                  labels={'linkerd.io/control-plane-ns': 'linkerd'}, annotations=srv_ann),
            C.pod('rpccli', 'rpccli', 'exec sleep infinity', labels=cli_lab),
            {'apiVersion': 'v1', 'kind': 'Service', 'metadata': {'name': SVC, 'namespace': NS},
             'spec': {'clusterIP': SVC_IP, 'selector': {'app': SVC}, 'ports': [{'name': 'grpc', 'port': PORT, 'targetPort': PORT}]}}]
    if vf:
        for d in docs[:2]:
            V.add_init(d['spec'])
            if perpod:
                V.add_proxy_stub(d['spec'])     # discovery serves the pods as meshed (vfinit.PROXY_STUB)
    R.kubectl('apply', '-f', '-', inp='\n---\n'.join(json.dumps(d) for d in docs))
    if vf:
        setup()
    R.kubectl('-n', NS, 'wait', '--for=condition=Ready', 'pod', '--all', '--timeout=300s')
    # Ready only means the container started: wait for the server to listen (rpc-size logs "serving ...")
    for _ in range(120):
        if 'serving' in R.kubectl('-n', NS, 'logs', f'{SVC}-1', check=False):
            break
        time.sleep(0.5)
    else:
        raise RuntimeError(f'the server never logged "serving": {R.kubectl("-n", NS, "logs", f"{SVC}-1", check=False)[-300:]}')


def client(kind, rate, warm, dur):
    """One rpc-size client process (kubectl exec into the client pod): the rate phase at `rate` calls/s; its RESULT_JSON."""
    # tcprtt: `rate` is the message size; the latency phase (one connection, one call outstanding)
    cmd = (f'{BIN} -role client -target {TARGET} -sizes {rate} -phases latency -conns 1 '
           f'-warm {warm}s -dur {dur}s')
    script = C.shell(app_env(kind, False), cmd)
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


def window(samples, t0, t1, t=lambda s: s['t']):
    a = max((s for s in samples if t(s) <= t0), key=t, default=None)
    b = min((s for s in samples if t(s) >= t1), key=t, default=None)
    return a, b


def dpu_sampler_start():
    subprocess.run(['ssh', '-o', 'BatchMode=yes', D.DPU, 'cat > /tmp/rpc1-sampler.sh'], input=SAMPLER, text=True, check=True)
    pid = D.dpu(f'nohup taskset -c {SAMPLER_CPU} sh /tmp/rpc1-sampler.sh {D.OB}/run/proxy.pid /tmp/rpc1-dpusamp.txt {SF} '
                f'> /dev/null 2>&1 < /dev/null & echo $!').strip()
    return pid


def dpu_clock_offset():
    """DPU clock minus jet2 clock (s), from the middle of an ssh round trip; the best of five."""
    best = None
    for _ in range(5):
        t0 = time.time()
        v = float(D.dpu('date +%s.%N'))
        t1 = time.time()
        if best is None or t1 - t0 < best[0]:
            best = (t1 - t0, v - (t0 + t1) / 2)
    return best[1], best[0]


def dpu_samples(path):
    """[(dpu time, {cpu: [jiffies...]}, proxy (utime, stime) or None, SF (rx pkts, rx bytes, tx pkts, tx bytes) or None,
    dmesh-shard sleeps or None)]"""
    out, cur = [], None
    for l in open(path):
        if l.startswith('T '):
            cur = [float(l.split()[1]), {}, None, None, None]
            out.append(cur)
        elif cur and l.startswith('N '):
            cur[3] = tuple(int(x) for x in l.split()[1:5])
        elif cur and l.startswith('S '):
            v = l.split()[1:]
            cur[4] = int(v[0]) if v else None
        elif cur and l.startswith('cpu'):
            f = l.split()
            cur[1]['all' if f[0] == 'cpu' else f[0][3:]] = [int(x) for x in f[1:9]]
        elif cur and l.startswith('P '):
            rest = l[2:].rpartition(')')[2].split()
            if len(rest) > 12:
                cur[2] = (int(rest[11]), int(rest[12]))
    return [s for s in out if 'all' in s[1]]


def dpu_window(samples, off, t0, t1):
    a, b = window(samples, t0 + off, t1 + off, t=lambda s: s[0])
    if not a or not b:
        return None
    dt = b[0] - a[0]
    per = {}
    for c, v1 in b[1].items():
        v0 = a[1].get(c)
        if not v0:
            continue
        d = [y - x for x, y in zip(v0, v1)]
        tot = sum(d) or 1
        per[c] = {'busy': (tot - d[3] - d[4]) / tot, 'user': (d[0] + d[1]) / 100 / dt, 'system': d[2] / 100 / dt,
                  'irq': d[5] / 100 / dt, 'softirq': d[6] / 100 / dt}
    busy = per['all']['busy'] * (len(per) - 1)
    proxy = ((b[2][0] + b[2][1]) - (a[2][0] + a[2][1])) / 100 / dt if a[2] and b[2] else None
    out = {'dt': dt, 'busy': busy, 'per_cpu': per, 'proxy': proxy}
    if len(a) > 4 and a[3] and b[3]:
        out.update(sf_pkts_per_s=((b[3][0] + b[3][2]) - (a[3][0] + a[3][2])) / dt, sf_bytes_per_s=((b[3][1] + b[3][3]) - (a[3][1] + a[3][3])) / dt)
    if len(a) > 4 and a[4] is not None and b[4] is not None and b[4] >= a[4]:
        out['worker_sleeps_per_s'] = (b[4] - a[4]) / dt
    return out


def point(cfg, kind, rate, d, ctrs, on_dpu, samp, dpath, off):
    os.makedirs(d, exist_ok=True)
    P.wait_clear()
    outside0 = R.wait_quiet(ctrs)
    res, out, rc = client(kind, rate, WARM, DUR)
    open(f'{d}/client.txt', 'w').write(out)
    if not res:
        raise RuntimeError(f'r{rate}: no result (exit {rc}): {out[-400:]}')
    t0, t1 = res['start_ns'] / 1e9, res['end_ns'] / 1e9
    time.sleep(1.5)
    a, b = window(samp.s, t0, t1)
    summ = {'cfg': cfg, 'rate': rate, 'result': res, 'achieved': res['rps'], 'p50_ms': res['p50_us'] / 1e3,
            'p90_ms': res['p90_us'] / 1e3, 'p99_ms': res['p99_us'] / 1e3, 'errors': res['errors'], 'outside_before': outside0}
    if a and b:
        dt = b['t'] - a['t']
        host, outside = R.busy_cores(a, b)
        user = (b['user'].get('usage_usec', 0) - a['user'].get('usage_usec', 0)) / 1e6 / dt
        cores = lambda pod: sum((b['cg'][c].get('usage_usec', 0) - a['cg'][c].get('usage_usec', 0)) / 1e6 / dt
                                for c, v in ctrs.items() if v['pod'] == pod)
        summ.update(host=host - user, host_busy=host, user_slice=user, outside=outside, server_cores=cores(f'{SVC}-1'),
                    client_cores=cores('rpccli'), host_window_s=dt)
        json.dump({'a': a, 'b': b}, open(f'{d}/snap.json', 'w'))
    line = (f"  {cfg} r{rate}: {res['rps']:.0f} calls/s p50 {summ['p50_ms']:.2f} p99 {summ['p99_ms']:.2f} ms err {res['errors']}"
            f" | host {summ.get('host', float('nan')):.2f} (server {summ.get('server_cores', 0):.2f}, client {summ.get('client_cores', 0):.2f})")
    if on_dpu:
        subprocess.run(['scp', '-q', f'{D.DPU}:/tmp/rpc1-dpusamp.txt', dpath], check=False)
        w = dpu_window(dpu_samples(dpath), off, t0, t1)
        if w:
            wc = w['per_cpu'].get(WORKER_CPU, {})
            ic = w['per_cpu'].get(IRQ_CPU, {}) if IRQ_CPU else {}
            if ic:
                summ.update(irq_cpu=IRQ_CPU, irq_cpu_busy=ic.get('busy'), irq_cpu_user=ic.get('user'),
                            irq_cpu_kernel=ic.get('system', 0) + ic.get('irq', 0) + ic.get('softirq', 0))
            summ.update(dpu=w, dpu_busy=w['busy'], dpu_proxy=w['proxy'], worker_cpu_busy=wc.get('busy'),
                        worker_cpu_user=wc.get('user'), worker_cpu_kernel=(wc.get('system', 0) + wc.get('irq', 0) + wc.get('softirq', 0)),
                        cpu0_busy=w['per_cpu'].get('0', {}).get('busy'), dpu_sf_pkts_per_s=w.get('sf_pkts_per_s'),
                        dpu_sf_bytes_per_s=w.get('sf_bytes_per_s'), dpu_worker_sleeps_per_s=w.get('worker_sleeps_per_s'))
            line += (f" | dpu {w['busy']:.2f} (proxy {w['proxy'] or 0:.2f}) cpu{WORKER_CPU} {wc.get('busy', 0):.2f} "
                     f"(user {wc.get('user', 0):.2f} kernel {summ['worker_cpu_kernel']:.2f}) cpu0 {summ['cpu0_busy'] or 0:.2f}"
                     + (f" cpu{IRQ_CPU} {ic.get('busy', 0):.2f}" if ic else '')
                     + (f" | sf {w['sf_pkts_per_s'] / max(res['rps'], 1):.1f} pkts/call" if w.get('sf_pkts_per_s') is not None else '')
                     + (f" sleeps {w['worker_sleeps_per_s'] / max(res['rps'], 1):.2f}/call" if w.get('worker_sleeps_per_s') is not None else ''))
    if on_dpu and DPU_PERF:
        if summ.get('dpu'):
            summ.update(dpu_cpu=[summ['dpu']['per_cpu'].get(str(i), {}).get('busy', 0)
                                 for i in range(max(int(k) for k in summ['dpu']['per_cpu'] if k != 'all') + 1)], rps=res['rps'])
        pres = dpu_perf(kind, rate, d)
        line += f" | perf load {pres.get('rps', 0):.0f} calls/s err {pres.get('errors', '?')}"
    json.dump(summ, open(f'{d}/summary.json', 'w'), indent=1)
    R.log(line)
    return summ


def dpu_perf(kind, rate, d):
    """DPU_PERF: a second client at `rate` (RPC1_WARM s + 8 s); the DPU's perf over 4.5 s starting 1.5 s after its warm-up."""
    out = {}
    th = threading.Thread(target=lambda: out.update(r=client(kind, rate, WARM, 8)), daemon=True)
    t0 = time.time()
    th.start()
    time.sleep(max(0, t0 + WARM + 1.5 - time.time()))
    D.dpu_sudo(f'perf record -q -a -F 999 -o {DPU_PERF_DATA} -- sleep 4.5', check=False)
    th.join(timeout=WARM + 8 + 300)
    D.dpu_sudo(f"sh -c 'perf script -i {DPU_PERF_DATA} --no-inline --show-mmap-events -F comm,pid,tid,cpu,time,period,ip,sym,dso 2>/dev/null "
               f"| gzip -1 > {DPU_PERF_DATA}.txt.gz; chmod 644 {DPU_PERF_DATA}.txt.gz; rm -f {DPU_PERF_DATA}'", check=False)
    subprocess.run(['scp', '-q', f'{D.DPU}:{DPU_PERF_DATA}.txt.gz', f'{d}/dpu_perf.txt.gz'], check=False)
    D.dpu_sudo(f'rm -f {DPU_PERF_DATA}.txt.gz', check=False)
    res = (out.get('r') or (None,))[0] or {}
    json.dump({'rate': rate, 'warm_s': WARM, 'dur_s': 8, 'perf_start_after_s': WARM + 1.5, 'perf_s': 4.5,
               'rps': res.get('rps'), 'errors': res.get('errors'), 'p50_ms': (res.get('p50_us') or 0) / 1e3,
               'p99_ms': (res.get('p99_us') or 0) / 1e3}, open(f'{d}/perf_client.json', 'w'), indent=1)
    return res


def run_cfg(res, cfg):
    kind, stock = CFGS[cfg]
    on_dpu = kind != 'tcp'
    strawman = kind == 'strawman'
    perpod = cfg in PERPOD_CFGS
    V.PERPOD = perpod
    DMA_PERPOD[0] = kind == 'dmaasis' and perpod
    dma_up = False
    vfsetup = None
    tag = f'rpc1-{cfg}-{int(time.time())}'
    d0 = f'{res}/{cfg}'
    os.makedirs(d0, exist_ok=True)
    ob = D.OB
    if strawman:
        D.OB = P.STRAWMAN_OB
        P.STRAWMAN['on'] = True
    R.log(f'== {cfg}', json.dumps({'kind': kind, 'stock': stock, 'rates': RATES, 'conns': CONNS, 'size': SIZE, 'warm': WARM,
                                   'dur': DUR, 'worker_cpu': WORKER_CPU}))
    meta = {'worker_cpu': WORKER_CPU, 'control_cpu': CONTROL_CPU, 'irq_cpu': IRQ_CPU, 'sampler_cpu': SAMPLER_CPU,
            'cfg': cfg, 'kind': kind, 'stock': stock, 'bin': BIN, 'bin_md5': R.sh(['md5sum', BIN]).split()[0], 'lib': LIB,
            'target': TARGET, 'conns': CONNS, 'size': SIZE, 'warm': WARM, 'dur': DUR, 'rates': RATES, 'dpu_rev': P.DPU_REV}
    samp = None
    try:
        P.wait_clear()
        if strawman:
            P.dpu_guard(cfg)
            if not MOCK_CP:
                st = R.sh(['bash', P.CP_SETUP, 'status'], check=False)
                if 'forwarding up' not in st:
                    raise RuntimeError('cp-setup.sh up has not run (the DPU proxy has no identity)')
            svcs = f'{d0}/backend-services.txt'
            open(svcs, 'w').write(WORKLOADS)
            if not MOCK_CP:
                R.log('  host net:', R.sh([R.SUDO, 'bash', P.HOST_NET, 'up', svcs]).replace('\n', ';')[:300])
            R.log('  dpu net:', D.dpu_sudo(f'env PORT={P.STRAWMAN_PORT} bash {D.OB}/net.sh up').replace('\n', ';')[:300])
            R.log('  dpu irq:', D.dpu_sudo(f'env PORT={P.STRAWMAN_PORT} bash {D.OB}/net.sh irq pin {P.STRAWMAN_IRQ_CPUS}'))
            if P.STRAWMAN_RFS:
                R.log('  dpu rfs:', D.dpu_sudo(f'env PORT={P.STRAWMAN_PORT} bash {D.OB}/net.sh rfs on {P.STRAWMAN_RFS}'))
            subprocess.run(['ssh', '-o', 'BatchMode=yes', D.DPU, f'mkdir -p {D.OB}/run && cat > {D.OB}/run/inbound-workloads.txt'],
                           input=WORKLOADS, text=True, check=True)
            if MOCK_CP:
                R.log('  dpu mocks:', D.dpu(f'cd {D.OB} && CP=mock MOCK_BIN_DIR={MOCK_BIN_DIR} {P.START_ENV} ./start.sh mocks', sudo_pw=True, check=False)
                      or 'started')
                cpa = {}
                cp = 'CP=mock'
            else:
                cpa = P.strawman_cp()
                P.STRAWMAN['id_addr'] = cpa['CP_ID_ADDR']
                cp = ' '.join(f'{k}={v}' for k, v in cpa.items()) + f' {CP_OVERRIDE}'
            if V.VF:
                cpe = ' '.join(f'{k}={v}' for k, v in cpa.items()) + f' {P.STRAWMAN_PROXY_ENV}'

                def vfsetup():
                    rows = V.setup(NS, [f'{SVC}-1', 'rpccli'], svcs, D.OB, P.STRAWMAN_PORT, cp_env=cpe,
                                   svc_net=f'{SVC_IP}/32', tag=tag, log_dir=d0)[0]
                    meta.update(vf=rows)
                    if MOCK_CP:   # the Service address the mock forwards to -> the server pod (its VF), in the namespace
                        srv = next(r['ip'] for r in rows if r['pod'] == f'{SVC}-1')
                        D.dpu_sudo(f'ip netns exec {V.NETNS} iptables -t nat -A OUTPUT -p tcp -d {SVC_IP} --dport {PORT} '
                                   f'-j DNAT --to-destination {srv}:{PORT}')
                        meta['dnat'] = f'{SVC_IP}:{PORT} -> {srv}:{PORT}'
                        R.log(f'  dpu dnat (mock forward to the Service address): {meta["dnat"]}')
            elif perpod:
                raise RuntimeError('per-pod Linkerd needs STRAWMAN_VF=1 (each pod reaches its own proxy by its VF address)')
            if perpod:
                started = 'per pod: the proxies start with the pods (vfpath.setup)'
            else:
                started = D.dpu(f'cd {D.OB} && {cp} {P.STRAWMAN_PROXY_ENV} {P.START_ENV} ./start.sh proxy {tag}', sudo_pw=True)
            R.log('dpu proxy:', started)
            if perpod:
                pass
            elif stock:
                m = re.search(r'stock proxy \d+ .*: (\d+) runtime workers .* affinity (\S+), .*listening (\d+), admin (\S+)', started)
                if not m or int(m.group(3)) < 1 or m.group(4) != 'ready':
                    raise RuntimeError(f'the stock proxy is not serving: {started[-200:]}')
                # the stock start.sh does not pin: every thread of the process onto the worker CPU (threads created
                # later inherit it)
                R.log('  stock proxy pinned:', D.dpu_sudo(f'taskset -apc {WORKER_CPU} $(cat {D.OB}/run/proxy.pid) | tail -1', check=False))
                if CONTROL_CPU:
                    # the admin thread (its own OS thread) onto the control CPU; the runtime thread serves requests and the
                    # control plane streams together, so it stays on the worker CPU
                    pid = D.dpu(f'cat {D.OB}/run/proxy.pid').strip()
                    tids = D.dpu(f'for t in /proc/{pid}/task/*; do [ "$(cat $t/comm)" = admin ] && echo ${{t##*/}}; done',
                                 check=False).split()
                    R.log('  stock admin thread:', ' | '.join(D.dpu_sudo(f'taskset -pc {CONTROL_CPU} {t}', check=False) for t in tids)
                          or 'no admin thread found')
            else:
                m = re.search(r'(\d+) shards pinned .* listening (\d+), admin (\S+)', started)
                if not m or int(m.group(2)) < 1 or m.group(3) != 'ready':
                    raise RuntimeError(f'the strawman proxy is not serving: {started[-200:]}')
            meta['dpu'] = {'proxy_env': f'{cp} {P.STRAWMAN_PROXY_ENV}', 'start_env': P.START_ENV, 'irq_cpus': P.STRAWMAN_IRQ_CPUS,
                           'rfs': P.STRAWMAN_RFS, 'ob': D.OB, 'started': started}
        elif kind == 'dmaasis':
            D.OB = A.OB             # the sampler and the alive check read <D.OB>/run/proxy.pid
            P.dpu_guard(cfg)
            svcs = f'{d0}/backend-services.txt'
            open(svcs, 'w').write(WORKLOADS)
            dma_up = True
            A.net_up(svcs, svc_net=f'{SVC_IP}/32', doca_irq_cpus=P.IRQ_CPUS)
            cp = ' '.join(f'{k}={v}' for k, v in A.CP.items()) + f' {CP_OVERRIDE}'
            if perpod:
                vfsetup = lambda: meta['dpu'].update(perpod_started=A.start_pods(NS, [f'{SVC}-1', 'rpccli'], f'{cp} {DMA_POD_ENV}', tag, d0,
                                                                                 '1', WORKER_CPU)[1][-400:])
                started = 'per pod: the proxies start with the pods (dmaasis.start_pods)'
            else:
                started = A.start_node(cp, DMA_PROXY_ENV, tag)
            R.log('dpu proxy:', started)
            meta['dpu'] = {'proxy_env': f'{cp} {DMA_POD_ENV if perpod else DMA_PROXY_ENV}', 'irq_cpus': P.IRQ_CPUS,
                           'sf_irq_cpus': A.SF_IRQ, 'netns': A.NETNS, 'ob': A.OB, 'started': started}
        elif on_dpu:
            P.dpu_guard(cfg)
            D.dpu_sudo(f'env CPUS={P.IRQ_CPUS} bash {D.OB}/irq.sh pin')
            if MOCK_CP:
                D.dpu(f'cd {D.OB} && mkdir -p run && MOCK_BIN_DIR={MOCK_BIN_DIR} ./start.sh mocks')
                cp = 'CP=mock'
            else:
                st = R.sh(['bash', P.CP_SETUP, 'status'], check=False)
                if 'forwarding up' not in st or 'CLOSED' in st:
                    raise RuntimeError('the control plane is not reachable from the DPU (cp-setup.sh up)')
                subprocess.run(['ssh', '-o', 'BatchMode=yes', D.DPU, f'mkdir -p {D.OB}/run && cat > {D.OB}/run/inbound-workloads.txt'],
                               input=WORKLOADS, text=True, check=True)
                cp = f'CP=l5d {CP_OVERRIDE}'
            started = D.dpu(f'cd {D.OB} && {cp} {D.PROXY_ENV} {P.START_ENV} ./start.sh proxy {tag}', sudo_pw=True)
            R.log('dpu proxy:', started)
            m = re.search(r'(\d+) DPA pools and (\d+) mux workers', started)
            # a DPA pool, or (main 08c7061, nodpainter-20261208) with the pod mux only its mux workers
            if not m or (int(m.group(1)) < 1 and int(m.group(2)) < 1):
                raise RuntimeError(f'DPU proxy did not start its DPA pool: {started[-160:]}')
            meta['dpu'] = {'proxy_env': f'{cp} {D.PROXY_ENV}', 'start_env': P.START_ENV, 'irq_cpus': P.IRQ_CPUS, 'ob': D.OB,
                           'started': started}
        if on_dpu and not perpod:
            meta['dpu']['threads'] = D.dpu(f"p=$(cat {D.OB}/run/proxy.pid); for t in /proc/$p/task/*; do "
                                           f"echo \"$(cat $t/comm) $(taskset -pc ${{t##*/}} | awk '{{print $NF}}')\"; done | sort | uniq -c",
                                           check=False)
            meta['dpu']['irqs'] = D.dpu("grep -E 'mlx5_comp|enp3s0f1s0' /proc/interrupts | awk '{print $1}' | tr -d : | "
                                        "while read i; do echo \"$i $(cat /proc/irq/$i/smp_affinity_list)\"; done | head -40", check=False)
            R.log('  dpu proxy threads (count comm cpus):', ' | '.join(meta['dpu']['threads'].splitlines())[:400])
        deploy(kind, cfg, vfsetup)
        if perpod:
            meta['dpu']['threads'] = V.perpod_status()
            R.log('  per-pod proxies:', meta['dpu']['threads'].replace('\n', ' | ')[:400])
        ctrs = R.containers()
        assert sum(1 for c in ctrs.values() if c['role'] != 'sidecar') == 2, f'{len(ctrs)} containers'
        meta['containers'] = ctrs
        json.dump(meta, open(f'{d0}/meta.json', 'w'), indent=1)
        # a short unmeasured run first (connections, the DPU's backend flow), every call must succeed
        for tries in range(1, 4):
            r0, out0, _ = client(kind, 500, 2, 3)
            open(f'{d0}/prime.txt', 'a').write(f'=== try {tries}\n{out0}\n')
            if r0 and not r0['errors'] and r0['calls']:
                break
            if tries == 3:
                raise RuntimeError(f'prime failed: {out0[-500:]}')
            R.log(f'  prime try {tries} failed ({out0.strip()[-160:]}); again in 5 s')
            time.sleep(5)
        R.log(f"  prime: {r0['rps']:.0f} calls/s p50 {r0['p50_us'] / 1e3:.2f} ms")
        if kind == 'dmaasis':
            # dmaasis.evidence's per-pod checks (inbound authz, mTLS between the proxies, proxies alive) key on its own cfg names
            ev, bad = A.evidence('L2pd-l7' if perpod else 'L2d-l7', A.CP['CP_ID_ADDR'], 2 if perpod else 1, tag)
            json.dump({'evidence': ev, 'failed': bad}, open(f'{d0}/evidence.json', 'w'), indent=1)
            R.log(f'  {cfg} evidence: ' + '; '.join(f'{k}={v}' for k, v in ev.items())[:1200])
            if bad:
                raise RuntimeError(f'not in effect: {bad}')
        elif on_dpu:
            try:
                C.evidence(cfg, kind, stock, False, tag, d0)
            except RuntimeError as e:
                if not MOCK_CP:
                    raise
                R.log(f'  mock control plane: no Linkerd identity or destination inbound role, as expected ({str(e)[:200]})')
        off = rtt = None
        if on_dpu:
            off, rtt = dpu_clock_offset()
            meta['dpu_clock_offset_s'], meta['dpu_clock_rtt_s'] = off, rtt
            meta['dpu_sampler_pid'] = dpu_sampler_start()
            json.dump(meta, open(f'{d0}/meta.json', 'w'), indent=1)
        samp = HostSampler(ctrs)
        samp.start()
        for i, rate in enumerate(RATES):
            # a rate listed more than once (2026-11-25 tick test: 1000, 999, 1000, ...): each point its own directory, p<order>-r<rate>
            pd = f'{d0}/r{rate}' if RATES.count(rate) == 1 else f'{d0}/p{i + 1:02d}-r{rate}'
            summ = point(cfg, kind, rate, pd, ctrs, on_dpu, samp, f'{d0}/dpu_samples.txt', off)
            if perpod:
                if 'DEAD' in V.perpod_status():
                    raise RuntimeError(f'a per-pod DPU proxy died during or after r{rate}')
            elif on_dpu and 'alive' not in D.dpu(f'test -d /proc/$(cat {D.OB}/run/proxy.pid) && echo alive', check=False):
                raise RuntimeError(f'the DPU proxy died during or after r{rate}')
            if summ['errors'] or summ['p99_ms'] >= STOP_P99_MS:
                R.log(f'  {cfg}: r{rate} ends the curve (errors {summ["errors"]}, p99 {summ["p99_ms"]:.0f} ms, '
                      f'{summ["achieved"]:.0f} of {rate} calls/s)')
                break
        if strawman and MOCK_CP:
            c = {'dpu_net_status': D.dpu_sudo(f'env PORT={P.STRAWMAN_PORT} bash {D.OB}/net.sh status', check=False),
                 'dpu_nat': D.dpu_sudo(f'ip netns exec {V.NETNS} iptables -t nat -L -n -v -x', check=False),
                 'vf': V.counters(NS) if V.VF else None}
            json.dump(c, open(f'{d0}/redirect.json', 'w'), indent=1)
            R.log(f"  {cfg} path: vf tx/rx pkts {c['vf']['vf_tx_pkts'] if c['vf'] else '-'}/{c['vf']['vf_rx_pkts'] if c['vf'] else '-'}; "
                  f"dpu nat: " + ' | '.join(l.strip() for l in c['dpu_nat'].splitlines() if 'REDIRECT' in l or 'DNAT' in l)[:400])
        elif strawman:
            c = P.strawman_counters()
            json.dump(c, open(f'{d0}/redirect.json', 'w'), indent=1)
            R.log(f"  {cfg} redirect: jet2 captured {c['host_captured_conns']} connections, the DPU redirected {c['dpu_redirected_conns']}")
    except Exception as e:
        R.log(f'!! {cfg}: {e}')
    finally:
        if samp:
            samp.stop = True
        if on_dpu:
            D.dpu("pkill -f rpc1-sampler.sh", check=False)
            subprocess.run(['scp', '-q', f'{D.DPU}:/tmp/rpc1-dpusamp.txt', f'{d0}/dpu_samples.txt'], check=False)
        R.kubectl('delete', 'ns', NS, '--ignore-not-found', '--wait=true', '--timeout=180s', check=False)
        if kind == 'dmaasis':
            if V.STATE['perpod']:
                V.fetch_logs(tag, d0)
                R.log('  per-pod proxies down:', A.stop_pods())
            else:
                R.log('  dpu stop:', A.stop_node())
            try:
                c = A.counters()
                json.dump(c, open(f'{d0}/redirect.json', 'w'), indent=1)
                R.log(f"  {cfg} trap at the end: jet2 captured {c['host_captured_conns']} connections; guard rejected "
                      f"{c['dpu_guard_rejected_pkts']} packets; unredirected {c['dpu_unredirected_conns']} connections")
            except Exception as e2:
                R.log(f'  {cfg} counters: {e2}')
            if dma_up:
                A.net_down()
            for plog in D.dpu(f'ls {A.OB}/run/proxy-{tag}.log {A.OB}/run/proxy-{tag}-*.log 2>/dev/null', check=False).split():
                subprocess.run(['scp', '-q', f'{D.DPU}:{plog.removeprefix("/home/jukebox/")}', f'{d0}/'], check=False)
            for log in sorted(f for f in os.listdir(d0) if f.startswith(f'proxy-{tag}') and f.endswith('.log')):
                fc = subprocess.run([sys.executable, D.FLOW_CHECK, f'{d0}/{log}'], capture_output=True, text=True)
                with open(f'{d0}/flow_check.txt', 'a') as f:
                    f.write(f'== {log}\n' + fc.stdout + fc.stderr)
                R.log(f'flow_check {log} exit {fc.returncode}:', (fc.stdout + fc.stderr).strip()[-200:])
            D.dpu(f'rm -f {A.OB}/run/proxy-{tag}.log {A.OB}/run/proxy-{tag}-*.log', check=False)
        elif V.STATE['ob'] or V.STATE['vfs']:
            V.fetch_logs(tag, d0)
            R.log('vf path down:', V.teardown())
        if strawman:
            stop_env = ' '.join(f'{k}=-' for k in ('CP_ID_ADDR', 'CP_DST_ADDR', 'CP_POL_ADDR'))
            R.log('dpu stop:', D.dpu(f'cd {D.OB} && {stop_env} MOCK_BIN_DIR={MOCK_BIN_DIR} ./start.sh stop', sudo_pw=True, check=False))
            R.log('dpu irq restore:', D.dpu_sudo(f'env PORT={P.STRAWMAN_PORT} bash {D.OB}/net.sh irq restore', check=False))
            if P.STRAWMAN_RFS:
                R.log('dpu rfs:', D.dpu_sudo(f'env PORT={P.STRAWMAN_PORT} bash {D.OB}/net.sh rfs off', check=False))
            R.log('dpu net down:', D.dpu_sudo(f'env PORT={P.STRAWMAN_PORT} bash {D.OB}/net.sh down', check=False))
            if not MOCK_CP:
                R.log('host net down:', R.sh([R.SUDO, 'bash', P.HOST_NET, 'down'], check=False))
        elif on_dpu and kind != 'dmaasis':
            R.log('dpu stop:', D.dpu(f'cd {D.OB} && ./start.sh stop', sudo_pw=True, check=False))
            R.log('dpu irq restore:', D.dpu_sudo(f'bash {D.OB}/irq.sh restore', check=False))
        if on_dpu and kind != 'dmaasis':
            plog = f'{D.OB}/run/proxy-{tag}.log'
            subprocess.run(['scp', '-q', f'{D.DPU}:{plog.removeprefix("~/")}', f'{d0}/proxy-{tag}.log'], check=False)
            D.dpu(f'rm -f {plog}', check=False)
            if kind == 'l5d' and os.path.exists(f'{d0}/proxy-{tag}.log'):
                fc = subprocess.run([sys.executable, D.FLOW_CHECK, f'{d0}/proxy-{tag}.log'], capture_output=True, text=True)
                open(f'{d0}/flow_check.txt', 'w').write(fc.stdout + fc.stderr)
                R.log(f'flow_check exit {fc.returncode}:', (fc.stdout + fc.stderr).strip()[-300:])
        D.OB = ob
        P.STRAWMAN['on'] = False


def main():
    res, cfgs = sys.argv[1], sys.argv[2].split(',')
    os.makedirs(res, exist_ok=True)
    R.LOG = f'{res}/run.log'
    R.log('start rpc1 run', json.dumps({'cfgs': cfgs, 'rates': RATES, 'dpu_ob': D.OB, 'proxy_env': D.PROXY_ENV,
                                         'strawman_ob': P.STRAWMAN_OB, 'strawman_proxy_env': P.STRAWMAN_PROXY_ENV}))
    for cfg in cfgs:
        run_cfg(res, cfg)
    R.log('done')


if __name__ == '__main__':
    main()
