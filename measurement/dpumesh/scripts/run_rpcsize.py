#!/usr/bin/env python3
"""run_rpcsize.py RESULTS_DIR CFG[,CFG...]: unary gRPC echo as the message grows,
no sidecar (TCP) against DPUMesh, on jet2.

Two pods of the OB template (privileged, chrooted into the host, the host user):
rpc-server serves an echo whose response is the request (DPUMesh's
integrations/grpc/go/cmd/rpc-size), rpc-client runs the sweep against it and
exits. Per message size the client runs, each after a 3 s warm-up:
  latency  one call outstanding (one connection)
  rate     open loop at the size's RPC_RATES entry, over RPC_CONNS connections
  max      closed loop, RPC_M calls outstanding per connection
and prints each window's start and end. Both pods' cgroups (and /proc/stat)
are sampled every 0.25 s and the DPU's /proc/stat every 2 s, so each window
gets its own app cores (server, client), host busy and DPU busy.

CFGs:
  N0          no sidecar: the client dials the server's ClusterIP over TCP (RPC_LIB_N0: a library
              directory for a binary linked against libdpumesh; DPUMESH_ENABLE=0 keeps it on TCP)
  G1-<name>   DPUMesh through the DPU proxy (started as run_wake.py does), with
              the host library RPC_LIB_<name> (a directory with libdpumesh.so.6)
  L2          (2026-11-04) N0 with Linkerd sidecars on both pods (`linkerd inject --manual`, the OB L2
              sidecar: 1 proxy worker, mTLS between the sidecars, h2 detected on port 9000)
  L2c         N0 with a Linkerd sidecar on the client pod only (one proxy pass, no mTLS)
  A2          (2026-11-04) N0 in an Istio ambient namespace with its waypoint, as OB's A2 default: ztunnel
              (jet2's, from ambient.sh install) and one waypoint replica with 8 workers (WAYPOINT_WORKERS)
  I2          (2026-11-05) N0 with Istio sidecars on both pods, as OB's I2 default: namespace injection (istiod's
              sidecar injector), concurrency 1 as OB's gen.py sets it (RPC_PROXY_WORKERS otherwise), mTLS between
              the sidecars, gRPC on port 9000 ('grpc' port name); the app waits for its sidecar to start
  C2          N0 with Cilium's L7 policy on the server (cil-l7: any HTTP request on port 9000, through jet2's
              cilium-envoy; needs cilium.sh install)
  S2          (2026-11-17, DPUMesh measurement/strawman_tcp) the strawman: N0's pods, the client's connection to the
              server's ClusterIP routed by jet2 over its BlueField PF1 netdev to the DPU proxy's TCP entrance
              (dpumesh/dpu-jet2-strawman: host-net.sh, net.sh in the DPU's namespace of PF1's SF STRAWMAN_PORT), on
              the mock control plane as G1 (every flow to its original destination, which the DPU dials over the PF1
              network); STRAWMAN_OB, STRAWMAN_PROXY_ENV (W=15), STRAWMAN_IRQ_CPUS as run_dpucp.py. With
              RPC_TRACE_AT the DPU side records the proxy's TCP receives and sends (kprobes on tcp_recvmsg's return
              and tcp_sendmsg, the DPU clock: dpu_trace.txt), with RPC_TCPTRACE_AT the host side as for N0
RPC_BIN names the rpc-size binary; RPC_SIZES, RPC_RATES, RPC_PHASES,
RPC_CONNS, RPC_M, RPC_DUR override the sweep. Run as jukebox with HELPERS.
START_ENV / IRQ_CPUS: the DPU proxy's start.sh variables and interrupt CPUs, as run_wake.py.
RPC_TRACE_AT / RPC_TRACE_S (2026-11-03, where a DPUMesh call's time goes): for RPC_TRACE_S seconds from
RPC_TRACE_AT after the client started, the time of every post (dmesh_post_send) and every poll that returned
work (dmesh_poll_qp) of both pods (bpftrace, host clock: host_trace.txt), and of every DPU proxy receive pop
and staged send per slot (perf uprobes on the proxy binary, DPU clock: dpu_trace.txt).
RPC_DPUPERF_AT / RPC_DPUPERF_S: a DPU perf profile (999 Hz, all CPUs) over that window: samples per thread
(dpu_perf_threads.txt) and per thread, library and symbol (dpu_perf_syms.txt).
RPC_WAKE_AT / RPC_WAKE_S: host interrupts of the DPUMesh function (WAKE_IRQ_PCI, /proc/interrupts) and both
pods' polls that returned work, with times (host_wake.txt), for interrupt-to-poll latency.
RPC_PSTAT_AT / RPC_PSTAT_S (2026-11-04): perf stat cycles and instructions per thread of every container's process
(host_pstat.txt) and of the DPU proxy (dpu_pstat.txt), for instructions per call.
RPC_TCPTRACE_AT / RPC_TCPTRACE_S (2026-11-04, TCP and Linkerd configurations): every tcp_sendmsg entry and every
tcp_recvmsg return with data, of every container of both pods (bpftrace, cgroup ids in the header: host_tcp.txt),
so each hop of a sequential call is timed on one clock.
RPC_BG_RATE (2026-11-05, a call's split under load): a background load besides the measured calls. A second server
pod (bg-server, ClusterIP 10.99.9.2, its own DPUMesh service) gets RPC_BG_RATE calls/s of RPC_BG_SIZE bytes over
RPC_BG_CONNS connections (open loop, RPC_BG_DUR after its 3 s warm-up) from a second client process in the rpc-client
pod, so the client side's proxy, the node's proxies, the DPU proxy and the host carry it; in A2 the load runs in its own
pod (bg-client, service account bg) so ztunnel opens its own HBONE connections for it. The measured client starts
RPC_BG_LEAD seconds after the load. The TCP trace then also records each event's pid and socket addresses."""
import json, os, subprocess, sys, threading, time
import run as R
import run_dpumesh as D

R.NS = NS = 'rpcbench'
HOME = '/home/jukebox'
BIN = os.environ.get('RPC_BIN', f'{HOME}/DPUMesh/integrations/grpc/go/bin/rpc-size')
SIZES = os.environ.get('RPC_SIZES', '64,256,1024,4096,16384,65536,262144,1048576')
RATES = os.environ.get('RPC_RATES', '')
PHASES = os.environ.get('RPC_PHASES', 'latency,rate,max')
CONNS = os.environ.get('RPC_CONNS', '4')
INFLIGHT = os.environ.get('RPC_M', '16')
DUR = os.environ.get('RPC_DUR', '8s')
PERF_AT, PERF_S = float(os.environ.get('RPC_PERF_AT', 0)), int(os.environ.get('RPC_PERF_S', 4))
BPF_AT, BPF_S = float(os.environ.get('RPC_BPF_AT', 0)), int(os.environ.get('RPC_BPF_S', 4))
TRACE_AT, TRACE_S = float(os.environ.get('RPC_TRACE_AT', 0)), int(os.environ.get('RPC_TRACE_S', 3))
START_ENV = os.environ.get('START_ENV', '')
IRQ_CPUS = os.environ.get('IRQ_CPUS', '0-1')
# DPU proxy uprobes (aarch64 arguments: x1 = slot, x3 = length)
PROBES = ['dmesh_doca_conn_recv_pop slot=%x1:s32', 'dmesh_doca_conn_recv_pop%return ret=$retval:s32',
          'dmesh_doca_conn_send_staged slot=%x1:s32 len=%x3:u32']
DPU_TRACE = '/tmp/dmesh-rpc-trace.data'
DPUPERF_AT, DPUPERF_S = float(os.environ.get('RPC_DPUPERF_AT', 0)), int(os.environ.get('RPC_DPUPERF_S', 3))
DPU_PERF = '/tmp/dmesh-rpc-perf.data'
WAKE_AT, WAKE_S = float(os.environ.get('RPC_WAKE_AT', 0)), int(os.environ.get('RPC_WAKE_S', 3))
WAKE_IRQ_PCI = os.environ.get('WAKE_IRQ_PCI', '0000:0b:00.1')   # the host function DPUMesh uses (jet2 PF1)
# the strawman (S2): its DPU scripts, PF1 SF, proxy settings and interrupt CPUs (as run_dpucp.py)
STRAWMAN_OB = os.environ.get('STRAWMAN_OB', '~/DPUMesh-bench/ob-bench-strawman')
STRAWMAN_PORT = os.environ.get('STRAWMAN_PORT', 'enp3s0f1s0')
STRAWMAN_PROXY_ENV = os.environ.get('STRAWMAN_PROXY_ENV', 'W=15')
STRAWMAN_IRQ_CPUS = os.environ.get('STRAWMAN_IRQ_CPUS', IRQ_CPUS)
HOST_NET = os.path.join(R.HERE, '..', 'dpumesh', 'dpu-jet2-strawman', 'host-net.sh')
# the DPU proxy's TCP receives (with data) and sends (aarch64 arguments: x2 = size)
TCP_PROBES = ['tcp_recvmsg%return ret=$retval:s32', 'tcp_sendmsg size=%x2:u64']
TCPTRACE_AT, TCPTRACE_S = float(os.environ.get('RPC_TCPTRACE_AT', 0)), int(os.environ.get('RPC_TCPTRACE_S', 3))
# RPC_PSTAT_AT / RPC_PSTAT_S (2026-11-04): cycles and instructions per thread of every host container's process
# (host_pstat.txt) and, with DPUMesh, of the DPU proxy (dpu_pstat.txt), over that window
PSTAT_AT, PSTAT_S = float(os.environ.get('RPC_PSTAT_AT', 0)), int(os.environ.get('RPC_PSTAT_S', 3))
LINKERD = f'{os.path.expanduser("~")}/.linkerd2/bin/linkerd'
BG_RATE = os.environ.get('RPC_BG_RATE', '')
BG_SIZE, BG_CONNS = os.environ.get('RPC_BG_SIZE', '1024'), os.environ.get('RPC_BG_CONNS', '4')
BG_DUR, BG_LEAD = os.environ.get('RPC_BG_DUR', '16s'), int(os.environ.get('RPC_BG_LEAD', '4'))
BG_TARGET = '10.99.9.2:9000'
WAYPOINT_WORKERS = int(os.environ.get('OB_WAYPOINT_WORKERS', '8'))   # OB's A2 default: 1 waypoint x 8 workers
# RPC_PROXY_WORKERS / RPC_WAYPOINT_REPLICAS (2026-11-05): OB's more-threads setting (OB_PROXY_WORKERS=4: 4 workers per
# Linkerd or Istio sidecar; 8 waypoint replicas x OB_WAYPOINT_WORKERS=4). Unset: 1 worker per sidecar (Linkerd's injected
# default; Istio's concurrency 1 as OB's gen.py sets it) and 1 waypoint replica.
PROXY_WORKERS = os.environ.get('RPC_PROXY_WORKERS')
WP_REPLICAS = int(os.environ.get('RPC_WAYPOINT_REPLICAS', '1'))


def inject(doc):
    """The pod with a Linkerd sidecar (manual injection, as mk.py does for the OB L* groups)."""
    import yaml
    out = subprocess.run([LINKERD, 'inject', '--manual', '-'], input=json.dumps(doc), capture_output=True,
                         text=True, check=True).stdout
    d = next(d for d in yaml.safe_load_all(out) if d)
    if PROXY_WORKERS:   # as mk.py does for OB_PROXY_WORKERS
        for c in d['spec'].get('initContainers', []) + d['spec']['containers']:
            for e in c.get('env', []) if c['name'] == 'linkerd-proxy' else []:
                if e['name'] in ('LINKERD2_PROXY_CORES', 'LINKERD2_PROXY_CORES_MIN'):
                    e['value'] = PROXY_WORKERS
    return d
TARGET = '10.99.9.1:9000'
PLACE = {'nodeSelector': {'kubernetes.io/hostname': 'jet2'},
         'tolerations': [{'key': 'dpumesh.io/bench', 'operator': 'Exists', 'effect': 'NoSchedule'}]}


def pod(name, args, env, worker, pod_ip, restart='Never', bg=None, lead=0, sa=None):
    e = {'DPUMESH_ENABLE': env.get('DPUMESH_ENABLE', '0'), 'DPUMESH_SERVER': f'DPUMesh{worker}',
         'DPUMESH_POD_IP': pod_ip, 'DPUMESH_WORKLOAD': name, 'DPUMESH_BACKEND_POOL': '1',
         'DPUMESH_BACKEND_MAX': '16', 'DPUMESH_PCI_ADDR': '0b:00.1', 'DPUMESH_REVERSE': 'dpu-dma',
         'DPUMESH_BROKER': 'off', 'HOME': HOME, **env}
    envs = ' '.join(f'{k}={json.dumps(v)}' for k, v in e.items())
    script = f'export HOME={HOME}; cd {HOME} && exec env {envs} {BIN} {args}'
    if bg or lead:
        # bg = (args, env overrides): a load client in this container, started first; the measured client after lead s
        pre = ''
        if bg:
            benvs = ' '.join(f'{k}={json.dumps(v)}' for k, v in {**e, **bg[1]}.items())
            pre = f'env {benvs} {BIN} {bg[0]} & B=$!; '
        script = (f'export HOME={HOME}; cd {HOME} && {pre}sleep {lead}; env {envs} {BIN} {args}; X=$?; '
                  + ('wait $B; ' if bg else '') + 'exit $X')
    return {'apiVersion': 'v1', 'kind': 'Pod', 'metadata': {'name': name, 'namespace': NS, 'labels': {'app': name}},
            'spec': {'terminationGracePeriodSeconds': 5, 'restartPolicy': restart, **PLACE,
                     'containers': [{'name': 'main', 'image': 'docker.io/library/redis:alpine',
                                     'command': ['chroot', '/host', '/bin/bash', '-c',
                                                 'ulimit -l unlimited && exec /usr/bin/setpriv --reuid=1002 --regid=1002 '
                                                 '--init-groups /bin/bash -c "$0"', script],
                                     'securityContext': {'privileged': True},
                                     'resources': {'requests': {'cpu': '100m', 'memory': '64Mi'}},
                                     'volumeMounts': [{'name': 'host', 'mountPath': '/host'}]}],
                     'volumes': [{'name': 'host', 'hostPath': {'path': '/'}}],
                     **({'serviceAccountName': sa} if sa else {})}}


def workload_pid(role, workload):
    """The rpc-size process of this role whose DPUMESH_WORKLOAD is workload (a pod may run a load client too)."""
    for pid in R.sh(f"pgrep -f -- '-role {role}' || true", check=False).split():
        try:
            if f'DPUMESH_WORKLOAD={workload}'.encode() in open(f'/proc/{pid}/environ', 'rb').read().split(b'\0'):
                return pid
        except OSError:
            pass
    return ''


def host_quiet(limit=float(os.environ.get('RPC_QUIET_CORES', '1.5')), tries=60):
    """Before a configuration (2026-11-05): no boutique namespace left (an OB teardown keeps cores awake and makes TCP
    hops faster) and jet2 busy below limit cores over 5 s; waits up to tries x 5 s, then goes on and says so."""
    def busy():
        def rd():
            v = [int(x) for x in open('/proc/stat').readline().split()[1:]]
            return sum(v) - v[3] - v[4], sum(v)
        a = rd(); time.sleep(5); b = rd()
        return (b[0] - a[0]) / (b[1] - a[1]) * os.cpu_count()
    for i in range(tries):
        ns = R.kubectl('get', 'ns', 'boutique', '--ignore-not-found', '-o', 'name', check=False).strip()
        c = busy()
        if not ns and c < limit:
            R.log(f'  host quiet: {c:.2f} busy cores, no boutique namespace' + (f' (after {i * 5} s)' if i else ''))
            return
    R.log(f'  !! host not quiet after {tries * 5} s: {c:.2f} busy cores, boutique namespace {ns or "gone"}')


def apply(*docs):
    R.kubectl('apply', '-f', '-', inp='\n---\n'.join(json.dumps(d) for d in docs))


class Sampler(threading.Thread):
    """Both pods' cgroup CPU and /proc/stat every 0.25 s; the DPU's every 2 s."""
    def __init__(self, ctrs, dpumesh):
        super().__init__(daemon=True)
        self.ctrs, self.dpumesh, self.stop, self.host, self.dpu = ctrs, dpumesh, False, [], []

    def run(self):
        last_dpu = 0
        while not self.stop:
            try:
                self.host.append(R.snap(self.ctrs))
            except Exception:
                pass
            if self.dpumesh and time.time() - last_dpu >= 2:
                last_dpu = time.time()
                try:
                    out = D.dpu('head -1 /proc/stat; nproc').split('\n')
                    v = [int(x) for x in out[0].split()[1:]]
                    self.dpu.append((time.time(), sum(v) - v[3] - v[4], sum(v), int(out[1])))
                except Exception:
                    pass
            time.sleep(0.25)


def window(samples, t0, t1):
    """The last sample at or before t0 and the first at or after t1."""
    a = max((s for s in samples if s['t'] <= t0), key=lambda s: s['t'], default=None)
    b = min((s for s in samples if s['t'] >= t1), key=lambda s: s['t'], default=None)
    return a, b


def cores(samples, dpu, ctrs, r):
    t0, t1 = r['start_ns'] / 1e9, r['end_ns'] / 1e9
    # only samples that saw every container (the client's cgroup goes as it exits)
    a, b = window([s for s in samples if all(s['cg'].get(k, {}).get('usage_usec') for k in ctrs)], t0, t1)
    if not a or not b:
        return {}
    dt = b['t'] - a['t']
    out, app, side = {}, 0.0, 0.0
    for k, v in ctrs.items():
        c = (b['cg'][k].get('usage_usec', 0) - a['cg'][k].get('usage_usec', 0)) / 1e6 / dt
        if v['role'] == 'sidecar':
            out[f"{v['pod']}/proxy"] = c
            side += c
        else:
            out[v['pod']] = c
            app += c
    host, outside = R.busy_cores(a, b)
    out.update(app=app, sidecar=side, host_busy=host, outside=outside, cpu_window_s=dt)
    da = max((d for d in dpu if d[0] <= t0), key=lambda d: d[0], default=None)
    db = min((d for d in dpu if d[0] >= t1), key=lambda d: d[0], default=None)
    if da and db and db[2] > da[2]:
        out['dpu_busy'] = (db[1] - da[1]) / (db[2] - da[2]) * db[3]
    return out


def run_cfg(res, cfg):
    dpumesh = cfg.startswith('G1')
    strawman = cfg == 'S2'
    on_dpu = dpumesh or strawman     # a DPU proxy serves the call: sample the DPU
    sidecars = {'L2': ('rpc-server', 'rpc-client'), 'L2c': ('rpc-client',)}.get(cfg, ())
    n_mesh = {'L2': 2, 'L2c': 1, 'A2': 1 + WP_REPLICAS, 'C2': 1, 'I2': 2}.get(cfg, 0)   # proxy containers: sidecars, ztunnel + waypoint, cilium-envoy
    n_app = 2
    if BG_RATE:
        n_app += 1 + (cfg == 'A2')                      # bg-server, and A2's bg-client pod
        n_mesh += {'L2': 1, 'I2': 1}.get(cfg, 0)        # bg-server's sidecar
    d = f'{res}/{cfg}'
    os.makedirs(d, exist_ok=True)
    tag = f'{cfg}-{int(time.time())}'
    R.log(f'== {cfg}')
    host_quiet()
    env = {'DPUMESH_ENABLE': '1' if dpumesh else '0'}
    if not dpumesh and os.environ.get('RPC_LIB_N0'):
        # a binary linked against libdpumesh needs the library to start, even with DPUMESH_ENABLE=0 (TCP)
        env['LD_LIBRARY_PATH'] = os.environ['RPC_LIB_N0']
    proxy = None
    if dpumesh:
        proxy = os.environ.get(f'RPC_PROXY_{cfg.split("-", 1)[1]}')
        lib = os.environ[f'RPC_LIB_{cfg.split("-", 1)[1]}']
        env['LD_LIBRARY_PATH'] = lib
        R.log('host lib:', lib, R.sh(['md5sum', f'{lib}/libdpumesh.so.6']).split()[0][:12])
    dpu_pid = tracer = None
    try:
        if strawman:
            # the capture and the redirect before the pods: the client's first connection goes to the DPU
            svcs = f'{d}/backend-services.txt'
            open(svcs, 'w').write(f"{TARGET.split(':')[0]} rpc-server\n" + (f"{BG_TARGET.split(':')[0]} bg-server\n" if BG_RATE else ''))
            R.log('host net:', R.sh([R.SUDO, 'bash', HOST_NET, 'up', svcs]).replace('\n', ';')[:400])
            R.log('dpu net:', D.dpu_sudo(f'env PORT={STRAWMAN_PORT} bash {STRAWMAN_OB}/net.sh up').replace('\n', ';')[:400])
            if STRAWMAN_IRQ_CPUS != 'none':
                R.log('dpu irq:', D.dpu_sudo(f'env PORT={STRAWMAN_PORT} bash {STRAWMAN_OB}/net.sh irq pin {STRAWMAN_IRQ_CPUS}'))
            D.dpu(f'cd {STRAWMAN_OB} && CP=mock {START_ENV} ./start.sh mocks', sudo_pw=True)
            time.sleep(1)
            started = D.dpu(f'cd {STRAWMAN_OB} && CP=mock {STRAWMAN_PROXY_ENV} {START_ENV} ./start.sh proxy {tag}', sudo_pw=True)
            R.log('dpu proxy:', started)
            import re
            m = re.search(r'proxy (\d+):', started)
            dpu_pid = m.group(1) if m else None
            if 'admin ready' not in started:
                raise RuntimeError(f'the strawman proxy is not serving: {started[-200:]}')
            if TRACE_AT:
                D.dpu_sudo("perf probe -q -d 'probe:tcp_*'", check=False)   # left by an aborted run
                for pr in TCP_PROBES:
                    D.dpu_sudo(f"perf probe -q -a '{pr}'")
                R.log('dpu probes:', D.dpu_sudo('perf probe -l', check=False).replace('\n', ' | ')[:300])
        if dpumesh:
            # the proxy binary this configuration runs (start.sh runs target/release/linkerd2-proxy)
            rel = f'{D.OB}/../linkerd2-proxy/target/release'
            src = f'{rel}/{proxy}' if proxy else f'{rel}/linkerd2-proxy.push8k'
            R.log('dpu proxy binary:', D.dpu(f'cp -a --remove-destination {src} {rel}/linkerd2-proxy && '
                                             f'md5sum {rel}/linkerd2-proxy | cut -c1-12'))
            D.dpu_sudo(f'env CPUS={IRQ_CPUS} bash {D.OB}/irq.sh pin')
            D.dpu(f'cd {D.OB} && {START_ENV} ./start.sh mocks')
            time.sleep(1)
            started = D.dpu(f'cd {D.OB} && {D.PROXY_ENV} {START_ENV} ./start.sh proxy {tag}', sudo_pw=True)
            R.log('dpu proxy:', started)
            import re
            m = re.search(r'proxy (\d+):', started)
            dpu_pid = m.group(1) if m else None
            if TRACE_AT:
                D.dpu_sudo("perf probe -q -d 'probe_linkerd2:*'", check=False)   # left by an aborted run
                for pr in PROBES:
                    D.dpu_sudo(f"perf probe -q -x {rel}/linkerd2-proxy -a '{pr}'")
                R.log('dpu probes:', D.dpu_sudo('perf probe -l', check=False).replace('\n', ' | ')[:300])
        R.kubectl('delete', 'ns', NS, '--ignore-not-found', '--wait=true', '--timeout=180s', check=False)
        R.kubectl('create', 'ns', NS)
        if cfg == 'I2':
            # Istio sidecars by namespace injection, as OB's istio group (mk.py: no annotation without OB_PROXY_WORKERS)
            R.kubectl('label', 'ns', NS, 'istio-injection=enabled')
        if cfg == 'A2':
            # the namespace in ambient mode with its waypoint (mk.py amb-waypoint), ready before any pod starts
            R.kubectl('label', 'ns', NS, 'istio.io/dataplane-mode=ambient')
            apply({'apiVersion': 'gateway.networking.k8s.io/v1', 'kind': 'Gateway',
                   'metadata': {'name': 'waypoint', 'namespace': NS, 'labels': {'istio.io/waypoint-for': 'service'}},
                   'spec': {'gatewayClassName': 'istio-waypoint',
                            'infrastructure': {'annotations': {'proxy.istio.io/config': json.dumps({'concurrency': WAYPOINT_WORKERS})}},
                            'listeners': [{'name': 'mesh', 'port': 15008, 'protocol': 'HBONE'}]}})
            R.kubectl('-n', NS, 'wait', '--for=condition=Programmed', 'gateway/waypoint', '--timeout=180s')
            R.kubectl('-n', NS, 'rollout', 'status', 'deploy/waypoint', '--timeout=180s')
            if WP_REPLICAS > 1:
                R.kubectl('-n', NS, 'scale', 'deploy/waypoint', f'--replicas={WP_REPLICAS}')
                R.kubectl('-n', NS, 'rollout', 'status', 'deploy/waypoint', '--timeout=180s')
            R.kubectl('label', '--overwrite', 'ns', NS, 'istio.io/use-waypoint=waypoint')
            R.kubectl('-n', NS, 'wait', '--for=condition=Ready', 'pod', '-l', 'gateway.networking.k8s.io/gateway-name=waypoint',
                      '--timeout=180s')
            wp = json.loads(R.kubectl('-n', NS, 'get', 'pods', '-l', 'gateway.networking.k8s.io/gateway-name=waypoint', '-o', 'json'))
            nodes = [p['spec'].get('nodeName') for p in wp['items']]
            assert nodes == ['jet2'] * WP_REPLICAS, f'waypoint pods on {nodes}'
        server_env = dict(env, DPUMESH_SERVICE=TARGET)
        docs = [pod('rpc-server', '-role server -port 9000', server_env, 0, '10.99.0.200', restart='Always')]
        if BG_RATE:
            docs.append(pod('bg-server', '-role server -port 9000', dict(env, DPUMESH_SERVICE=BG_TARGET), 0, '10.99.0.202',
                            restart='Always'))
        if cfg == 'I2':
            # start-up order only: the app starts after its sidecar is ready (no data-path setting)
            for x in docs:
                x['metadata']['annotations'] = {'proxy.istio.io/config': json.dumps(
                    {'concurrency': int(PROXY_WORKERS or 1), 'holdApplicationUntilProxyStarts': True})}
        if 'rpc-server' in sidecars:
            docs = [inject(x) for x in docs]
        if not dpumesh:
            docs.append({'apiVersion': 'v1', 'kind': 'Service', 'metadata': {'name': 'rpc-server', 'namespace': NS},
                         'spec': {'clusterIP': TARGET.split(':')[0], 'selector': {'app': 'rpc-server'},
                                  'ports': [{'name': 'grpc', 'port': 9000, 'targetPort': 9000}]}})
            if BG_RATE:
                docs.append({'apiVersion': 'v1', 'kind': 'Service', 'metadata': {'name': 'bg-server', 'namespace': NS},
                             'spec': {'clusterIP': BG_TARGET.split(':')[0], 'selector': {'app': 'bg-server'},
                                      'ports': [{'name': 'grpc', 'port': 9000, 'targetPort': 9000}]}})
        apply(*docs)
        R.kubectl('-n', NS, 'wait', '--for=condition=Ready', 'pod/rpc-server', '--timeout=180s')
        if BG_RATE:
            R.kubectl('-n', NS, 'wait', '--for=condition=Ready', 'pod/bg-server', '--timeout=180s')
        if cfg == 'C2':
            # every request to the server's port goes through jet2's Envoy (mk.py cil-l7)
            apply({'apiVersion': 'cilium.io/v2', 'kind': 'CiliumNetworkPolicy', 'metadata': {'name': 'rpc-server', 'namespace': NS},
                   'spec': {'endpointSelector': {'matchExpressions': [{'key': 'app', 'operator': 'In',
                                                                       'values': ['rpc-server', 'bg-server']}]},
                            'ingress': [{'fromEntities': ['all'],
                                         'toPorts': [{'ports': [{'port': '9000', 'protocol': 'TCP'}], 'rules': {'http': [{}]}}]}]}})
            time.sleep(5)
        time.sleep(2)
        args = (f'-role client -target {TARGET} -sizes {SIZES} -phases {PHASES} -conns {CONNS} -m {INFLIGHT} '
                f'-dur {DUR}' + (f' -rates {RATES}' if RATES else ''))
        bgargs = (f'-role client -target {BG_TARGET} -sizes {BG_SIZE} -phases rate -rates {BG_RATE} '
                  f'-conns {BG_CONNS} -m {INFLIGHT} -dur {BG_DUR}')
        bgenv = {'DPUMESH_WORKLOAD': 'bg-client', 'DPUMESH_POD_IP': '10.99.0.203'}
        if BG_RATE and cfg == 'A2':
            # its own pod and identity: ztunnel pools HBONE connections per source identity
            R.kubectl('-n', NS, 'create', 'serviceaccount', 'bg', check=False)
            apply(pod('bg-client', bgargs, dict(env, **bgenv), 1, '10.99.0.203', sa='bg'))
            R.kubectl('-n', NS, 'wait', '--for=condition=Ready', 'pod/bg-client', '--timeout=180s')
            client = pod('rpc-client', args, env, 1, '10.99.0.201', lead=BG_LEAD)
        elif BG_RATE:
            client = pod('rpc-client', args, env, 1, '10.99.0.201', bg=(bgargs, bgenv), lead=BG_LEAD)
        else:
            client = pod('rpc-client', args, env, 1, '10.99.0.201')
        if cfg == 'I2':
            client['metadata']['annotations'] = {'proxy.istio.io/config': json.dumps(
                {'concurrency': int(PROXY_WORKERS or 1), 'holdApplicationUntilProxyStarts': True})}
        apply(inject(client) if 'rpc-client' in sidecars else client)
        R.kubectl('-n', NS, 'wait', '--for=condition=Ready', 'pod/rpc-client', '--timeout=180s')
        ctrs = R.containers()
        assert len(ctrs) == n_app + n_mesh, ctrs
        assert sum(c['role'] == 'sidecar' for c in ctrs.values()) == n_mesh, ctrs
        if cfg == 'A2':
            red = {p['metadata']['name']: p['metadata'].get('annotations', {}).get('ambient.istio.io/redirection')
                   for p in json.loads(R.kubectl('-n', NS, 'get', 'pods', '-o', 'json'))['items']}
            R.log('ambient redirection:', red)
        if cfg == 'I2':
            spec = json.loads(R.kubectl('-n', NS, 'get', 'pods', '-o', 'json'))['items']
            R.log('istio sidecars:', {p['metadata']['name']: [
                (c['name'], next((a for a in c.get('args', []) if 'concurrency' in a), None))
                for c in p['spec'].get('initContainers', []) + p['spec']['containers'] if c['name'].startswith('istio')]
                for p in spec})
            wrk = {}
            for c in ctrs.values():
                if c['container'] == 'istio-proxy':
                    n = 0
                    for pid in open(f"{c['cgroup']}/cgroup.procs").read().split():
                        try:
                            n += sum(open(f'/proc/{pid}/task/{t}/comm').read().startswith('wrk:')
                                     for t in os.listdir(f'/proc/{pid}/task'))
                        except OSError:
                            pass
                    wrk[c['pod']] = n
            R.log('envoy worker threads:', wrk)
        if cfg == 'C2':
            R.log('cilium endpoints:', R.kubectl('-n', NS, 'get', 'ciliumendpoints', check=False).replace('\n', ' | '))
        podips = {p['metadata']['name']: p['status'].get('podIP')
                  for p in json.loads(R.kubectl('-n', NS, 'get', 'pods', '-o', 'json'))['items']}
        json.dump({'cfg': cfg, 'containers': ctrs, 'env': env, 'bin': BIN, 'args': args, 'pod_ips': podips,
                   'bg': {'rate': BG_RATE, 'size': BG_SIZE, 'conns': BG_CONNS, 'dur': BG_DUR, 'lead': BG_LEAD,
                          'target': BG_TARGET} if BG_RATE else None,
                   'dpu': ({'proxy_env': D.PROXY_ENV, 'ob': D.OB} if dpumesh else
                           {'proxy_env': f'CP=mock {STRAWMAN_PROXY_ENV}', 'start_env': START_ENV, 'ob': STRAWMAN_OB,
                            'irq_cpus': STRAWMAN_IRQ_CPUS,
                            'path': f'TCP/IP: host ens4f1np1 (0b:00.1) - NIC switch, hardware rule - DPU PF1 SF {STRAWMAN_PORT} (03:00.1 sf 0)'}
                           if strawman else None)},
                  open(f'{d}/meta.json', 'w'), indent=1)
        sampler = Sampler(ctrs, on_dpu)
        sampler.start()
        if PERF_AT:
            # perf for PERF_S seconds from PERF_AT after the client started (one size, one phase)
            def perf():
                time.sleep(PERF_AT)
                R.sh([R.SUDO, 'perf', 'record', '-q', '-a', '-e', 'cycles', '-F', '999', '--call-graph', 'lbr',
                      '--all-cgroups', '-o', f'{d}/perf.data', '--', 'sleep', str(PERF_S)], check=False)
            threading.Thread(target=perf, daemon=True).start()
        if TRACE_AT and dpumesh:
            pids = {r: workload_pid(r, f'rpc-{r}') for r in ('client', 'server')}
            lib = f"{env['LD_LIBRARY_PATH']}/libdpumesh.so.6"
            prog = (f'uprobe:{lib}:dmesh_post_send {{ printf("S %llu %d %d\\n", nsecs, pid, tid); }}\n'
                    f'uretprobe:{lib}:dmesh_poll_qp /(int32)retval > 0/ {{ printf("R %llu %d %d %d\\n", nsecs, pid, tid, (int32)retval); }}\n'
                    f'interval:s:{TRACE_S} {{ exit(); }}')
            def trace():
                time.sleep(TRACE_AT)
                dpu = threading.Thread(target=lambda: D.dpu_sudo(
                    f"perf record -q -a -e 'probe_linkerd2:*' -o {DPU_TRACE} -- sleep {TRACE_S}", check=False))
                dpu.start()
                out = R.sh([R.SUDO, 'bpftrace', '-e', prog], check=False)
                open(f'{d}/host_trace.txt', 'w').write(f"# pids {json.dumps(pids)}\n" + out)
                dpu.join()
            tracer = threading.Thread(target=trace, daemon=True)
            tracer.start()
        if TRACE_AT and strawman and dpu_pid:
            def trace_dpu():
                time.sleep(TRACE_AT)
                D.dpu_sudo(f"perf record -q -e 'probe:tcp_*' -p {dpu_pid} -o {DPU_TRACE} -- sleep {TRACE_S}", check=False)
            tracer = threading.Thread(target=trace_dpu, daemon=True)
            tracer.start()
        if DPUPERF_AT and on_dpu:
            def dpuperf():
                time.sleep(DPUPERF_AT)
                D.dpu_sudo(f'perf record -q -F 999 -a -o {DPU_PERF} -- sleep {DPUPERF_S}', check=False)
            perfer = threading.Thread(target=dpuperf, daemon=True)
            perfer.start()
        if WAKE_AT and dpumesh:
            pids = {r: R.sh(f"pgrep -f -- '-role {r}' | head -1").strip() for r in ('client', 'server')}
            irqs = [l.split(':')[0].strip() for l in open('/proc/interrupts') if WAKE_IRQ_PCI in l]
            lib = f"{env['LD_LIBRARY_PATH']}/libdpumesh.so.6"
            prog = (f'tracepoint:irq:irq_handler_entry /args->irq >= {min(map(int, irqs))} && args->irq <= {max(map(int, irqs))}/ '
                    f'{{ printf("I %llu %d %d\\n", nsecs, args->irq, cpu); }}\n'
                    f'uretprobe:{lib}:dmesh_poll_qp /(int32)retval > 0/ {{ printf("P %llu %d %d\\n", nsecs, pid, tid); }}\n'
                    f'interval:s:{WAKE_S} {{ exit(); }}')
            def waker():
                time.sleep(WAKE_AT)
                out = R.sh([R.SUDO, 'bpftrace', '-e', prog], check=False)
                open(f'{d}/host_wake.txt', 'w').write(f"# pids {json.dumps(pids)} irqs {min(map(int, irqs))}-{max(map(int, irqs))}\n" + out)
            wakeer = threading.Thread(target=waker, daemon=True)
            wakeer.start()
        if PSTAT_AT:
            # every process of every container (a waypoint's or cilium-envoy's Envoy is not the container's first process)
            procs = {}
            for c in ctrs.values():
                for l in open(f"{c['cgroup']}/cgroup.procs"):
                    procs[l.strip()] = f"{c['pod']}/{c['container']}"
            json.dump(procs, open(f'{d}/pstat_pids.json', 'w'))
            hpids = ','.join(procs)
            def pstat():
                time.sleep(PSTAT_AT)
                th = None
                if dpumesh and dpu_pid:
                    def dpu_stat():
                        open(f'{d}/dpu_pstat.txt', 'w').write(D.dpu_sudo(
                            f'perf stat -e cycles,instructions --per-thread -p {dpu_pid} -- sleep {PSTAT_S}', check=False))
                    th = threading.Thread(target=dpu_stat, daemon=True)
                    th.start()
                R.sh([R.SUDO, 'perf', 'stat', '-e', 'cycles,instructions', '--per-thread', '-p', hpids, '-o',
                      f'{d}/host_pstat.txt', '--', 'sleep', str(PSTAT_S)], check=False)
                if th:
                    th.join(timeout=60)
            pstater = threading.Thread(target=pstat, daemon=True)
            pstater.start()
        if TCPTRACE_AT and not dpumesh:
            ids = {str(c['cgid']): f"{c['pod']}/{c['container']}" for c in ctrs.values()}
            filt = ' || '.join(f'cgroup == {i}' for i in ids)
            # S/R time cgroup tid bytes local-port remote-port (the socket names the peer of each event)
            port = '$sk->__sk_common.skc_num, (($d & 0xff) << 8) | (($d >> 8) & 0xff)'
            prog = (f'kprobe:tcp_sendmsg /{filt}/ {{ $sk = (struct sock *)arg0; $d = $sk->__sk_common.skc_dport; '
                    f'printf("S %llu %llu %d %d %d %d %d %s %s\\n", nsecs, cgroup, tid, arg2, {port}, pid, '
                    f'ntop($sk->__sk_common.skc_rcv_saddr), ntop($sk->__sk_common.skc_daddr)); }}\n'
                    f'kprobe:tcp_recvmsg /{filt}/ {{ @sk[tid] = arg0; }}\n'
                    f'kretprobe:tcp_recvmsg /@sk[tid]/ {{ $sk = (struct sock *)@sk[tid]; $r = (int32)retval; '
                    f'if ($r > 0) {{ $d = $sk->__sk_common.skc_dport; '
                    f'printf("R %llu %llu %d %d %d %d %d %s %s\\n", nsecs, cgroup, tid, $r, {port}, pid, '
                    f'ntop($sk->__sk_common.skc_rcv_saddr), ntop($sk->__sk_common.skc_daddr)); }} delete(@sk[tid]); }}\n'
                    f'interval:s:{TCPTRACE_S} {{ exit(); }}\nEND {{ clear(@sk); }}')
            def tcptrace():
                time.sleep(TCPTRACE_AT)
                out = R.sh([R.SUDO, 'bpftrace', '-e', prog], check=False)
                open(f'{d}/host_tcp.txt', 'w').write(f"# cgroups {json.dumps(ids)}\n" + out)
            tcptracer = threading.Thread(target=tcptrace, daemon=True)
            tcptracer.start()
        if BPF_AT:
            # sleeps per cgroup, and (DPUMesh) native polls: empty or not, and events
            prog = r'''
tracepoint:sched:sched_switch /args->prev_state != 0/ { @sleeps[cgroup] = count(); }
tracepoint:raw_syscalls:sys_enter { @sys[cgroup, args->id] = count(); }
''' + (r'''
uretprobe:LIB:dmesh_poll_qp { $r = (int32)retval; if ($r > 0) { @polls_work[cgroup] = count(); @events[cgroup] = sum($r); } else { @polls_empty[cgroup] = count(); } }
uprobe:LIB:dmesh_native_submit { @submits[cgroup] = count(); }
uprobe:LIB:dmesh_release_rx_buffer { @releases[cgroup] = count(); }
'''.replace('LIB', f"{env['LD_LIBRARY_PATH']}/libdpumesh.so.6") if dpumesh else '') + f'interval:s:{BPF_S} {{ exit(); }}'
            def bpf():
                time.sleep(BPF_AT)
                open(f'{d}/bpf.json', 'w').write(R.sh([R.SUDO, 'bpftrace', '-f', 'json', '-e', prog], check=False))
            threading.Thread(target=bpf, daemon=True).start()
        t = time.time()
        while time.time() - t < 3600:
            phase = R.kubectl('-n', NS, 'get', 'pod', 'rpc-client', '-o', 'jsonpath={.status.phase}', check=False)
            if phase in ('Succeeded', 'Failed'):
                break
            # a sidecar that is not a native sidecar keeps the pod Running after the client exits
            if R.kubectl('-n', NS, 'get', 'pod', 'rpc-client', '-o',
                         'jsonpath={.status.containerStatuses[?(@.name=="main")].state.terminated.reason}', check=False):
                phase = 'Succeeded' if 'RPC_SIZE_DONE' in R.kubectl('-n', NS, 'logs', 'rpc-client', '-c', 'main', check=False) else 'Failed'
                break
            time.sleep(2)
        sampler.stop = True
        sampler.join()
        log = R.kubectl('-n', NS, 'logs', 'rpc-client', '-c', 'main', check=False)
        open(f'{d}/client.log', 'w').write(log)
        open(f'{d}/server.log', 'w').write(R.kubectl('-n', NS, 'logs', 'rpc-server', '-c', 'main', check=False))
        for p in sidecars:
            open(f'{d}/{p}-proxy.log', 'w').write(R.kubectl('-n', NS, 'logs', p, '-c', 'linkerd-proxy', check=False))
        if cfg == 'I2':
            for p in ('rpc-server', 'rpc-client'):
                open(f'{d}/{p}-proxy.log', 'w').write(R.kubectl('-n', NS, 'logs', p, '-c', 'istio-proxy', check=False))
        results = []
        for line in log.splitlines():
            if line.startswith('RESULT_JSON '):
                r = json.loads(line.split(' ', 1)[1])
                r.update(cfg=cfg, **cores(sampler.host, sampler.dpu, ctrs, r))
                if r.get('rps'):
                    r['app_us_per_call'] = r.get('app', 0) * 1e6 / r['rps']
                results.append(r)
                if r.get('rps'):
                    r['sidecar_us_per_call'] = r.get('sidecar', 0) * 1e6 / r['rps']
                R.log(f"  {r['phase']:7s} {r['size']:>8d} B: {r['rps']:8.0f} calls/s {r['gbps_each_way']:6.2f} Gbps "
                      f"p50 {r['p50_us']:8.0f} p99 {r['p99_us']:8.0f} us err {r['errors']} | app {r.get('app', 0):5.2f} "
                      f"({r.get('app_us_per_call', 0):6.1f} us/call) sidecar {r.get('sidecar', 0):5.2f} "
                      f"({r.get('sidecar_us_per_call', 0):6.1f} us/call) dpu {r.get('dpu_busy', 0):5.2f}")
        json.dump(results, open(f'{d}/results.json', 'w'), indent=1)
        if TCPTRACE_AT and not dpumesh:
            tcptracer.join(timeout=60)
        if PSTAT_AT:
            pstater.join(timeout=60)
        if DPUPERF_AT and on_dpu:
            perfer.join(timeout=60)
            open(f'{d}/dpu_perf_threads.txt', 'w').write(D.dpu_sudo(
                f'perf report -i {DPU_PERF} --stdio --no-children -s pid 2>/dev/null | head -60', check=False))
            open(f'{d}/dpu_perf_syms.txt', 'w').write(D.dpu_sudo(
                f'perf report -i {DPU_PERF} --stdio --no-children -s pid,dso,sym 2>/dev/null', check=False))
            D.dpu_sudo(f'rm -f {DPU_PERF} {DPU_PERF}.old', check=False)
        if WAKE_AT and dpumesh:
            wakeer.join(timeout=60)
        if TRACE_AT and on_dpu and tracer:
            tracer.join(timeout=60)
            open(f'{d}/dpu_trace.txt', 'w').write(D.dpu_sudo(
                f'perf script -i {DPU_TRACE} -F tid,cpu,time,event,trace 2>/dev/null', check=False))
        import gzip
        with gzip.open(f'{d}/samples.json.gz', 'wt') as f:
            json.dump({'host': [{k: s[k] for k in ('t', 'cpu', 'online', 'cg')} for s in sampler.host],
                       'dpu': sampler.dpu}, f)
        if PERF_AT and os.path.exists(f'{d}/perf.data'):
            R.sh(f"{R.SUDO} perf script -i {d}/perf.data --no-inline -F comm,pid,tid,cpu,time,period,ip,sym,dso,cgroup "
                 f"2>/dev/null | gzip -1 > {d}/perf.txt.gz && {R.SUDO} rm -f {d}/perf.data", check=False)
        if 'RPC_SIZE_DONE' not in log or phase != 'Succeeded':
            R.log(f'!! {cfg}: client {phase}, done marker {"RPC_SIZE_DONE" in log}')
    except Exception as e:
        R.log(f'!! {cfg}: {e}')
    finally:
        R.kubectl('delete', 'ns', NS, '--ignore-not-found', '--wait=true', '--timeout=180s', check=False)
        if strawman:
            if TRACE_AT:
                R.log('dpu probes removed:', D.dpu_sudo(f"sh -c \"perf probe -q -d 'probe:tcp_*'; rm -f {DPU_TRACE}\"", check=False))
            R.log('dpu stop:', D.dpu(f'cd {STRAWMAN_OB} && CP=mock ./start.sh stop', sudo_pw=True, check=False))
            if STRAWMAN_IRQ_CPUS != 'none':
                R.log('dpu irq restore:', D.dpu_sudo(f'env PORT={STRAWMAN_PORT} bash {STRAWMAN_OB}/net.sh irq restore', check=False))
            R.log('dpu net down:', D.dpu_sudo(f'env PORT={STRAWMAN_PORT} bash {STRAWMAN_OB}/net.sh down', check=False))
            R.log('host net down:', R.sh([R.SUDO, 'bash', HOST_NET, 'down'], check=False))
            subprocess.run(['scp', '-q', f'{D.DPU}:{STRAWMAN_OB.removeprefix("~/")}/run/proxy-{tag}.log', f'{d}/proxy-{tag}.log'],
                           check=False)
        if dpumesh and TRACE_AT:
            R.log('dpu probes removed:', D.dpu_sudo(f"sh -c \"perf probe -q -d 'probe_linkerd2:*'; rm -f {DPU_TRACE}\"", check=False))
        if dpumesh:
            R.log('dpu stop:', D.dpu(f'cd {D.OB} && ./start.sh stop', sudo_pw=True, check=False))
            R.log('dpu irq restore:', D.dpu_sudo(f'bash {D.OB}/irq.sh restore', check=False))
            log = f'{d}/proxy-{tag}.log'
            subprocess.run(['scp', '-q', f'{D.DPU}:{D.OB.removeprefix("~/")}/run/proxy-{tag}.log', log], check=False)
            if os.path.exists(log):
                fc = subprocess.run([sys.executable, D.FLOW_CHECK, log], capture_output=True, text=True)
                open(f'{d}/flow_check.txt', 'w').write(fc.stdout + fc.stderr)
                R.log(f'flow_check exit {fc.returncode}:', (fc.stdout + fc.stderr).strip()[-300:])


def main():
    res = sys.argv[1]
    os.makedirs(res, exist_ok=True)
    R.LOG = f'{res}/run.log'
    cfgs = sys.argv[2].split(',')
    R.log('start rpc-size run', json.dumps({'cfgs': cfgs, 'sizes': SIZES, 'rates': RATES, 'phases': PHASES,
                                             'conns': CONNS, 'm': INFLIGHT, 'dur': DUR}))
    for cfg in cfgs:
        while R.others_running():
            R.log('  WAIT another user is running'); time.sleep(60)
        run_cfg(res, cfg)
    rel = f'{D.OB}/../linkerd2-proxy/target/release'
    # check=False: a DPU without linkerd2-proxy.push8k (reinstalled 2026-11-10) keeps the binary of the last configuration
    R.log('dpu proxy binary restored:', D.dpu(f'cp -a --remove-destination {rel}/linkerd2-proxy.push8k '
                                              f'{rel}/linkerd2-proxy && md5sum {rel}/linkerd2-proxy | cut -c1-12', check=False))
    R.log('rpc-size run done')


if __name__ == '__main__':
    main()
