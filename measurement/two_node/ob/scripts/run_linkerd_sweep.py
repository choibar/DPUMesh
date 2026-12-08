#!/usr/bin/env python3
"""Prepare/run YAML-configured Online Boutique TCP mesh baselines."""
import argparse
import concurrent.futures
import importlib.util
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import time
import traceback

import yaml

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[3]
sys.path.insert(0, str(HERE / 'dpumesh'))
from ob_config import load_config, counts_per_node, experiment_hosts, frontend_targets, LOADGEN
from cluster import kubectl, validate_control_plane, CONTROL_PLANE, API_ENDPOINT
from controller_host import local, validate_orchestrator, ORCHESTRATOR
from experiment_config import measurement_options, plan_options, resolve_experiment
from network import load_network, validate_network
from cpu_summary import node_summary
from pod_security import validate_device_isolation, verify_devices
from accounts import ACCOUNTS, APP_HOME, K6
from bench_namespace import NAMESPACE, RUN_LABEL, owns, require_available, scope_manifest
import baseline_mesh
from uuid import uuid4


class Sweep:
    def __init__(self, args):
        self.args = args
        self.root = args.output.resolve()
        self.config = load_config(args.config)
        options = plan_options(resolve_experiment(self.config))
        self.timing = measurement_options(options)
        self.mesh = args.mesh
        self.rates = args.rates or (options['rates'] if self.mesh != 'linkerd' else
                                   [100, 250, 500, 1000, 2000, 3000, 4000, 5000])
        self.proxy_metrics = self.mesh == 'linkerd' and not args.no_proxy_metrics
        self.network = load_network(HERE / 'cluster/network.yaml')
        self.ns = NAMESPACE
        self.run_id = uuid4().hex
        self.selector = f'{RUN_LABEL}={self.run_id}'
        self.run_name = 'ob-' + self.mesh + '-' + self.run_id
        self.remote_dir = '/tmp/' + self.run_name
        self.nodes = experiment_hosts(self.config)
        self.created = False
        self.knobs = []
        self.load_pids = []
        self.remote_dirs = []

    def save(self, name, value):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        if not isinstance(value, (str, bytes)):
            value = json.dumps(value, indent=2) + '\n'
        path.write_bytes(value if isinstance(value, bytes) else value.encode())

    def run(self, node, command, data=b'', timeout=60, check=True):
        if node not in self.nodes:
            raise ValueError(f'{node} is outside the configured experiment hosts')
        return self.access.remote(node, command, data=data, timeout=timeout, check=check).decode()

    def kube(self, *args, **kwargs):
        return kubectl(self.lg, *args, **kwargs)

    def kj(self, *args):
        return json.loads(self.kube(*args, '-o', 'json'))

    def lg(self, command, **kwargs):
        return local(command, **kwargs)

    def put(self, node, filename, data):
        command = 'cat > ' + shlex.quote(self.remote_dir + '/' + filename)
        return (self.lg(command, data=data) if node == 'loadgen' else self.run(node, command, data=data))

    def journal(self, stage):
        self.save('state.json', dict(stage=stage, namespace=self.ns, run_id=self.run_id, created=self.created,
                  knobs=self.knobs, load_pids=self.load_pids, remote_dirs=self.remote_dirs))

    def workers(self, pod):
        if pod['metadata']['name'].startswith('frontend-'):
            return self.args.frontend_proxy_workers or self.args.proxy_workers
        return self.args.proxy_workers

    def prepare_local(self):
        self.root.mkdir(parents=True, exist_ok=False)
        self.save('config.yaml', yaml.safe_dump(self.config, sort_keys=False))
        self.save('network.yaml', yaml.safe_dump(self.network, sort_keys=False))
        for name in ('nodesnap.py', 'knobs.py', 'workload.js', 'load.py', 'accounts.py',
                     'experiment_config.py', 'k6_interval_stats.py'):
            shutil.copy2(HERE / 'dpumesh' / name, self.root / name)
        self.save('accounts.json', ACCOUNTS)
        shutil.copy2(HERE / 'overhead/boutique.js', self.root / 'boutique.js')
        shutil.copy2(HERE / 'linkerd_collect.py', self.root / 'collect.py')
        shutil.copy2(Path(__file__), self.root / 'driver-source.py')
        shutil.copy2(HERE / 'baseline_mesh.py', self.root / 'baseline_mesh.py')
        shutil.copy2(HERE / 'dpumesh/network.py', self.root / 'network.py')
        shutil.copy2(HERE / 'dpumesh/controller_host.py', self.root / 'controller_host.py')
        shutil.copy2(HERE / 'dpumesh/ssh_access.py', self.root / 'ssh_access.py')
        # Namespace each saved CPU-state file; never overwrite another run's snapshot.
        knobs = (self.root / 'knobs.py').read_text().replace('/run/dpumesh-ob-sweep-20261202/', '/run/' + self.run_name + '/')
        self.save('knobs.py', knobs)
        mode, grpc, policy = baseline_mesh.MODES[self.mesh]
        has_proxy = self.mesh in baseline_mesh.PROXIES
        plan = dict(mode=mode, mesh=self.mesh, hosts=self.nodes, loadgen=LOADGEN, orchestrator=ORCHESTRATOR,
                    network=self.network,
                    control_plane=CONTROL_PLANE, api_endpoint=API_ENDPOINT,
                    experiment='intra-node' if len(self.nodes) == 1 else 'inter-node', config=self.config, pods_per_node=counts_per_node(self.config),
                    proxy_workers=self.args.proxy_workers if has_proxy else None, host_smt='off', host_frequency_khz=2300000,
                    frontend_proxy_workers=(self.args.frontend_proxy_workers or self.args.proxy_workers) if has_proxy else None,
                    rates=self.rates, warmup_s=self.timing['warmup_s'],
                    measure_s=self.timing['measurement_s'], repetitions=1,
                    workload='Original boutique.js', grpc=grpc, policy=policy,
                    stop_fail_pct=self.args.stop_fail_pct,
                    stop='HTTP failure threshold, both latency thresholds reached during the sweep, or k6 failure',
                    namespace=self.ns, run_id=self.run_id,
                    proxy_metrics=self.proxy_metrics,
                    metrics='CPU and Linkerd counter deltas' if self.proxy_metrics else 'CPU only')
        self.save('plan.json', plan)
        output = subprocess.check_output([sys.executable, str(HERE / 'k8sob/gen.py'), 'tcp',
                                          '--config', str(self.root / 'config.yaml')], text=True,
                                         env=dict(os.environ, DMESH_OB_ACCOUNTS=str(self.root / 'accounts.json')))
        docs = [json.loads(s) for s in output.split('\n---\n') if s.strip()]
        scope_manifest(docs, self.run_id)
        baseline_mesh.configure(self.mesh, docs, self.workers)
        for doc in docs:
            if doc['kind'] == 'Service':
                if doc['metadata']['name'].startswith('frontend-'):
                    doc['spec']['type'] = 'NodePort'
                    doc['spec']['ports'][0]['nodePort'] = 30390 + int(doc['metadata']['name'].rsplit('-', 1)[1])
                elif doc['metadata']['name'] != 'redis-cart':
                    doc['spec']['ports'][0]['appProtocol'] = 'kubernetes.io/h2c'
        self.save('manifest-before-injection.json', dict(apiVersion='v1', kind='List', items=docs))
        self.policies = baseline_mesh.policies(self.mesh, docs, self.ns, self.run_id)
        if self.policies:
            self.save('mesh-policies.json', dict(apiVersion='v1', kind='List', items=self.policies))
        return docs

    def cpu_check(self, tag):
        helper = (REPO / 'measurement/two_node/ob/scripts/dpumesh/host_smt.py').read_bytes()
        for node in self.nodes:
            self.save(tag + '-' + node + '.json', self.run(node, 'python3 - check', data=helper))

    def deploy(self, docs):
        self.save('orchestrator-preflight.json', validate_orchestrator())
        spec = importlib.util.spec_from_file_location('private_access', self.args.access_module.resolve())
        self.access = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.access)
        self.save('loadgen-preflight.txt', self.lg('hostname; test -x ' + shlex.quote(K6)))
        self.save('control-plane-preflight.json', validate_control_plane(self.lg))
        self.save('mesh-preflight.json', baseline_mesh.preflight(self.mesh, self.kj, self.nodes))
        if self.policies:
            self.kube('create', '-n', self.ns, '--dry-run=server', '-f', '-',
                      data=(self.root / 'mesh-policies.json').read_bytes())
        self.save('network-preflight.json', validate_network(self.network, self.nodes, self.run, self.kube))
        self.kube('get', 'namespace', self.ns)
        require_available(self.kj, docs)
        nodes = self.kj('get', 'nodes')['items']
        self.save('initial-nodes.json', nodes)
        for node in self.nodes:
            assert any(n['metadata']['name'] == node and any(c['type'] == 'Ready' and c['status'] == 'True'
                       for c in n['status']['conditions']) for n in nodes), node + ' not Ready'
        self.save('initial-pods.json', self.kj('get', 'pods', '-A'))
        services = self.kj('get', 'svc', '-A')['items']
        ips = {s['spec'].get('clusterIP') for s in services}
        ports = {p.get('nodePort') for s in services for p in s['spec'].get('ports', [])}
        for doc in docs:
            if doc['kind'] == 'Service':
                assert doc['spec']['clusterIP'] not in ips, 'Service IP collision'
                assert all(not p.get('nodePort') or p['nodePort'] not in ports for p in doc['spec']['ports'])
        for node in (*self.nodes, 'loadgen'):
            command = 'mkdir ' + shlex.quote(self.remote_dir)
            (self.lg if node == 'loadgen' else lambda c: self.run(node, c))(command)
            self.remote_dirs.append(node)
            self.journal('preparing')
            for name in ('nodesnap.py', 'collect.py', 'load.py', 'workload.js', 'boutique.js',
                         'knobs.py', 'accounts.py', 'accounts.json', 'experiment_config.py',
                         'k6_interval_stats.py'):
                self.put(node, name, (self.root / name).read_bytes())
        for node in self.nodes:
            self.save(node + '-binary-hashes.txt', self.run(node,
                'sha256sum ' + APP_HOME + '/microservices-demo/dpumesh/.build/bin/{frontend,checkoutservice,productcatalogservice,shippingservice}'))
        self.journal('injecting')
        def inject(doc):
            if doc['kind'] != 'Pod':
                return doc
            pod = json.loads(self.kube('create', '-n', self.ns, '--dry-run=server', '-f', '-', '-o', 'json', data=json.dumps(doc)))
            proxy = baseline_mesh.pod_proxy(self.mesh, pod)
            if self.mesh == 'linkerd':
                workers = str(self.workers(pod))
                overrides = {'LINKERD2_PROXY_CORES': workers, 'LINKERD2_PROXY_CORES_MIN': workers,
                             'LINKERD2_PROXY_LOG': 'off'}
                proxy['env'] = [e for e in proxy['env'] if e['name'] not in overrides
                                and not e['name'].startswith('LINKERD2_PROXY_TRACE_')
                                and e['name'] != 'LINKERD2_PROXY_ACCESS_LOG'] + [dict(name=k, value=v) for k, v in overrides.items()]
                proxy['resources'] = {'requests': {'cpu': '100m', 'memory': '20Mi'}}
            if self.mesh == 'istio-sidecar':
                pod['metadata']['labels']['sidecar.istio.io/inject'] = 'false'
                pod['metadata']['annotations']['sidecar.istio.io/inject'] = 'false'
            for key in ('uid', 'resourceVersion', 'creationTimestamp', 'managedFields'):
                pod['metadata'].pop(key, None)
            pod.pop('status', None)
            pod['metadata']['annotations']['linkerd.io/inject'] = 'disabled'
            return pod

        # Preserve manifest order; finish every in-flight dry-run before
        # either applying the complete manifest or entering cleanup.
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            injected = list(pool.map(inject, docs))
        scope_manifest(injected, self.run_id)
        validate_device_isolation([d for d in injected if d['kind'] == 'Pod'])
        self.save('manifest.json', dict(apiVersion='v1', kind='List', items=injected))
        for node in self.nodes:
            self.knobs.append(node)
            self.journal('cpu-settings')
            self.save(node + '-knobs-applied.json', self.run(node, 'python3 ' + self.remote_dir + '/knobs.py apply'))
        self.cpu_check('cpu-before-deploy')
        self.created = True  # Creation can succeed for part of the list.
        self.journal('creating')
        if self.policies:
            self.kube('create', '-n', self.ns, '-f', '-', data=(self.root / 'mesh-policies.json').read_bytes())
        self.kube('create', '-n', self.ns, '-f', '-', data=json.dumps(dict(apiVersion='v1', kind='List', items=injected)))
        self.kube('wait', '-n', self.ns, '--for=condition=Ready', 'pods', '-l', self.selector, '--timeout=180s', timeout=190)
        if self.mesh == 'istio-ambient':
            self.kube('wait', '-n', self.ns, 'pods', '-l', self.selector, '--timeout=45s',
                      r'--for=jsonpath={.metadata.annotations.ambient\.istio\.io/redirection}=enabled', timeout=55)
        pods = self.kj('get', 'pods', '-n', self.ns, '-l', self.selector)['items']
        self.save('pods-ready.json', pods)
        expected = {p['metadata']['name']: p['spec']['nodeSelector']['kubernetes.io/hostname'] for p in docs if p['kind'] == 'Pod'}
        assert {p['metadata']['name']: p['spec']['nodeName'] for p in pods} == expected
        for p in pods:
            proxy = baseline_mesh.pod_proxy(self.mesh, p)
            if self.mesh == 'linkerd':
                proxy_env = {e['name']: e.get('value') for e in proxy['env']}
                assert proxy_env['LINKERD2_PROXY_CORES'] == str(self.workers(p))
                assert proxy_env.get('LINKERD2_PROXY_LOG') == 'off', 'Proxy tracing must be off'
                assert 'LINKERD2_PROXY_ACCESS_LOG' not in proxy_env
                assert not any(k.startswith('LINKERD2_PROXY_TRACE_') for k in proxy_env)
        self.save('device-isolation.json', verify_devices(pods, self.kube))
        self.target = frontend_targets((s for s in injected if s['kind'] == 'Service'), self.config)
        self.journal('ready')

    def inventory(self):
        pods = self.kj('get', 'pods', '-A')['items']
        specs = {n: {} for n in self.nodes}
        proxies = {n: {} for n in self.nodes}
        shared = baseline_mesh.SHARED_PROXIES.get(self.mesh)
        for pod in pods:
            node = pod['spec'].get('nodeName')
            if node not in specs: continue
            namespace = pod['metadata']['namespace']
            for c in pod.get('status', {}).get('containerStatuses', []) + pod.get('status', {}).get('initContainerStatuses', []):
                if not c.get('state', {}).get('running') or not c.get('containerID'): continue
                if owns(pod, self.run_id):
                    role = 'sidecar' if c['name'] == baseline_mesh.PROXIES.get(self.mesh) else 'app'
                    kind = 'linkerd' if role == 'sidecar' and self.mesh == 'linkerd' else c['name']
                    if self.proxy_metrics and role == 'sidecar':
                        proxies[node][pod['metadata']['name']] = pod['status']['podIP']
                else:
                    role = 'meshcp' if namespace in ('linkerd', 'istio-system', 'otel') else 'other'
                    kind = namespace
                    if shared and namespace == shared[0] and c['name'] in shared[2]:
                        if pod['metadata']['name'].startswith(shared[1] + '-'):
                            role, kind = 'sidecar', shared[1]
                specs[node][c['containerID'].split('://')[-1]] = dict(role=role, container=c['name'],
                    pod=pod['metadata']['name'], kind=kind)
        return pods, specs, proxies

    def offset(self, node):
        trials = []
        for _ in range(3):
            start = time.time()
            command = "python3 -c 'import time; print(time.time())'"
            stamp = float(self.lg(command) if node == 'loadgen' else self.run(node, command))
            end = time.time()
            trials.append((end - start, stamp - (start + end) / 2))
        return min(trials)[1]

    def point(self, rate):
        tag = 'r' + str(rate)
        warmup, duration = self.timing['warmup_s'], self.timing['measurement_s']
        self.cpu_check('before-' + tag)
        pods, specs, proxies = self.inventory()
        before = [p for p in pods if owns(p, self.run_id)]
        self.save('points/' + tag + '/pods-before.json', before)
        self.save('points/' + tag + '/containers.json', specs)
        clocks = {n: self.offset(n) for n in (*self.nodes, 'loadgen')}
        self.put('loadgen', tag + '.json', json.dumps(dict(
            tag=tag, rate=rate, target=self.target, warmup_s=warmup, measurement_s=duration,
            stats_interval_ms=self.timing['stats_interval_ms'])))
        pid = int(self.lg('cd ' + self.remote_dir + '; nohup python3 load.py ' + tag + '.json > ' + tag + '.driver.log 2>&1 < /dev/null & echo $!'))
        self.load_pids.append(pid)
        self.journal('measuring-' + tag)
        deadline = time.monotonic() + 30
        while True:
            phase = json.loads(self.lg('cat ' + self.remote_dir + '/' + tag + '.phase.json 2>/dev/null || echo "{}"'))
            if phase: break
            if time.monotonic() > deadline: raise RuntimeError('No k6 scenario-start marker')
            time.sleep(.1)
        t0 = phase['scenario_started_at'] - clocks['loadgen']
        self.put('loadgen', tag + '.pid', str(phase['pid']))
        self.save('points/' + tag + '/timing.json', dict(phase=phase, offsets=clocks))
        print(f'{tag}: {warmup}s warmup + {duration}s measurement', flush=True)

        def collect(node):
            start = t0 + warmup + clocks[node]
            request = dict(at=[start, start + duration],
                           containers=specs.get(node, {}),
                           proxies=proxies.get(node, {}),
                           nic='ens4f0np0' if node in self.nodes else None)
            if node == 'loadgen': request['pidfile'] = self.remote_dir + '/' + tag + '.pid'
            command = 'python3 ' + self.remote_dir + '/collect.py'
            timeout = warmup + duration + 20
            value = json.loads(self.lg(command, data=json.dumps(request), timeout=timeout) if node == 'loadgen'
                               else self.run(node, command, data=json.dumps(request), timeout=timeout))
            self.save('points/' + tag + '/snap-' + node + '.json', value)
            return value

        with concurrent.futures.ThreadPoolExecutor(3) as pool:
            futures = {n: pool.submit(collect, n) for n in (*self.nodes, 'loadgen')}
            deadline = time.monotonic() + warmup + duration + 30
            while time.monotonic() < deadline:
                done = json.loads(self.lg('cat ' + self.remote_dir + '/' + tag + '.done.json 2>/dev/null || echo "{}"'))
                if done: break
                time.sleep(1)
            else: raise RuntimeError('k6 did not finish')
            # Preserve the load result even if a telemetry collector failed.
            self.save('points/' + tag + '/k6.log', self.lg('cat ' + self.remote_dir + '/' + tag + '.log'))
            self.save('points/' + tag + '/done.json', done)
            if done.get('measurement_error'):
                raise RuntimeError(done['measurement_error'])
            raw = json.loads(self.lg('cat ' + self.remote_dir + '/' + tag + '.k6.json'))
            self.save('points/' + tag + '/k6.json', raw)
            if self.timing['stats_interval_ms'] and not done.get('interval_stats_error'):
                self.save('points/' + tag + '/interval-stats.csv',
                          self.lg('cat ' + self.remote_dir + '/' + tag + '.interval-stats.csv'))
            snaps = {n: f.result() for n, f in futures.items()}
        after = self.kj('get', 'pods', '-n', self.ns, '-l', self.selector)['items']
        self.save('points/' + tag + '/pods-after.json', after)
        def restarts(ps):
            return {p['metadata']['name']: {c['name']: c.get('restartCount', 0) for c in
                    p['status'].get('containerStatuses', []) + p['status'].get('initContainerStatuses', [])} for p in ps}
        nodes = {n: node_summary(snaps[n], specs.get(n, {})) for n in snaps}
        record = dict(offered_rps=rate, success_rps=raw['reqs']['count'] * (1 - raw['failed']['rate']) / duration,
                      p50_ms=raw['dur']['p(50)'], p99_ms=raw['dur']['p(99)'],
                      failed_rate=raw['failed']['rate'], dropped=(raw.get('dropped') or {}).get('count', 0),
                      restarts_changed=restarts(before) != restarts(after), nodes=nodes, k6_status=done['status'],
                      snapshot_late_s=max(abs(s['t']-s['scheduled_at']) for out in snaps.values() for s in out['snaps']),
                      metrics_errors=[dict(node=n, snapshot=i, pod=pod, error=m['error'])
                                      for n, out in snaps.items() for i, s in enumerate(out['snaps'])
                                      for pod, m in s.get('metrics', {}).items() if 'error' in m],
                      missing={n: s['missing'] for n, s in snaps.items()})
        self.save('points/' + tag + '/summary.json', record)
        self.cpu_check('after-' + tag)
        print(f'{tag}: {record["success_rps"]:.1f} RPS, p50={record["p50_ms"]:.2f}ms, p99={record["p99_ms"]:.2f}ms, '
              f'fail={record["failed_rate"]:.4f}, drop={record["dropped"]}', flush=True)
        return record

    def cleanup(self):
        errors = []
        if self.load_pids:
            try:
                code = '''import os,pathlib,signal,subprocess
for pid in PIDS:
 p=pathlib.Path('/proc')/str(pid)
 try:
  if str((p/'cwd').resolve())!=DIRECTORY or b'load.py' not in (p/'cmdline').read_bytes():continue
  subprocess.run(['pkill','-TERM','-P',str(pid)],check=False)
  os.kill(pid,signal.SIGTERM)
 except (FileNotFoundError,ProcessLookupError):pass
'''.replace('PIDS', repr(self.load_pids)).replace('DIRECTORY', repr(self.remote_dir))
                self.lg('python3 -c ' + shlex.quote(code))
            except Exception as error: errors.append(str(error))
        if self.created:
            try:
                pods = self.kj('get', 'pods', '-n', self.ns, '-l', self.selector)['items']
                self.save('final-pods.json', pods)
                self.save('final-events.json', self.kj('get', 'events', '-n', self.ns))
                for pod in pods:
                    for c in pod['spec'].get('initContainers', []) + pod['spec']['containers']:
                        self.save('logs/' + pod['metadata']['name'] + '-' + c['name'] + '.txt', self.kube(
                            'logs', '-n', self.ns, pod['metadata']['name'], '-c', c['name'], '--tail=100', check=False))
            except Exception as error: errors.append(str(error))
            try:
                resources = ['pods', 'services']
                resources.extend({'Telemetry': 'telemetries.telemetry.istio.io',
                                  'CiliumNetworkPolicy': 'ciliumnetworkpolicies.cilium.io'}[policy['kind']]
                                 for policy in self.policies)
                self.kube('delete', ','.join(resources), '-n', self.ns, '-l', self.selector,
                          '--ignore-not-found', '--wait=true', '--timeout=90s', timeout=100)
                self.created = False
            except Exception as error: errors.append(str(error))
        for node in self.knobs:
            try:
                self.save(node + '-knobs-restored.json', self.run(node, 'python3 ' + self.remote_dir + '/knobs.py restore'))
            except Exception as error: errors.append(str(error))
        if not errors:
            for node in self.remote_dirs:
                try:
                    command = 'rm -rf -- ' + shlex.quote(self.remote_dir)
                    if node == 'loadgen': self.lg(command)
                    else:
                        self.run(node, command)
                        if node in self.knobs: self.run(node, 'rm -rf -- ' + shlex.quote('/run/' + self.run_name))
                except Exception as error: errors.append(str(error))
        self.save('cleanup.json', dict(errors=errors, resources_deleted=not self.created,
                                       cpu_restored=not errors, remote_dir=self.remote_dir))
        self.journal('cleanup-failed' if errors else 'cleaned')
        if errors: raise RuntimeError(errors)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--mesh', choices=baseline_mesh.MODES, default='linkerd')
    parser.add_argument('--config', type=Path, default=HERE.parent / 'config_inter.yaml')
    parser.add_argument('--access-module', type=Path, default=HERE / 'dpumesh/ssh_access.py')
    parser.add_argument('--rates', type=int, nargs='+',
                        help='Override offered loads (new mesh modes default to the YAML rates)')
    parser.add_argument('--proxy-workers', type=int, default=1)
    parser.add_argument('--frontend-proxy-workers', type=int,
                        help='Diagnostic override only for frontend proxies; other proxies keep --proxy-workers')
    parser.add_argument('--no-proxy-metrics', action='store_true',
                        help='Skip Linkerd /metrics scrapes while retaining CPU and k6 measurements')
    parser.add_argument('--stop-fail-pct', type=float, default=5,
                        help='Stop at this HTTP failure percentage (0 means any failure; default: 5)')
    parser.add_argument('--run', action='store_true')
    args = parser.parse_args()
    if not 0 <= args.stop_fail_pct <= 100:
        parser.error('--stop-fail-pct must be between 0 and 100')
    if args.run:
        validate_orchestrator()
    if args.proxy_workers < 1 or (args.frontend_proxy_workers is not None and args.frontend_proxy_workers < 1):
        parser.error('Worker count must be positive')
    if args.rates and (args.rates != sorted(set(args.rates)) or min(args.rates) <= 0):
        parser.error('Worker count and unique ascending rates must be positive')
    sweep = Sweep(args)
    docs = sweep.prepare_local()
    if not args.run:
        print('Prepared', sweep.root, '(no remote actions)')
        return
    try:
        sweep.deploy(docs)
        # Smoke uses a complete cart/checkout session before any timed load.
        smoke = (HERE / 'dpumesh/deploy.py').read_text().split("code = r'''", 1)[1].split("'''.replace", 1)[0]
        smoke = smoke.replace('TARGETS', repr(json.dumps(sweep.target.split(','))))
        sweep.save('smoke.json', sweep.lg('python3 -c ' + shlex.quote(smoke), timeout=90))
        results = []
        hit_p50 = hit_p99 = False
        for rate in sweep.rates:
            record = sweep.point(rate)
            results.append(record)
            sweep.save('results.json', results)
            failed_rate = record['failed_rate']
            failure_limit_reached = failed_rate > 0 and failed_rate >= args.stop_fail_pct / 100
            # The report tracks each latency threshold across the whole curve.
            hit_p50 |= record['p50_ms'] >= 500
            hit_p99 |= record['p99_ms'] >= 1000
            if failure_limit_reached or (hit_p50 and hit_p99) or record['k6_status']:
                sweep.save('stop.json', dict(rate=rate, reason='Reached configured overload/error criterion'))
                break
            time.sleep(sweep.timing['between_points_s'])
    except BaseException:
        sweep.save('execution-error.txt', traceback.format_exc())
        raise
    finally:
        sweep.cleanup()


if __name__ == '__main__':
    main()
