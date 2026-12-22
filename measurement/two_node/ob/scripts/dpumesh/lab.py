"""Online Boutique fixture, authority publication, and isolated manifests."""
import concurrent.futures
import hashlib
import importlib.util
import json
import os
import pathlib
import shlex
import subprocess
import sys
import threading
import time
import copy
from ob_config import (bidirectional, load_config, counts_per_node, experiment_hosts, frontend_targets,
                       LOADGEN, pod_node as configured_pod_node)
from cluster import kubectl, validate_control_plane
from controller_host import local, validate_orchestrator
from pod_security import host_runtime, validate_device_isolation
from redis_fixture import REDIS_PRIMARY, is_redis_pod
from accounts import ACCOUNTS, APP_HOME, LOADGEN_HOME, K6
from bench_namespace import NAMESPACE, RUN_LABEL, owns, require_available, scope_manifest

ROOT = pathlib.Path(__file__).resolve().parent
REPO = pathlib.Path(os.environ['DMESH_OB_REPO'])
spec = importlib.util.spec_from_file_location('access', os.environ['DMESH_OB_ACCESS'])
access = importlib.util.module_from_spec(spec)
spec.loader.exec_module(access)
NS = NAMESPACE
RUN_ID = json.loads((ROOT / 'plan.json').read_text())['run_id']
if len(RUN_ID) != 32 or any(c not in '0123456789abcdef' for c in RUN_ID):
    raise ValueError('Invalid OB run ID')
RUN_SELECTOR = f'{RUN_LABEL}={RUN_ID}'
RUN_NAME = 'dpumesh-ob-sweep-' + RUN_ID
H = '/opt/' + RUN_NAME
D = ACCOUNTS['dpu_runtime_home'] + '/' + RUN_NAME
KNOBS_STATE = '/run/' + RUN_NAME + '/knobs.json'
UNIT = 'dpumesh-ob-sweep-20261202.service'
CRYPTO = 'dpumesh-ob-sweep-crypto-20261202.service'
LGROOT = LOADGEN_HOME + '/' + RUN_NAME
FORK = APP_HOME + '/microservices-demo'
HOST_BUILD = os.environ.get('DMESH_OB_HOST_BUILD', '/opt/dpumesh-sf')
DPU_RUNTIME = os.environ.get('DMESH_OB_DPU_RUNTIME', '/opt/dpumesh-sf-runtime')
BINARY_CACHE = '/opt/dpumesh-ob-binary-cache/v1'
FUNCTION_DRIVER = 'function.dpumesh.io'
FUNCTION_CLASS = 'sf.dpumesh.io'
CONFIG_PATH = pathlib.Path(os.environ.get('DMESH_OB_CONFIG',
    str(ROOT / 'config.yaml' if (ROOT / 'config.yaml').exists() else REPO / 'measurement/two_node/ob/config_inter.yaml')))
CONFIG = load_config(CONFIG_PATH)
RECOMMENDATION_TIMING = CONFIG.get('experiment', {}).get('statistics', {}).get('recommendation_timing', False)
HOSTS = experiment_hosts(CONFIG)
DPUS = tuple(n + "dpu" for n in HOSTS)
DPU_PEER_IP = {'jet1dpu': '10.78.17.2', 'jet2dpu': '10.78.17.1'}
POOL_LINES = ["node_pool=jet1,jet2,15,1"] if len(HOSTS) == 2 else []
if POOL_LINES and bidirectional(CONFIG):
    POOL_LINES[0] += ',bidirectional'
PODS_PER_NODE = counts_per_node(CONFIG)
POD_COUNT = sum(PODS_PER_NODE.values())
SF_REQUIRED = counts_per_node(CONFIG, sf=True)
_publication_lock = threading.Lock()
_publication_stop = threading.Event()
_publication_thread = None
_publication_error = []
_publication_nodes = None


def save(name, value):
    path = ROOT / name
    path.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(value, (dict, list)):
        value = json.dumps(value, indent=2) + '\n'
    path.write_bytes(value if isinstance(value, bytes) else value.encode())


def run(node, command, **kw):
    if node not in HOSTS + DPUS:
        raise ValueError(f'{node} is outside the configured experiment hosts')
    return access.remote(node, command, **kw).decode()


def binary_cache(node, action, **args):
    data = args.pop('data', None)
    command = shlex.join(['python3', '-c', (ROOT / 'binary_cache.py').read_text(),
                          json.dumps(dict(action=action, **args))])
    return json.loads(run(node, command, data=data, timeout=180))


def check_host_smt():
    helper = REPO / 'measurement/two_node/ob/scripts/dpumesh/host_smt.py'
    for node in HOSTS:
        run(node, 'python3 - check', data=helper.read_bytes())


def put(node, path, value, mode=0o644):
    if isinstance(value, str): value = value.encode()
    return access.remote(node, 'mkdir -p ' + shlex.quote(str(pathlib.PurePosixPath(path).parent)) +
                         '; cat > ' + shlex.quote(path) + '; chmod ' + oct(mode)[2:] + ' ' + shlex.quote(path), data=value)


def kube(*args, data=None, **kw):
    return kubectl(lg, *args, data=data or b'', **kw)


def kjson(*args):
    return json.loads(kube(*args, '-o', 'json'))


def run_items(kind):
    return kjson('get', kind, '-n', NS, '-l', RUN_SELECTOR)['items']


def lg(command, timeout=120, **kwargs):
    return local(command, timeout=timeout, **kwargs)


def parallel(fn, values):
    with concurrent.futures.ThreadPoolExecutor(len(values)) as pool:
        return list(pool.map(fn, values))


def ready():
    command = ("curl --connect-timeout 2 --max-time 5 -s -o /dev/null "
               "-w '%{http_code}' http://127.0.0.1:17191/ready")
    for node in DPUS:
        for _ in range(2):
            check_publication()
            try:
                # Allow for SSH setup as well as the remote curl deadline.
                status = run(node, command, check=False, timeout=20).strip()
            except subprocess.TimeoutExpired:
                status = ''
            if status:
                break
        else:
            raise RuntimeError(f'{node}: no HTTP status received after two DPU readiness checks over SSH')
        if status != '200':
            return False
    check_publication()
    return True


def require_ready():
    if not ready():
        raise RuntimeError('DPU transport is not ready; refusing to start a timed point')
    return True


def logs(phase):
    for node in DPUS:
        invocation = run(node, 'systemctl show ' + UNIT + ' -p InvocationID --value', check=False).strip()
        def valid(value):
            return len(value) == 32 and value != '0' * 32 and all(c in '0123456789abcdef' for c in value)
        if not valid(invocation):
            state = ROOT / 'state.json'
            invocation = json.loads(state.read_text()).get('runtime_invocations', {}).get(node, '') if state.exists() else ''
        if valid(invocation):
            save(phase + '-' + node + '-invocation.txt', invocation + '\n')
            command = 'journalctl _SYSTEMD_INVOCATION_ID=' + invocation + ' --no-pager -o cat'
        else:
            save(phase + '-' + node + '-log-error.txt', 'No runtime InvocationID; refusing unfiltered journal collection\n')
            continue
        save(phase + '-' + node + '.log', run(node, command, timeout=60))


def pod_node(name):
    return configured_pod_node(CONFIG, name)


def render():
    generator = REPO / 'measurement/two_node/ob/scripts/k8sob/gen.py'
    output = subprocess.check_output([sys.executable, str(generator), 'tcp', '--config', str(CONFIG_PATH)], text=True,
                                     env=dict(os.environ, DMESH_OB_ACCOUNTS=str(ROOT / 'accounts.json')))
    docs = [json.loads(part) for part in output.split('\n---\n') if part.strip()]
    port_of = {d['spec']['selector']['app']: d['spec']['ports'][0]['port'] for d in docs
               if d['kind'] == 'Service' and not d['metadata']['name'].startswith('frontend-')}
    native = []
    for doc in docs:
        doc['metadata']['namespace'] = NS
        if doc['kind'] == 'Service':
            if doc['metadata']['name'].startswith('frontend-'):
                doc['spec']['type'] = 'NodePort'
                doc['spec']['ports'][0]['nodePort'] = 30390 + int(doc['metadata']['name'].rsplit('-', 1)[1])
            for port in doc['spec']['ports']:
                if port['name'] == 'grpc': port['appProtocol'] = 'kubernetes.io/h2c'
            continue
        if doc['kind'] != 'Pod': continue
        name = doc['metadata']['name']
        app = doc['metadata']['labels']['app']
        frontend = name.startswith('frontend-')
        recommendation = name.startswith('recommendationservice-')
        doc['spec']['nodeSelector'] = {'kubernetes.io/hostname': pod_node(name)}
        doc['metadata'].setdefault('annotations', {}).update({'linkerd.io/inject': 'disabled', 'sidecar.istio.io/inject': 'false'})
        if is_redis_pod(name): continue
        native.append(name)
        container = doc['spec']['containers'][0]
        script = container['command'][-1]
        prefix, old = script.split(' && exec env ', 1)
        tokens = shlex.split(old)
        values = {}
        while tokens and '=' in tokens[0]:
            key, value = tokens.pop(0).split('=', 1)
            values[key] = value
        values.pop('DPUMESH_SERVICE', None)
        values.pop('DPUMESH_POD_IP', None)
        values.pop('DPUMESH_PCI_ADDR', None)
        values.pop('DPUMESH_DEV', None)  # injected by DRA/CDI, never choose another Pod's SF
        values.update(DPUMESH_ENABLE='1', DPUMESH_SERVER='DPUMesh0',
                      DPUMESH_SERVICE_NAME=name, DPUMESH_BACKEND_MAX='32',
                      LD_LIBRARY_PATH=H + '/lib:' + H + '/grpc:/opt/mellanox/doca/lib/x86_64-linux-gnu:/opt/mellanox/flexio/lib',
                      DPUMESH_STREAM_LIBRARY=H + '/grpc/libdpumesh_stream.so')
        if not frontend: values['DPUMESH_PORT'] = str(port_of[app])
        for index, token in enumerate(tokens):
            if token.startswith(FORK + '/dpumesh/.build/bin/'):
                tokens[index] = H + '/bin/' + token.rsplit('/', 1)[1]
        if RECOMMENDATION_TIMING and (frontend or recommendation):
            values['OB_RECOMMENDATION_TIMING_NODE'] = pod_node(name)
        if RECOMMENDATION_TIMING and recommendation:
            # Keep the application directory first, then make the probe importable.
            tokens[-1:] = [
                '-c', 'import os, runpy, sys; sys.path.insert(1, os.path.dirname(sys.argv[1])); '
                      'runpy.run_path(sys.argv[1], run_name="__main__")',
                H + '/recommendation_server.py',
            ]
        # Downward API value survives chroot/setpriv. Legacy synthetic Pod IPs
        # and Service-VIP listeners must not overwrite the registered Pod IP.
        container['env'] = [{'name': 'DPUMESH_POD_IP', 'valueFrom': {'fieldRef': {'fieldPath': 'status.podIP'}}}]
        service = 'DPUMESH_SERVICE="$DPUMESH_POD_IP:' + str(port_of[app]) + '" ' if not frontend else ''
        script = ('while [ ! -f ' + H + '/startup-release ]; do sleep 0.2; done; ' + prefix + ' && test -n "$DPUMESH_DEV" && exec env -u DPUMESH_PCI_ADDR '
                  '-u DPUMESH_REGISTRATION_SOCKET ' + service +
                  shlex.join([k + '=' + v for k, v in values.items()] + tokens))
        # Keep the host-built runtimes and the original UID, but preserve the
        # container device namespace where DRA/CDI installs its allocated SF.
        # Root only raises memlock and drops to the existing application UID.
        # Privileged containers would expose other Pods' SF devices as well.
        container['command'][-1] = script
        host_runtime(doc, extra_paths=(H, BINARY_CACHE))
        for kind in ('requests', 'limits'):
            container['resources'].get(kind, {}).pop('dpumesh.io/channel', None)
        container['resources']['claims'] = [{'name': 'sf'}]
        doc['spec']['resourceClaims'] = [{'name': 'sf', 'resourceClaimTemplateName': 'sf'}]
        doc['spec']['automountServiceAccountToken'] = False
    assert len([d for d in docs if d['kind'] == 'Pod']) == POD_COUNT
    assert len(native) == sum(SF_REQUIRED.values())
    validate_device_isolation([d for d in docs if d['kind'] == 'Pod'], sf=True)
    # Reject unsupported node-pool request directions before remote setup.
    sys.path.insert(0, str(REPO))
    from control.controller.dpumesh_controller import validate_call_graph
    services = [d for d in docs if d['kind'] == 'Service']
    pods = copy.deepcopy([d for d in docs if d['kind'] == 'Pod'])
    for pod in pods:
        pod['spec']['nodeName'] = pod_node(pod['metadata']['name'])
    graph = ROOT / 'call-graph.csv'
    graph.write_text(call_graph(pods, services))
    validate_call_graph(graph if POOL_LINES else None, POOL_LINES, pods, services)
    docs.insert(0, {'apiVersion': 'resource.k8s.io/v1', 'kind': 'ResourceClaimTemplate',
                   'metadata': {'name': 'sf', 'namespace': NS},
                   'spec': {'spec': {'devices': {'requests': [
                       {'name': 'sf', 'exactly': {'deviceClassName': FUNCTION_CLASS}}]}}}})
    scope_manifest(docs, RUN_ID)
    result = dict(apiVersion='v1', kind='List', items=docs)
    save('manifest-rdma.json', result)
    return result


def targets():
    return frontend_targets(sorted(run_items('services'), key=lambda s: s['metadata']['name']), CONFIG)


def call_graph(pods, services):
    # Use the same VIPs the rendered apps dial. Replicated shared services
    # have node-specific selectors, which the controller uses to check edges.
    by_app = {s['spec']['selector']['app']: s['metadata']['name'] for s in services}
    by_address = {f"{s['spec']['clusterIP']}:{s['spec']['ports'][0]['port']}": s['metadata']['name']
                  for s in services}
    edges = set()
    for pod in pods:
        source = by_app.get(pod['metadata']['labels']['app'])
        if source is None or is_redis_pod(pod['metadata']['name']):
            continue
        script = pod['spec']['containers'][0]['command'][-1]
        env = script.split(' && exec env ', 1)[1]
        for token in shlex.split(env):
            key, _, value = token.partition('=')
            if key.endswith('_SERVICE_ADDR'):
                edges.update((source, by_address[addr]) for addr in value.split(',') if addr in by_address)
    return ''.join(f'{NS}/{a},{NS}/{b}\n' for a, b in sorted(edges))


def publish(generation=None):
    with _publication_lock:
        return _publish(generation)


def _publish(generation=None):
    global _publication_nodes
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    sys.path.insert(0, str(REPO))
    from control.controller.dpumesh_controller import build_body, sign_document, validate_call_graph
    keypath = pathlib.Path(os.environ['DMESH_OB_ACCESS']).parent / 'signer.seed'
    if not keypath.exists():
        key = Ed25519PrivateKey.generate()
        keypath.write_bytes(key.private_bytes(serialization.Encoding.Raw, serialization.PrivateFormat.Raw, serialization.NoEncryption()))
        keypath.chmod(0o600)
    key = Ed25519PrivateKey.from_private_bytes(keypath.read_bytes())
    public = key.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
    services = run_items('services')
    pods = run_items('pods')
    service_uids = {service['metadata']['uid'] for service in services}
    slices = [slice_ for slice_ in kjson('get', 'endpointslices', '-n', NS)['items']
              if any(owner['kind'] == 'Service' and owner['uid'] in service_uids
                     for owner in slice_['metadata'].get('ownerReferences', []))]
    claims = run_items('resourceclaims.resource.k8s.io')
    # Static DPU identities stay fixed for one sweep. The publication lock
    # serializes the initial load with both scheduled and explicit publishes.
    if _publication_nodes is None:
        _publication_nodes = [f'node={host},{DPU_PEER_IP[host + "dpu"]}:47900,'
                              + run(host + 'dpu', 'cat /etc/dpumesh/node-static.pub').strip()
                              for host in HOSTS]
    graph = ROOT / 'call-graph.csv'
    graph.write_text(call_graph(pods, services))
    validate_call_graph(graph if POOL_LINES else None, POOL_LINES, pods, services)
    # Claims must be published even before Pod IPs exist: NodePrepareResources
    # waits for FUNCTION_READY before the container can start.
    generation = max(time.time_ns(), generation or 0)
    body = build_body(generation, _publication_nodes, pods, services, slices, [], node_pool=True, claims=claims) + ''.join(line + '\n' for line in POOL_LINES)
    record_path = ROOT / 'topology-records.txt'
    records = body.partition('\n')[2]
    if record_path.exists() and record_path.read_text() == records:
        return
    doc = sign_document(body, 'ob-20261202', keypath.read_bytes())
    manifest = {'schema_version': 2, 'generation': generation, 'workers': 15, 'services': {}}
    for svc in services:
        name = svc['metadata']['name']
        if name.startswith('frontend-') or name == REDIS_PRIMARY: continue
        port = svc['spec']['ports'][0]['port']
        endpoints = [{'id': p['metadata']['uid'], 'dma': p['status']['podIP'] + ':' + str(port), 'worker': 0, 'enabled': True}
                     for p in pods if p['metadata']['labels'].get('app') == name and p.get('status', {}).get('podIP')]
        manifest['services'][name] = dict(vip=svc['spec']['clusterIP'], port=port,
                                         discovery=name + '.dmesh:' + str(port), endpoints=endpoints)
    for node in DPUS:
        put(node, D + '/controller.keys/ob-20261202.key', public, 0o400)
        put(node, D + '/topology.next', doc)
        run(node, 'mv ' + D + '/topology.next ' + D + '/topology.v1')
        put(node, D + '/routes.next', json.dumps(manifest))
        run(node, 'mv ' + D + '/routes.next ' + D + '/routes.json')
    save('topology.v1', doc)
    save('routes.json', manifest)
    record_path.write_text(records)


def check_publication():
    if _publication_error:
        raise RuntimeError('SF topology publisher failed') from _publication_error[0]


def start_publication():
    global _publication_thread
    if _publication_thread is not None:
        raise RuntimeError('topology publisher already started')
    def loop():
        while not _publication_stop.is_set():
            try:
                publish()
            except Exception as error:
                _publication_error.append(error)
                save('publication-error.txt', str(error))
                return
            _publication_stop.wait(1)
    _publication_thread = threading.Thread(target=loop, name='sf-topology', daemon=True)
    _publication_thread.start()


def stop_publication():
    _publication_stop.set()
    if _publication_thread is not None:
        _publication_thread.join(timeout=30)
        if _publication_thread.is_alive():
            raise RuntimeError('SF topology publisher did not stop')
