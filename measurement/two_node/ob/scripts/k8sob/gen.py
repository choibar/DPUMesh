#!/usr/bin/env python3
"""gen.py <tcp|dpumesh> > manifest.yaml

For the shared two-node replica/placement YAML, use:
  gen.py tcp --config ../../config.yaml
The host-SF/DRA harness also consumes this TCP template. Without --config,
the historical environment-variable behavior described below is preserved.

Online Boutique as Kubernetes pods running host-built service binaries: frontend
x N_FE (default 10), productcatalog x N_CAT (4), currency x N_CUR (2),
recommendation x N_REC (5), the rest x1. With FE_RR=1 every frontend round-robins over all replicas of catalog,
currency and recommendation; otherwise frontend i calls one replica of each.
Each configuration uses the replica counts that give it the most throughput:
  tcp-nosidecar.yaml: N_FE=2 FE_RR=1 N_REC=8 N_CUR=3 gen.py tcp
  tcp-linkerd.yaml:   N_FE=6 FE_RR=1 gen.py tcp
  tcp-istio.yaml:     N_FE=4 FE_RR=1 gen.py tcp
DPUMesh uses run_dpumesh_sweep.py with the same --config YAML and host-SF/DRA.

Pods are unprivileged and mount selected host-built runtimes read-only.
Host device directories and the host root are never mounted. For DPUMesh,
use run_dpumesh_sweep.py: DRA/CDI grants each application only its own SF.
Every pod runs on NODE (default jet1, the host with the DPU), tolerating the
dpumesh.io/bench taint that keeps everything else (control planes) off it. The DPUMesh host
library comes from DPUMESH_LIB (default ~/DPUMesh-ob/build/lib, feature/grpc-all)
and opens the DOCA device itself (DPUMESH_BROKER=off).

Service targets are 10.99.<replica>.<service>:<port>. With tcp they are fixed
ClusterIPs (one Service per replica, port named grpc/http so Istio proxies them
at L7); with dpumesh they are DPUMesh service keys and the gRPC traffic goes
over DMA to the DPU proxy, each process attached to the DPU worker given by
LAYOUT (default ../dpumesh/layout10.txt). k6 reaches frontend i through the
ClusterIP 10.99.0.<100+i>:80; cart reaches Redis through 10.99.0.250:6379."""
import argparse, json, os, sys
from pathlib import Path

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('mode', choices=('tcp', 'dpumesh', 'tcp-direct'))
parser.add_argument('--config', type=Path, help='Shared OB replica/node YAML (tcp template only)')
args = parser.parse_args()
MODE = args.mode
if MODE == 'dpumesh':
    parser.error('Use run_dpumesh_sweep.py --config for isolated host-SF/DRA; legacy PF access is disabled')
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'dpumesh'))
from pod_security import host_runtime, validate_device_isolation
from accounts import APP_HOME
from bench_namespace import NAMESPACE
from redis_fixture import REDIS_PRIMARY, REDIS_REPLICA, is_redis_pod
CONFIG = None
BIDIRECTIONAL = False
if args.config:
    if MODE != 'tcp':
        parser.error('--config requires tcp; use run_dpumesh_sweep.py for host-SF/DRA')
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'dpumesh'))
    from ob_config import bidirectional, load_config, REPLICA_ENV, NODES, local_replica_indices, pod_node, replica_nodes
    CONFIG = load_config(args.config)
    BIDIRECTIONAL = bidirectional(CONFIG)
assert MODE in ('tcp', 'dpumesh', 'tcp-direct')
# tcp-direct: as tcp, but every backend Service is headless and clients dial its
# DNS name, so connections go pod to pod without kube-proxy's DNAT
DIRECT = MODE == 'tcp-direct'
TGT2NAME = {}
POD_IPS = json.load(open(os.environ['DIRECT_IPS'])) if os.environ.get('DIRECT_IPS') else {}
ONLY = set(os.environ['ONLY'].split(',')) if os.environ.get('ONLY') else None
HOME = APP_HOME
FORK = f'{HOME}/microservices-demo'
SRC = f'{FORK}/src'
OB = f'{FORK}/dpumesh/.build'
DPUMESH = f'{HOME}/DPUMesh'
DPUMESH_LIB = os.environ.get('DPUMESH_LIB') or f'{HOME}/DPUMesh-ob/build/lib'
NODE = os.environ.get('NODE', 'jet1')
PLACE = {'nodeSelector': {'kubernetes.io/hostname': NODE},
         'tolerations': [{'key': 'dpumesh.io/bench', 'operator': 'Exists', 'effect': 'NoSchedule'}]}
LAYOUT = os.environ.get('LAYOUT') or os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'dpumesh', 'layout10.txt')
if CONFIG:
    N_FE, N_CAT, N_CUR, N_REC = (len(replica_nodes(CONFIG, name)) for name in REPLICA_ENV)
    W = 15  # TCP template worker metadata is inert; host-SF render uses W15.
else:
    N_FE, N_CAT, N_CUR, N_REC, W = (int(os.environ.get(k, d)) for k, d in
                                     (('N_FE', 10), ('N_CAT', 4), ('N_CUR', 2), ('N_REC', 5), ('W', 10)))
# FE_RR=1: every frontend round-robins over all replicas of the replicated
# services (used with few frontends, so no replica sits idle)
FE_RR = CONFIG is not None or os.environ.get('FE_RR') == '1'
NS = NAMESPACE if CONFIG else 'boutique'
# OB_CPU_REQ="recommendationservice=500m,currencyservice=300m": the CPU request of the pods whose name starts
# with the key (default 100m for every service). The request sets the pod's cgroup cpu.weight, i.e. its share of a
# full host; it reserves nothing.
CPU_REQ = dict(kv.split('=', 1) for kv in os.environ.get('OB_CPU_REQ', '').split(',') if '=' in kv)


def cpu_request(name):
    return next((v for k, v in CPU_REQ.items() if name.startswith(k)), '100m')

worker = {} if CONFIG else dict(l.split() for l in open(LAYOUT) if l.strip())


def target(r, s, port):
    return f'10.99.{r}.{s}:{port}'


CART = target(1, 3, 7070)
SHIPPING = target(1, 5, 50051)
CHECKOUT = target(1, 6, 5050)
AD = target(1, 7, 9555)
EMAIL = target(1, 8, 5000)
PAYMENT = target(1, 9, 50051)
REDIS = '10.99.0.250:6379'


def sharded_targets(service_name, caller, addresses):
    if BIDIRECTIONAL:
        return addresses[:1]
    if not CONFIG:
        return addresses
    node = pod_node(CONFIG, caller)
    return [addresses[i - 1] for i in local_replica_indices(CONFIG, service_name, node)]


def shared_target(service_name, caller, address):
    if CONFIG and not BIDIRECTIONAL and len(set(replica_nodes(CONFIG, service_name))) == 2:
        node = pod_node(CONFIG, caller)
        # Shared backends keep their service octet and use one VIP per node.
        return address.replace('10.99.1.', f'10.99.{NODES.index(node) + 1}.', 1)
    return address


def placement(name):
    return {**PLACE, 'nodeSelector': {'kubernetes.io/hostname': pod_node(CONFIG, name)}} if CONFIG else PLACE


docs = []
pod_seq = [10]


def service(name, ip, port, target_port, app, proto='grpc', backend=True):
    if DIRECT and backend:
        # the pods chroot into the host and so use its resolver, which cannot
        # resolve cluster names: clients get the backend pod's IP (DIRECT_IPS,
        # filled phase by phase by deploy_direct.sh)
        TGT2NAME[f'{ip}:{port}'] = f'{POD_IPS.get(name, name)}:{port}'
        ip = 'None'
    # Istio picks the protocol from the port name: grpc and http are proxied
    # at L7 like the upstream manifests' ports; Linkerd detects it.
    docs.append({'apiVersion': 'v1', 'kind': 'Service', 'metadata': {'name': name, 'namespace': NS},
                 'spec': {'clusterIP': ip, 'selector': {'app': app},
                          'ports': [{'name': proto, 'port': port, 'targetPort': target_port}]}})


def pod(name, workdir, env, cmd, tgt=None, local_port=None, *, app=None, publish=True):
    """A service process. tgt: its service target; local_port: the port it
    listens on in dpumesh mode (in tcp mode it listens on the target port)."""
    pod_seq[0] += 1
    # the DPU worker matters only with dpumesh (the env is inert otherwise)
    k = int(worker[name] if MODE == 'dpumesh' else worker.get(name, 0)) % W
    e = {k: ','.join(TGT2NAME.get(a, a) for a in v.split(',')) for k, v in env.items()}
    e.update({'DPUMESH_ENABLE': '1' if MODE == 'dpumesh' else '0', 'DPUMESH_SERVER': f'DPUMesh{k}',
              'DPUMESH_POD_IP': f'10.99.0.{pod_seq[0]}', 'DPUMESH_WORKLOAD': name,
              'DPUMESH_BACKEND_POOL': '1', 'DPUMESH_BACKEND_MAX': '16',
              'DPUMESH_REVERSE': 'dpu-dma', 'DPUMESH_BROKER': 'off',
              'LD_LIBRARY_PATH': f'{DPUMESH_LIB}:{DPUMESH}/build/grpc:/opt/mellanox/doca/lib/x86_64-linux-gnu:/opt/mellanox/flexio/lib',
              'DISABLE_PROFILER': '1', 'ENABLE_TRACING': '0', 'DISABLE_TRACING': '1', 'DISABLE_STATS': '1',
              'HOME': HOME})
    # EXTRA_ENV="K=V,K=V": more environment for every service process
    e.update(kv.split('=', 1) for kv in os.environ.get('EXTRA_ENV', '').split(',') if '=' in kv)
    # Both OB mesh measurements disable app tracing, even if a host or
    # EXTRA_ENV previously configured an OpenTelemetry exporter.
    e.update(ENABLE_TRACING='0', DISABLE_TRACING='1',
             OTEL_TRACES_EXPORTER='none', OTEL_TRACES_SAMPLER='always_off')
    if tgt:
        e['DPUMESH_SERVICE'] = tgt
        e.setdefault('PORT', tgt.rsplit(':', 1)[1] if MODE != 'dpumesh' else str(local_port))
    envs = ' '.join(f'{k}={json.dumps(v)}' for k, v in e.items())
    script = f'export HOME={HOME}; source {HOME}/opt/env.sh; cd {workdir} && exec env {envs} {cmd}'
    # One sidecar worker under either mesh (Linkerd's default; Istio's is 2).
    app = app or name
    docs.append({'apiVersion': 'v1', 'kind': 'Pod', 'metadata': {'name': name, 'namespace': NS, 'labels': {'app': app, 'ob': '1'},
                                                                 'annotations': {'proxy.istio.io/config': '{"concurrency": 1}'}},
                 'spec': {'terminationGracePeriodSeconds': 5, 'restartPolicy': 'Never', **placement(name),
                          'containers': [{'name': 'server', 'image': 'docker.io/library/redis:alpine',
                                          # host_runtime supplies the limited launcher and read-only mounts.
                                          'command': ['/bin/bash', '-c', script],
                                          'securityContext': {'privileged': False},
                                          'resources': {'requests': {'cpu': cpu_request(name), 'memory': '64Mi'}}}]}})
    if tgt and MODE != 'dpumesh' and publish:
        ip, port = tgt.rsplit(':', 1)
        service(app, ip, int(port), int(port), app)


def shared_pods(name, workdir, env, cmd, tgt, local_port):
    nodes = replica_nodes(CONFIG, name) if CONFIG else (NODE,)
    split = not BIDIRECTIONAL and len(set(nodes)) == 2
    published = set()
    for index, node in enumerate(nodes, 1):
        pod_name = f'{name}-{index}' if len(nodes) > 1 else name
        app = f'{name}-{node}' if split else name
        values = env(pod_name) if callable(env) else env
        pod(pod_name, workdir, values, cmd, shared_target(name, pod_name, tgt),
            local_port, app=app, publish=app not in published)
        published.add(app)


def sharded_pod(name, replica, workdir, env, cmd, addresses, local_port):
    if BIDIRECTIONAL:
        pod(f'{name}-{replica}', workdir, env, cmd, addresses[0], local_port,
            app=name, publish=replica == 1)
    else:
        pod(f'{name}-{replica}', workdir, env, cmd, addresses[replica - 1], local_port)


def redis_pod(name):
    container = {'name': 'redis', 'image': 'docker.io/library/redis:alpine',
                 'resources': {'requests': {'cpu': '70m', 'memory': '200Mi'}}}
    if CONFIG:
        fields = ['role:master']
        if name == REDIS_REPLICA:
            host, port = REDIS.rsplit(':', 1)
            container['args'] = ['redis-server', '--replicaof', host, port]
            fields = ['role:slave', 'master_link_status:up', 'master_sync_in_progress:0']
        # The primary becomes Ready independently so the replica can reach its
        # Service during initial sync. The runners wait for both Ready probes.
        probe = """info=$(redis-cli --raw INFO replication | tr -d '\\r')"""
        for field in fields:
            probe += f'\nprintf "%s\\n" "$info" | grep -Fxq {field}'
        container['readinessProbe'] = {'exec': {'command': ['/bin/sh', '-ec', probe]},
                                       'periodSeconds': 2, 'timeoutSeconds': 2}
    docs.append({'apiVersion': 'v1', 'kind': 'Pod',
                 'metadata': {'name': name, 'namespace': NS, 'labels': {'app': name, 'ob': '1'}},
                 'spec': {**placement(name), 'containers': [container]}})


redis_pod(REDIS_PRIMARY)
if CONFIG and 'replica' in CONFIG['services'][REDIS_PRIMARY]:
    redis_pod(REDIS_REPLICA)
service(REDIS_PRIMARY, '10.99.0.250', 6379, 6379, REDIS_PRIMARY, 'tcp-redis')

catalog_addresses = [target(r, 1, 3550) for r in range(1, N_CAT + 1)]
currency_addresses = [target(r, 2, 7000) for r in range(1, N_CUR + 1)]
recommendation_addresses = [target(r, 4, 8080) for r in range(1, N_REC + 1)]
for r in range(1, N_CAT + 1):
    sharded_pod('productcatalogservice', r, f'{SRC}/productcatalogservice', {},
                f'{OB}/bin/productcatalogservice', catalog_addresses, 3550)
for r in range(1, N_CUR + 1):
    sharded_pod('currencyservice', r, f'{SRC}/currencyservice', {},
                'node server.js', currency_addresses, 17000)
cart_port = CART.rsplit(':', 1)[1] if MODE != 'dpumesh' else '17070'
shared_pods('cartservice', f'{OB}/bin/cartservice',
    {'REDIS_ADDR': REDIS, 'ASPNETCORE_URLS': f'http://+:{cart_port}', 'DOTNET_CLI_TELEMETRY_OPTOUT': '1'},
    f'{OB}/toolchains/dotnet/dotnet cartservice.dll', CART, 17070)
shared_pods('shippingservice', f'{SRC}/shippingservice', {}, f'{OB}/bin/shippingservice', SHIPPING, 50051)
shared_pods('adservice', f'{SRC}/adservice', {'JAVA_HOME': f'{OB}/toolchains/jdk'},
    f'{SRC}/adservice/build/install/hipstershop/bin/AdService', AD, 19555)
shared_pods('emailservice', f'{SRC}/emailservice', {}, f'{OB}/venv/emailservice/bin/python email_server.py', EMAIL, 15000)
shared_pods('paymentservice', f'{SRC}/paymentservice', {}, 'node index.js', PAYMENT, 15051)
for r in range(1, N_REC + 1):
    name = f'recommendationservice-{r}'
    catalogs = sharded_targets('productcatalogservice', name, catalog_addresses)
    index = r - 1
    if CONFIG:
        node = pod_node(CONFIG, name)
        index = local_replica_indices(CONFIG, 'recommendationservice', node).index(r)
    sharded_pod('recommendationservice', r, f'{SRC}/recommendationservice',
        {'PRODUCT_CATALOG_SERVICE_ADDR': catalogs[index % len(catalogs)], 'MAX_WORKERS': os.environ.get('OB_REC_WORKERS', '40')},
        f'{OB}/venv/recommendationservice/bin/python recommendation_server.py', recommendation_addresses, 18081)


def checkout_env(name):
    return {'PRODUCT_CATALOG_SERVICE_ADDR': sharded_targets('productcatalogservice', name, catalog_addresses)[0],
            'CURRENCY_SERVICE_ADDR': sharded_targets('currencyservice', name, currency_addresses)[0],
            'SHIPPING_SERVICE_ADDR': shared_target('shippingservice', name, SHIPPING),
            'PAYMENT_SERVICE_ADDR': shared_target('paymentservice', name, PAYMENT),
            'EMAIL_SERVICE_ADDR': shared_target('emailservice', name, EMAIL),
            'CART_SERVICE_ADDR': shared_target('cartservice', name, CART)}


shared_pods('checkoutservice', f'{SRC}/checkoutservice', checkout_env,
    f'{OB}/bin/checkoutservice', CHECKOUT, 5050)
for r in range(1, N_FE + 1):
    name = f'frontend-{r}'
    catalogs = sharded_targets('productcatalogservice', name, catalog_addresses)
    currencies = sharded_targets('currencyservice', name, currency_addresses)
    recommendations = sharded_targets('recommendationservice', name, recommendation_addresses)
    pod(name, f'{SRC}/frontend',
        {'LISTEN_ADDR': '0.0.0.0', 'PORT': '8080',
         'PRODUCT_CATALOG_SERVICE_ADDR': ','.join(catalogs) if FE_RR else catalogs[(r - 1) % N_CAT],
         'CURRENCY_SERVICE_ADDR': ','.join(currencies) if FE_RR else currencies[(r - 1) % N_CUR],
         'CART_SERVICE_ADDR': shared_target('cartservice', name, CART),
         'RECOMMENDATION_SERVICE_ADDR': ','.join(recommendations) if FE_RR else recommendations[(r - 1) % N_REC],
         'SHIPPING_SERVICE_ADDR': shared_target('shippingservice', name, SHIPPING),
         'CHECKOUT_SERVICE_ADDR': shared_target('checkoutservice', name, CHECKOUT),
         'AD_SERVICE_ADDR': shared_target('adservice', name, AD), 'SHOPPING_ASSISTANT_SERVICE_ADDR': '127.0.0.1:1'},
        f'{OB}/bin/frontend')
    service(f'frontend-{r}', f'10.99.0.{100 + r}', 80, 8080, f'frontend-{r}', 'http', backend=False)

if not CONFIG and ONLY is not None:  # one deploy phase: only these pods (Services always)
    docs = [d for d in docs if d['kind'] != 'Pod' or d['metadata']['name'] in ONLY]
for doc in docs:
    if doc['kind'] != 'Pod': continue
    if not is_redis_pod(doc['metadata']['name']):
        host_runtime(doc, extra_paths=(DPUMESH_LIB,))
    else:
        doc['spec']['automountServiceAccountToken'] = False
        doc['spec']['containers'][0]['securityContext'] = {
            'privileged': False, 'allowPrivilegeEscalation': False}
validate_device_isolation([d for d in docs if d['kind'] == 'Pod'])
print('\n---\n'.join(json.dumps(d) for d in docs))
