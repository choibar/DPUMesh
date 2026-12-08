"""Mesh selection and run-scoped policies for the TCP OB sweep."""
import json

from bench_namespace import RUN_LABEL

MODES = {
    'linkerd': ('Linkerd L7', 'HTTP/2 with automatic mesh mTLS', 'Default Linkerd inbound policy'),
    'istio-sidecar': ('Istio sidecar L7', 'HTTP/2 with Istio auto mTLS', 'Default Istio policy; standard metrics disabled'),
    'istio-ambient': ('Istio ambient L4', 'gRPC over ztunnel with mesh mTLS', 'Ambient L4; waypoint disabled'),
    'cilium': ('Cilium L7', 'HTTP/2 through Cilium Envoy', 'Run-scoped ingress L7 allow-all on HTTP and gRPC ports'),
    'no-mesh': ('No mesh proxy', 'TCP over the cluster CNI', 'Default cluster networking'),
}
PROXIES = {'linkerd': 'linkerd-proxy', 'istio-sidecar': 'istio-proxy'}
SHARED_PROXIES = {
    'istio-ambient': ('istio-system', 'ztunnel', ('ztunnel', 'istio-proxy')),
    'cilium': ('kube-system', 'cilium-envoy', ('cilium-envoy',)),
}


def configure(mesh, docs, workers):
    for doc in docs:
        meta = doc['metadata']
        if mesh == 'istio-ambient':
            meta.setdefault('labels', {})['istio.io/use-waypoint'] = 'none'
        if doc['kind'] != 'Pod':
            continue
        annotations = meta.setdefault('annotations', {})
        annotations['linkerd.io/inject'] = 'enabled' if mesh == 'linkerd' else 'disabled'
        annotations['sidecar.istio.io/inject'] = 'true' if mesh == 'istio-sidecar' else 'false'
        if mesh == 'linkerd':
            annotations['config.linkerd.io/opaque-ports'] = '6379'
        else:
            labels = meta.setdefault('labels', {})
            labels['istio.io/dataplane-mode'] = 'ambient' if mesh == 'istio-ambient' else 'none'
            if mesh == 'istio-sidecar':
                labels['sidecar.istio.io/inject'] = 'true'
                annotations['proxy.istio.io/config'] = json.dumps({'concurrency': workers(doc)})


def policies(mesh, docs, namespace, run_id):
    metadata = {'name': 'ob-sweep-' + run_id, 'namespace': namespace, 'labels': {RUN_LABEL: run_id}}
    if mesh == 'istio-sidecar':
        return [{'apiVersion': 'telemetry.istio.io/v1', 'kind': 'Telemetry', 'metadata': metadata,
                 'spec': {'selector': {'matchLabels': {RUN_LABEL: run_id}},
                          'metrics': [{'overrides': [{'match': {'metric': 'ALL_METRICS'},
                                                       'disabled': True}]}]}}]
    if mesh == 'cilium':
        rules = []
        for doc in docs:
            if doc['kind'] != 'Service':
                continue
            spec = doc['spec']
            ports = [{'port': str(port['targetPort']), 'protocol': 'TCP'} for port in spec['ports']
                     if port['name'] in ('grpc', 'http')]
            if ports:
                rules.append({'endpointSelector': {'matchLabels': spec['selector']},
                              'enableDefaultDeny': {'ingress': False},
                              'ingress': [{'fromEntities': ['all'], 'toPorts': [
                                  {'ports': ports, 'rules': {'http': [{}]}}]}]})
        return [{'apiVersion': 'cilium.io/v2', 'kind': 'CiliumNetworkPolicy',
                 'metadata': metadata, 'specs': rules}]
    return []


def preflight(mesh, kj, nodes):
    def deployments(namespace, names):
        available = {item['metadata']['name'] for item in kj('get', 'deploy', '-n', namespace)['items']
                     if item.get('status', {}).get('availableReplicas', 0) > 0}
        if missing := set(names) - available:
            raise RuntimeError(f'{mesh}: unavailable deployments in {namespace}: {", ".join(sorted(missing))}')

    def ready_on_nodes(namespace, selector):
        ready = {item['spec'].get('nodeName') for item in kj('get', 'pods', '-n', namespace, '-l', selector)['items']
                 if any(c['type'] == 'Ready' and c['status'] == 'True'
                        for c in item.get('status', {}).get('conditions', []))}
        if missing := set(nodes) - ready:
            raise RuntimeError(f'{mesh}: {selector} not Ready on {", ".join(sorted(missing))}')

    if mesh == 'linkerd':
        deployments('linkerd', ('linkerd-destination', 'linkerd-identity', 'linkerd-proxy-injector'))
    elif mesh.startswith('istio-'):
        deployments('istio-system', ('istiod',))
        if mesh == 'istio-ambient':
            ready_on_nodes('istio-system', 'app=ztunnel')
            ready_on_nodes('istio-system', 'k8s-app=istio-cni-node')
    elif mesh == 'cilium':
        config = kj('get', 'configmap', 'cilium-config', '-n', 'kube-system')['data']
        if config.get('enable-l7-proxy') != 'true':
            raise RuntimeError('cilium: enable-l7-proxy must be true')
        ready_on_nodes('kube-system', 'k8s-app=cilium')
        if config.get('external-envoy-proxy') == 'true':
            ready_on_nodes('kube-system', 'k8s-app=cilium-envoy')
        return {key: config.get(key) for key in ('enable-l7-proxy', 'external-envoy-proxy',
                                                 'envoy-access-log-enabled', 'mesh-auth-enabled',
                                                 'enable-ipsec', 'enable-wireguard')}
    return {}


def pod_proxy(mesh, pod):
    spec = pod['spec']
    proxies = [c for c in spec.get('initContainers', []) + spec['containers'] if c['name'] in PROXIES.values()]
    expected = [PROXIES[mesh]] if mesh in PROXIES else []
    if [c['name'] for c in proxies] != expected:
        raise RuntimeError(f"{pod['metadata']['name']}: expected mesh sidecars {expected}")
    return proxies[0] if proxies else None
