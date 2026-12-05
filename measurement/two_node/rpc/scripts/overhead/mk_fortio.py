#!/usr/bin/env python3
"""mk_fortio.py <group> [step ...] > manifest (JSON documents separated by ---)

The pods of Istio's official benchmark (istio/tools perf/benchmark: fortioclient and fortioserver, fortio-bench/ at a
pinned commit, SOURCE.txt) for the two-node client/server measurement (DPUMesh/measurement/two_node/rpc/DESIGN.md).
The chart is rendered with helm as its setup_test.sh renders it, then only the changes of DESIGN.md section 5:

  - images: fortio and the shell container pinned by digest (FORTIO_IMAGE, SHELL_IMAGE; values.yaml: latest_release
    and latest)
  - replicas: CS_CLIENTS fortioclient pods (4) on NODE_CLIENT (jet1), CS_SERVERS fortioserver pods (1) on NODE_SERVER
    (jet2): a nodeSelector on top of the chart's podAntiAffinity, and the toleration of jet1's dpumesh.io/bench taint
  - CPU requests: each application container 100m (values.yaml appresources1: 1500m), the Istio sidecar 100m
    (Istio's default; values.yaml proxy.cpu: 1000m); memory requests as the chart
  - includeOutboundIPRanges: the cluster's Service range (10.96.0.0/12). setup_test.sh takes kube-dns's Service IP
    and makes a /16 of it (10.96.0.0/16), so the Istio client sidecar would not capture a ClusterIP outside it
  - Istio sidecars: concurrency 1 (proxy.istio.io/config), as every earlier run
  - Linkerd: `linkerd inject --manual` as every earlier run (mk.py); the chart's linkerd.io/inject: enabled and its
    skip-ports annotations stay (l5d-trace adds the proxy's tracing and access-log env, mk.py L5D_TRACE_ENV)
  - removed: the chart's Istio-only objects (VirtualService and Gateway of the ingress path, mtls.yaml's
    PeerAuthentication PERMISSIVE = the default, and its DestinationRule for ports 8080/8077, which would also shadow
    the dr-cb DestinationRule of the same host). None is on the gRPC path 8079 between the pods.

Groups: nosidecar, l5d, l5d-trace, istio, ambient, cilium (the namespace labels for istio/ambient are run_cs2n.py's).
Steps: the policy objects of mk.py's steps with fortioserver as the target (port 8079, gRPC service fgrpc.PingServer,
method path /fgrpc.PingServer/Ping; the client pods' identity: service account default of namespace fortio):
  gw-all l5d-authz l5d-traffic l5d-retry l5d-cb istio-authz dr-cb istio-rl istio-telemetry amb-waypoint amb-authz
  amb-telemetry cil-l7 cil-all
The Service annotations of l5d-traffic/l5d-retry/l5d-cb are applied by run_cs2n.py (L5D_ANN, L5D_CB_ANN below)."""
import json, os, subprocess, sys

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
CHART = os.path.join(HERE, 'fortio-bench')
HOME = os.path.expanduser('~')
NS = 'fortio'
SVC, PORT, GRPC = 'fortioserver', 8079, 'fgrpc.PingServer'
CLIENT = 'fortioclient'
FORTIO_IMAGE = os.environ.get('FORTIO_IMAGE', 'docker.io/fortio/fortio@sha256:3dd31ddeb4f962a1dae8cc2a0bce62c408ac830c8435bbea51b1e0fd4c8f7181')   # 1.76.0
SHELL_IMAGE = os.environ.get('SHELL_IMAGE', 'docker.io/cfmanteiga/alpine-bash-curl-jq@sha256:e09a3d5d52abb27830b44a2c279d09be66fad5bf476b3d02fb4a4a6125e377fc')
N_CLIENTS = int(os.environ.get('CS_CLIENTS', '4'))
N_SERVERS = int(os.environ.get('CS_SERVERS', '1'))
NODE_CLIENT = os.environ.get('NODE_CLIENT', 'jet1')
NODE_SERVER = os.environ.get('NODE_SERVER', 'jet2')
POD_RANGE = os.environ.get('CS_POD_RANGE', '10.244.0.0/16')     # setup_test.sh pod_ip_range (kube-dns pod 10.244.0.x)
SVC_RANGE = os.environ.get('CS_SVC_RANGE', '10.96.0.0/12')      # kube-apiserver --service-cluster-ip-range
WAYPOINT_WORKERS = int(os.environ.get('OB_WAYPOINT_WORKERS', '4'))
GROUPS = ('nosidecar', 'l5d', 'l5d-trace', 'istio', 'ambient', 'cilium')
TOLERATION = {'key': 'dpumesh.io/bench', 'operator': 'Exists', 'effect': 'NoSchedule'}
DROP = ('VirtualService', 'Gateway', 'DestinationRule', 'PeerAuthentication')
L5D_TRACE_ENV = {'LINKERD2_PROXY_TRACE_PROTOCOL': 'opentelemetry',
                 'LINKERD2_PROXY_TRACE_SERVICE_NAME': 'linkerd-proxy',
                 'LINKERD2_PROXY_TRACE_COLLECTOR_SVC_ADDR': 'otel-collector.otel.svc.cluster.local:4317',
                 'LINKERD2_PROXY_TRACE_COLLECTOR_SVC_NAME': 'otel-collector.otel.serviceaccount.identity.linkerd.cluster.local',
                 'LINKERD2_PROXY_ACCESS_LOG': 'json'}
# mk.py / run.py: Linkerd retries and timeout, and failure accrual, as Service annotations
L5D_ANN = {'retry.linkerd.io/http': '5xx', 'retry.linkerd.io/grpc': 'unavailable',
           'retry.linkerd.io/limit': '2', 'timeout.linkerd.io/request': '10s'}
L5D_CB_ANN = {'balancer.linkerd.io/failure-accrual': 'consecutive',
              'balancer.linkerd.io/failure-accrual-consecutive-max-failures': '5'}
CANARY_HDR = 'x-mesh-route'


def helm_values(group):
    """setup_test.sh's --set flags (its values for this group) and section 5's changes"""
    istio, l5d = group == 'istio', group.startswith('l5d')
    return {'rbac.enabled': 'false', 'namespace': NS, 'loadGenType': 'fortio',
            'excludeOutboundIPRanges': POD_RANGE, 'includeOutboundIPRanges': SVC_RANGE,
            'server.replica': str(N_SERVERS), 'client.replica': str(N_CLIENTS),
            'server.inject': str(istio).lower(), 'client.inject': str(istio).lower(),
            'server.injectL': 'enabled' if l5d else 'disabled', 'client.injectL': 'enabled' if l5d else 'disabled',
            'domain': 'local', 'interceptionMode': 'REDIRECT', 'fortioImage': FORTIO_IMAGE, 'cert.server': 'false',
            # section 5
            'curlImage': SHELL_IMAGE, 'proxy.cpu': '100m', 'appresources1.requests.cpu': '100m'}


def render(group):
    args = ['helm', '-n', NS, 'template']
    for k, v in helm_values(group).items():
        args += ['--set-string' if k.endswith(('inject', 'injectL')) else '--set', f'{k}={v}']
    out = subprocess.run(args + [CHART], capture_output=True, text=True, check=True).stdout
    return [d for d in yaml.safe_load_all(out) if d]


def manifest(group):
    assert group in GROUPS, group
    docs = [d for d in render(group) if d['kind'] not in DROP]
    for d in docs:
        d['metadata']['namespace'] = NS     # the chart's objects name none (setup_test.sh applies them with -n)
        if d['kind'] != 'Deployment':
            continue
        name = d['metadata']['name']
        spec = d['spec']['template']['spec']
        spec['nodeSelector'] = {'kubernetes.io/hostname': NODE_CLIENT if name == CLIENT else NODE_SERVER}
        spec['tolerations'] = [TOLERATION]
        ann = d['spec']['template']['metadata'].setdefault('annotations', {})
        if group == 'istio':
            ann['proxy.istio.io/config'] = json.dumps({'concurrency': 1})
    if group.startswith('l5d'):
        raw = '\n---\n'.join(json.dumps(d) for d in docs)
        out = subprocess.run([f'{HOME}/.linkerd2/bin/linkerd', 'inject', '--manual', '-'], input=raw,
                             capture_output=True, text=True, check=True).stdout
        docs = [d for d in yaml.safe_load_all(out) if d]
        if group == 'l5d-trace':
            for d in docs:
                if d['kind'] != 'Deployment':
                    continue
                ps = d['spec']['template']['spec']
                for c in ps.get('initContainers', []) + ps['containers']:
                    if c['name'] == 'linkerd-proxy':
                        c['env'] += [{'name': k, 'value': v} for k, v in L5D_TRACE_ENV.items()]
    return docs


def canary_service():
    # a second Service for the same pods: the 10% backend of gw-all's split
    return {'apiVersion': 'v1', 'kind': 'Service', 'metadata': {'name': f'{SVC}-canary', 'namespace': NS},
            'spec': {'selector': {'app': SVC}, 'ports': [{'name': 'grpc-ping', 'port': PORT, 'targetPort': PORT}]}}


def gw_all():
    """mk.py gw_route(p, 'gw-all'): the gRPC path as a regex + a content-type header regex, a request header added,
    90/10 to the Service and its canary, a 10 s request timeout (GAMMA: parentRef = the Service)"""
    hdr = {'type': 'RegularExpression', 'name': 'content-type', 'value': 'application/grpc.*'}
    hit = {'path': {'type': 'RegularExpression', 'value': f'/{GRPC.replace(".", chr(92) + ".")}/[A-Za-z]+'}, 'headers': [hdr]}
    split = [{'name': SVC, 'port': PORT, 'weight': 90}, {'name': f'{SVC}-canary', 'port': PORT, 'weight': 10}]
    add = [{'type': 'RequestHeaderModifier', 'requestHeaderModifier': {'add': [{'name': CANARY_HDR, 'value': 'canary'}]}}]
    rule = {'matches': [hit], 'filters': add, 'backendRefs': split, 'timeouts': {'request': '10s'}}
    return {'apiVersion': 'gateway.networking.k8s.io/v1', 'kind': 'HTTPRoute', 'metadata': {'name': SVC, 'namespace': NS},
            'spec': {'parentRefs': [{'group': '', 'kind': 'Service', 'name': SVC, 'port': PORT}], 'rules': [rule]}}


def istio_ratelimit():
    # mk.py istio_ratelimit: Envoy's local rate limit on the server sidecars' inbound HTTP chain, far above the load
    return {'apiVersion': 'networking.istio.io/v1alpha3', 'kind': 'EnvoyFilter', 'metadata': {'name': 'local-ratelimit', 'namespace': NS},
            'spec': {'workloadSelector': {'labels': {'app': SVC}},
                     'configPatches': [{'applyTo': 'HTTP_FILTER',
                                        'match': {'context': 'SIDECAR_INBOUND', 'listener': {'filterChain': {'filter': {
                                            'name': 'envoy.filters.network.http_connection_manager',
                                            'subFilter': {'name': 'envoy.filters.http.router'}}}}},
                                        'patch': {'operation': 'INSERT_BEFORE', 'value': {
                                            'name': 'envoy.filters.http.local_ratelimit',
                                            'typed_config': {'@type': 'type.googleapis.com/udpa.type.v1.TypedStruct',
                                                             'type_url': 'type.googleapis.com/envoy.extensions.filters.http.local_ratelimit.v3.LocalRateLimit',
                                                             'value': {'stat_prefix': 'http_local_rate_limiter',
                                                                       'token_bucket': {'max_tokens': 1000000, 'tokens_per_fill': 1000000, 'fill_interval': '1s'},
                                                                       'filter_enabled': {'runtime_key': 'lrl_enabled', 'default_value': {'numerator': 100, 'denominator': 'HUNDRED'}},
                                                                       'filter_enforced': {'runtime_key': 'lrl_enforced', 'default_value': {'numerator': 100, 'denominator': 'HUNDRED'}}}}}}}]}}


def step_objects(step):
    o = []
    sel = {'matchExpressions': [{'key': 'app', 'operator': 'In', 'values': [SVC]}]}
    authz_rule = {'from': [{'source': {'principals': [f'cluster.local/ns/{NS}/sa/default']}}],
                  'to': [{'operation': {'paths': [f'/{GRPC}/*']}}]}
    if step == 'gw-all':
        o += [canary_service(), gw_all()]
    elif step == 'l5d-authz':
        o.append({'apiVersion': 'policy.linkerd.io/v1alpha1', 'kind': 'MeshTLSAuthentication',
                  'metadata': {'name': 'fortio-mesh', 'namespace': NS},
                  'spec': {'identities': [f'*.{NS}.serviceaccount.identity.linkerd.cluster.local']}})
        o.append({'apiVersion': 'policy.linkerd.io/v1beta3', 'kind': 'Server', 'metadata': {'name': SVC, 'namespace': NS},
                  'spec': {'podSelector': sel, 'port': PORT}})
        o.append({'apiVersion': 'policy.linkerd.io/v1beta3', 'kind': 'HTTPRoute', 'metadata': {'name': SVC, 'namespace': NS},
                  'spec': {'parentRefs': [{'group': 'policy.linkerd.io', 'kind': 'Server', 'name': SVC}],
                           'rules': [{'matches': [{'path': {'type': 'PathPrefix', 'value': f'/{GRPC}/'}}]}]}})
        o.append({'apiVersion': 'policy.linkerd.io/v1alpha1', 'kind': 'AuthorizationPolicy', 'metadata': {'name': SVC, 'namespace': NS},
                  'spec': {'targetRef': {'group': 'policy.linkerd.io', 'kind': 'HTTPRoute', 'name': SVC},
                           'requiredAuthenticationRefs': [{'group': 'policy.linkerd.io', 'kind': 'MeshTLSAuthentication', 'name': 'fortio-mesh'}]}})
    elif step == 'l5d-traffic':
        # inbound local rate limit far above the load (never rejects); retries and timeout: Service annotations
        o.append({'apiVersion': 'policy.linkerd.io/v1alpha1', 'kind': 'HTTPLocalRateLimitPolicy', 'metadata': {'name': SVC, 'namespace': NS},
                  'spec': {'targetRef': {'group': 'policy.linkerd.io', 'kind': 'Server', 'name': SVC},
                           'total': {'requestsPerSecond': 1000000}}})
    elif step in ('l5d-retry', 'l5d-cb'):
        pass        # Service annotations (run_cs2n.py)
    elif step == 'istio-authz':
        o.append({'apiVersion': 'security.istio.io/v1', 'kind': 'AuthorizationPolicy', 'metadata': {'name': SVC, 'namespace': NS},
                  'spec': {'selector': {'matchLabels': {'app': SVC}}, 'action': 'ALLOW', 'rules': [authz_rule]}})
    elif step == 'dr-cb':
        for h in (SVC, f'{SVC}-canary'):
            o.append({'apiVersion': 'networking.istio.io/v1', 'kind': 'DestinationRule', 'metadata': {'name': f'{h}-cb', 'namespace': NS},
                      'spec': {'host': f'{h}.{NS}.svc.cluster.local',
                               'trafficPolicy': {'connectionPool': {'tcp': {'maxConnections': 100000},
                                                                    'http': {'http2MaxRequests': 100000, 'http1MaxPendingRequests': 100000}},
                                                 'outlierDetection': {'consecutive5xxErrors': 5, 'interval': '10s',
                                                                      'baseEjectionTime': '30s', 'maxEjectionPercent': 100}}}})
    elif step == 'istio-rl':
        o.append(istio_ratelimit())
    elif step == 'istio-telemetry':
        o.append({'apiVersion': 'telemetry.istio.io/v1', 'kind': 'Telemetry', 'metadata': {'name': 'mesh', 'namespace': NS},
                  'spec': {'accessLogging': [{'providers': [{'name': 'envoy'}]}],
                           'tracing': [{'providers': [{'name': 'otel'}], 'randomSamplingPercentage': 1.0}]}})
    elif step == 'amb-waypoint':
        o.append({'apiVersion': 'gateway.networking.k8s.io/v1', 'kind': 'Gateway',
                  'metadata': {'name': 'waypoint', 'namespace': NS, 'labels': {'istio.io/waypoint-for': 'service'}},
                  'spec': {'gatewayClassName': 'istio-waypoint',
                           'infrastructure': {'annotations': {'proxy.istio.io/config': json.dumps({'concurrency': WAYPOINT_WORKERS})}},
                           'listeners': [{'name': 'mesh', 'port': 15008, 'protocol': 'HBONE'}]}})
    elif step == 'amb-authz':
        o.append({'apiVersion': 'security.istio.io/v1', 'kind': 'AuthorizationPolicy', 'metadata': {'name': SVC, 'namespace': NS},
                  'spec': {'targetRefs': [{'group': '', 'kind': 'Service', 'name': SVC}], 'action': 'ALLOW', 'rules': [authz_rule]}})
    elif step == 'amb-telemetry':
        o.append({'apiVersion': 'telemetry.istio.io/v1', 'kind': 'Telemetry', 'metadata': {'name': 'mesh', 'namespace': NS},
                  'spec': {'targetRefs': [{'group': 'gateway.networking.k8s.io', 'kind': 'Gateway', 'name': 'waypoint'}],
                           'accessLogging': [{'providers': [{'name': 'envoy'}]}],
                           'tracing': [{'providers': [{'name': 'otel'}], 'randomSamplingPercentage': 1.0}]}})
    elif step == 'cil-l7':
        # the server port through the server node's Envoy (cilium-envoy): any request from anywhere
        o.append({'apiVersion': 'cilium.io/v2', 'kind': 'CiliumNetworkPolicy', 'metadata': {'name': SVC, 'namespace': NS},
                  'spec': {'endpointSelector': sel,
                           'ingress': [{'fromEntities': ['all'],
                                        'toPorts': [{'ports': [{'port': str(PORT), 'protocol': 'TCP'}], 'rules': {'http': [{}]}}]}]}})
    elif step == 'cil-all':
        # mk.py cil-all: the client pods only, POST /fgrpc.PingServer/..., the header added when it is missing
        rule = {'method': 'POST', 'path': f'/{GRPC}/.*',
                'headerMatches': [{'name': CANARY_HDR, 'value': 'canary', 'mismatch': 'ADD'}]}
        o.append({'apiVersion': 'cilium.io/v2', 'kind': 'CiliumNetworkPolicy', 'metadata': {'name': SVC, 'namespace': NS},
                  'spec': {'endpointSelector': sel,
                           'ingress': [{'fromEndpoints': [{'matchLabels': {'app': CLIENT, 'k8s:io.kubernetes.pod.namespace': NS}}],
                                        'toPorts': [{'ports': [{'port': str(PORT), 'protocol': 'TCP'}], 'rules': {'http': [rule]}}]}]}})
    else:
        raise SystemExit(f'unknown step {step}')
    return o


if __name__ == '__main__':
    group, steps = sys.argv[1], sys.argv[2:]
    assert group in GROUPS, group
    docs = [x for s in steps for x in step_objects(s)] if steps else manifest(group)
    print('\n---\n'.join(json.dumps(d) for d in docs))
