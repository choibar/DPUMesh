#!/usr/bin/env python3
"""mk.py <group> [step ...] > manifest.yaml

Online Boutique on jet2 for the sidecar CPU-overhead ladder. <group> is a
deployment (what needs fresh pods); the steps are policy objects applied on top
of a running deployment (see STEPS). Every group uses the same layout:
frontend x6 round-robin over catalog x4, currency x2, recommendation x5, the
rest x1 (24 pods, ../k8sob/gen.py tcp). OB_N_CAT / OB_N_CUR / OB_N_REC change the catalog, currency
and recommendation counts for every group (dpumesh then needs OB_LAYOUT, a
layout file that places the extra pods).

  nosidecar, nosidecar-trace       no mesh (-trace: app tracing at 1%)
  l5d-opaque, l5d, l5d-trace       Linkerd, sidecars injected by `linkerd inject --manual`
  istio-l4, istio, istio-trace     Istio (namespace injection; -l4: tcp- port names)
  ambient, ambient-trace           Istio ambient: no sidecar, ztunnel on jet2 (+ a waypoint step)
  cilium, cilium-zt                Cilium on jet2: no sidecar (-zt: Cilium's ztunnel encryption)
  dpumesh                          DPUMesh: no sidecar, the proxy on jet2's DPU (gen.py dpumesh)

-trace groups turn on OB's own OpenTelemetry tracing, parent-based 1% sampling,
to the collector at 10.99.0.240:4317 (otel.yaml); the l5d-trace proxies export
spans and access logs, the istio-trace ones get them from the Telemetry step."""
import json, os, subprocess, sys

HERE = os.path.dirname(os.path.abspath(__file__))
HOME = os.path.expanduser('~')
GEN = os.path.join(HERE, '..', 'k8sob', 'gen.py')
NS = 'boutique'
N_FE = int(os.environ.get('OB_N_FE', '6'))      # OB_N_FE: frontends (the two-node layout search; default 6)
OPAQUE = '3550,5000,5050,6379,7000,7070,8080,9555,50051'
COLLECTOR = '10.99.0.240:4317'
TRACE_ENV = {'ENABLE_TRACING': '1', 'COLLECTOR_SERVICE_ADDR': COLLECTOR, 'TRACE_SAMPLE_RATIO': '0.01',
             'OTEL_TRACES_SAMPLER': 'parentbased_traceidratio', 'OTEL_TRACES_SAMPLER_ARG': '0.01'}
L5D_TRACE_ENV = {'LINKERD2_PROXY_TRACE_PROTOCOL': 'opentelemetry',
                 'LINKERD2_PROXY_TRACE_SERVICE_NAME': 'linkerd-proxy',
                 'LINKERD2_PROXY_TRACE_COLLECTOR_SVC_ADDR': 'otel-collector.otel.svc.cluster.local:4317',
                 'LINKERD2_PROXY_TRACE_COLLECTOR_SVC_NAME': 'otel-collector.otel.serviceaccount.identity.linkerd.cluster.local',
                 'LINKERD2_PROXY_ACCESS_LOG': 'json'}
# backend kind -> (port, gRPC service); pods are <kind> or <kind>-<r>
KINDS = {'productcatalogservice': (3550, 'ProductCatalogService'), 'currencyservice': (7000, 'CurrencyService'),
         'cartservice': (7070, 'CartService'), 'shippingservice': (50051, 'ShippingService'),
         'adservice': (9555, 'AdService'), 'emailservice': (5000, 'EmailService'),
         'paymentservice': (50051, 'PaymentService'), 'recommendationservice': (8080, 'RecommendationService'),
         'checkoutservice': (5050, 'CheckoutService')}
GROUPS = {'nosidecar', 'nosidecar-trace', 'l5d-opaque', 'l5d', 'l5d-trace', 'l5d-log', 'l5d-tracing', 'istio-l4', 'istio',
          'istio-trace', 'dpumesh', 'ambient', 'ambient-trace', 'cilium', 'cilium-zt'}
# groups with OB's own tracing at 1% besides the -trace ones: l5d-tracing (Linkerd proxies
# emit spans for the requests the app sampled, without l5d-trace's access log)
APP_TRACE = {'l5d-tracing'}
# workers of each namespace waypoint replica (run.py scales it to OB_WAYPOINT_REPLICAS,
# 8: 32 workers, jet2's CPUs); no CPU limit (istio-ambient.yaml)
WAYPOINT_WORKERS = int(os.environ.get('OB_WAYPOINT_WORKERS', '4'))
# worker threads of every sidecar; unset keeps the generated 1 (Istio's concurrency
# annotation from gen.py, Linkerd's injected LINKERD2_PROXY_CORES)
PROXY_WORKERS = os.environ.get('OB_PROXY_WORKERS')


def kind_of(pod):
    k = pod.rsplit('-', 1)[0] if pod.rsplit('-', 1)[-1].isdigit() else pod
    return k if k in KINDS else None


def base(group):
    env = dict(os.environ, NODE='jet2', N_FE=str(N_FE), FE_RR='1', N_CAT=os.environ.get('OB_N_CAT', '4'), N_CUR=os.environ.get('OB_N_CUR', '2'),
               N_REC=os.environ.get('OB_N_REC', '5'), DPUMESH_LIB=f'{HOME}/DPUMesh-main/build/lib')
    if group.endswith('-trace') or group in APP_TRACE:
        env['EXTRA_ENV'] = ','.join(f'{k}={v}' for k, v in TRACE_ENV.items())
    if group == 'dpumesh':
        # the same 24 processes over DPUMesh to jet2's DPU (PF1, host 0b:00.1),
        # host library of feature/dpa-mux (= main + DPA mux), 14 DPU workers
        env.update(W='14', LAYOUT=os.environ.get('OB_LAYOUT') or os.path.join(HERE, '..', 'dpumesh', 'layout14rr-fe6.txt'),
                   DPUMESH_LIB=os.environ.get('OB_DPUMESH_LIB') or f'{HOME}/DPUMesh/build/lib')
    out = subprocess.run([sys.executable, GEN, 'dpumesh' if group == 'dpumesh' else 'tcp'], env=env,
                         capture_output=True, text=True, check=True).stdout
    return [json.loads(d) for d in out.split('\n---\n') if d.strip()]


def manifest(group):
    docs = base(group)
    for d in docs:
        md = d['metadata']
        if d['kind'] == 'Pod':
            name = md['name']
            md['labels']['obtier'] = 'backend' if kind_of(name) else ('frontend' if name.startswith('frontend') else 'redis')
            if group == 'l5d-opaque':
                md.setdefault('annotations', {})['config.linkerd.io/opaque-ports'] = OPAQUE
            if PROXY_WORKERS and group.startswith('istio'):
                md.setdefault('annotations', {})['proxy.istio.io/config'] = json.dumps({'concurrency': int(PROXY_WORKERS)})
        if d['kind'] == 'Service':
            if group == 'istio-l4':
                for p in d['spec']['ports']:
                    if not p['name'].startswith('tcp-'):
                        p['name'] = 'tcp-' + p['name']
            if group == 'l5d-opaque':
                md.setdefault('annotations', {})['config.linkerd.io/opaque-ports'] = OPAQUE
    if group.startswith('l5d'):
        raw = '\n---\n'.join(json.dumps(d) for d in docs)
        out = subprocess.run([f'{HOME}/.linkerd2/bin/linkerd', 'inject', '--manual', '-'], input=raw,
                             capture_output=True, text=True, check=True).stdout
        import yaml
        docs = [d for d in yaml.safe_load_all(out) if d]
        if PROXY_WORKERS:
            for d in docs:
                for c in d['spec'].get('initContainers', []) + d['spec']['containers'] if d['kind'] == 'Pod' else []:
                    for e in c.get('env', []) if c['name'] == 'linkerd-proxy' else []:
                        if e['name'] in ('LINKERD2_PROXY_CORES', 'LINKERD2_PROXY_CORES_MIN'):
                            e['value'] = PROXY_WORKERS
        # l5d-trace: proxy tracing + access log (L5); l5d-tracing: proxy tracing only;
        # l5d-log: the per-request access log only (LINKERD2_PROXY_ACCESS_LOG, what the
        # config.linkerd.io/access-log annotation sets)
        extra = {'l5d-trace': L5D_TRACE_ENV,
                 'l5d-tracing': {k: v for k, v in L5D_TRACE_ENV.items() if k != 'LINKERD2_PROXY_ACCESS_LOG'},
                 'l5d-log': {'LINKERD2_PROXY_ACCESS_LOG': 'json'}}.get(group)
        if extra:
            for d in docs:
                if d['kind'] != 'Pod':
                    continue
                for c in d['spec'].get('initContainers', []) + d['spec']['containers']:
                    if c['name'] == 'linkerd-proxy':
                        c['env'] += [{'name': k, 'value': v} for k, v in extra.items()]
    return docs


def backend_pods(docs):
    return sorted(d['metadata']['name'] for d in docs if d['kind'] == 'Pod' and kind_of(d['metadata']['name']))


def step_objects(step, pods):
    """Policy objects added on top of a running deployment."""
    by_kind = {}
    for p in pods:
        by_kind.setdefault(kind_of(p), []).append(p)
    o = []
    if step == 'l5d-authz':
        o.append({'apiVersion': 'policy.linkerd.io/v1alpha1', 'kind': 'MeshTLSAuthentication',
                  'metadata': {'name': 'boutique-mesh', 'namespace': NS},
                  'spec': {'identities': [f'*.{NS}.serviceaccount.identity.linkerd.cluster.local']}})
        for k, members in by_kind.items():
            port, svc = KINDS[k]
            o.append({'apiVersion': 'policy.linkerd.io/v1beta3', 'kind': 'Server', 'metadata': {'name': k, 'namespace': NS},
                      'spec': {'podSelector': {'matchExpressions': [{'key': 'app', 'operator': 'In', 'values': members}]},
                               'port': port}})
            o.append({'apiVersion': 'policy.linkerd.io/v1beta3', 'kind': 'HTTPRoute', 'metadata': {'name': k, 'namespace': NS},
                      'spec': {'parentRefs': [{'group': 'policy.linkerd.io', 'kind': 'Server', 'name': k}],
                               'rules': [{'matches': [{'path': {'type': 'PathPrefix', 'value': f'/hipstershop.{svc}/'}}]}]}})
            o.append({'apiVersion': 'policy.linkerd.io/v1alpha1', 'kind': 'AuthorizationPolicy', 'metadata': {'name': k, 'namespace': NS},
                      'spec': {'targetRef': {'group': 'policy.linkerd.io', 'kind': 'HTTPRoute', 'name': k},
                               'requiredAuthenticationRefs': [{'group': 'policy.linkerd.io', 'kind': 'MeshTLSAuthentication', 'name': 'boutique-mesh'}]}})
    elif step == 'l5d-traffic':
        # inbound local rate limit far above the load (never rejects), outbound
        # retries and request timeout on every backend Service (annotations, below)
        for k in by_kind:
            o.append({'apiVersion': 'policy.linkerd.io/v1alpha1', 'kind': 'HTTPLocalRateLimitPolicy', 'metadata': {'name': k, 'namespace': NS},
                      'spec': {'targetRef': {'group': 'policy.linkerd.io', 'kind': 'Server', 'name': k},
                               'total': {'requestsPerSecond': 1000000}}})
    elif step == 'istio-notls':
        o.append({'apiVersion': 'security.istio.io/v1', 'kind': 'PeerAuthentication', 'metadata': {'name': 'default', 'namespace': NS},
                  'spec': {'mtls': {'mode': 'DISABLE'}}})
        o.append({'apiVersion': 'networking.istio.io/v1', 'kind': 'DestinationRule', 'metadata': {'name': 'notls', 'namespace': NS},
                  'spec': {'host': f'*.{NS}.svc.cluster.local', 'trafficPolicy': {'tls': {'mode': 'DISABLE'}}}})
    elif step == 'istio-authz':
        for p in pods:
            svc = KINDS[kind_of(p)][1]
            o.append({'apiVersion': 'security.istio.io/v1', 'kind': 'AuthorizationPolicy', 'metadata': {'name': p, 'namespace': NS},
                      'spec': {'selector': {'matchLabels': {'app': p}}, 'action': 'ALLOW',
                               'rules': [{'from': [{'source': {'principals': [f'cluster.local/ns/{NS}/sa/default']}}],
                                          'to': [{'operation': {'paths': [f'/hipstershop.{svc}/*']}}]}]}})
    elif step == 'istio-traffic':
        o.append(istio_ratelimit())
        for svc in services_of(pods):
            o.append({'apiVersion': 'networking.istio.io/v1', 'kind': 'VirtualService', 'metadata': {'name': svc, 'namespace': NS},
                      'spec': {'hosts': [svc], 'http': [{'route': [{'destination': {'host': svc}}], 'timeout': '10s',
                                                         'retries': {'attempts': 2, 'retryOn': 'unavailable'},
                                                         'fault': {'abort': {'percentage': {'value': 0.0}, 'httpStatus': 503}}}]}})
    elif step == 'amb-waypoint':
        # the namespace's waypoint; run.py scales it and labels the namespace to use it
        o.append({'apiVersion': 'gateway.networking.k8s.io/v1', 'kind': 'Gateway',
                  'metadata': {'name': 'waypoint', 'namespace': NS, 'labels': {'istio.io/waypoint-for': 'service'}},
                  'spec': {'gatewayClassName': 'istio-waypoint',
                           'infrastructure': {'annotations': {'proxy.istio.io/config': json.dumps({'concurrency': WAYPOINT_WORKERS})}},
                           'listeners': [{'name': 'mesh', 'port': 15008, 'protocol': 'HBONE'}]}})
    elif step == 'amb-authz':
        # istio-authz's rules, attached to each backend Service at the waypoint (an L7
        # policy picked by a workload selector would be enforced by ztunnel as DENY)
        for p in pods:
            svc = KINDS[kind_of(p)][1]
            o.append({'apiVersion': 'security.istio.io/v1', 'kind': 'AuthorizationPolicy', 'metadata': {'name': p, 'namespace': NS},
                      'spec': {'targetRefs': [{'group': '', 'kind': 'Service', 'name': p}], 'action': 'ALLOW',
                               'rules': [{'from': [{'source': {'principals': [f'cluster.local/ns/{NS}/sa/default']}}],
                                          'to': [{'operation': {'paths': [f'/hipstershop.{svc}/*']}}]}]}})
    elif step == 'amb-traffic':
        # istio-traffic's VirtualServices (Alpha with waypoints); no local rate limit:
        # waypoints do not support EnvoyFilter
        for svc in services_of(pods):
            o.append({'apiVersion': 'networking.istio.io/v1', 'kind': 'VirtualService', 'metadata': {'name': svc, 'namespace': NS},
                      'spec': {'hosts': [svc], 'http': [{'route': [{'destination': {'host': svc}}], 'timeout': '10s',
                                                         'retries': {'attempts': 2, 'retryOn': 'unavailable'},
                                                         'fault': {'abort': {'percentage': {'value': 0.0}, 'httpStatus': 503}}}]}})
    elif step == 'amb-telemetry':
        # waypoints take Telemetry only through targetRefs
        o.append({'apiVersion': 'telemetry.istio.io/v1', 'kind': 'Telemetry', 'metadata': {'name': 'mesh', 'namespace': NS},
                  'spec': {'targetRefs': [{'group': 'gateway.networking.k8s.io', 'kind': 'Gateway', 'name': 'waypoint'}],
                           'accessLogging': [{'providers': [{'name': 'envoy'}]}],
                           'tracing': [{'providers': [{'name': 'otel'}], 'randomSamplingPercentage': 1.0}]}})
    elif step in ('cil-l7', 'cil-authz'):
        # every backend port and the frontends' 8080 go through jet2's Envoy (cilium-envoy):
        # cil-l7 allows any request from anywhere, cil-authz replaces the backends'
        # policies with istio-authz's rule (boutique pods, POST /hipstershop.<Service>/...)
        groups = dict(by_kind)
        if step == 'cil-l7':
            groups['frontend'] = [f'frontend-{i}' for i in range(1, N_FE + 1)]
        for k, members in groups.items():
            port = 8080 if k == 'frontend' else KINDS[k][0]
            if step == 'cil-authz':
                rule = {'fromEndpoints': [{'matchLabels': {'ob': '1', 'k8s:io.kubernetes.pod.namespace': NS}}],
                        'toPorts': [{'ports': [{'port': str(port), 'protocol': 'TCP'}],
                                     'rules': {'http': [{'method': 'POST', 'path': f'/hipstershop.{KINDS[k][1]}/.*'}]}}]}
            else:
                rule = {'fromEntities': ['all'],
                        'toPorts': [{'ports': [{'port': str(port), 'protocol': 'TCP'}], 'rules': {'http': [{}]}}]}
            o.append({'apiVersion': 'cilium.io/v2', 'kind': 'CiliumNetworkPolicy', 'metadata': {'name': k, 'namespace': NS},
                      'spec': {'endpointSelector': {'matchExpressions': [{'key': 'app', 'operator': 'In', 'values': members}]},
                               'ingress': [rule]}})
    elif step == 'l5d-authz-l4':
        # L4 authorization on the opaque ports: a Server per backend port (opaque, no HTTP
        # parsing) authorized for boutique identities, as l5d-authz without its HTTPRoutes
        o.append({'apiVersion': 'policy.linkerd.io/v1alpha1', 'kind': 'MeshTLSAuthentication',
                  'metadata': {'name': 'boutique-mesh', 'namespace': NS},
                  'spec': {'identities': [f'*.{NS}.serviceaccount.identity.linkerd.cluster.local']}})
        for k, members in by_kind.items():
            port, svc = KINDS[k]
            o.append({'apiVersion': 'policy.linkerd.io/v1beta3', 'kind': 'Server', 'metadata': {'name': k, 'namespace': NS},
                      'spec': {'podSelector': {'matchExpressions': [{'key': 'app', 'operator': 'In', 'values': members}]},
                               'port': port, 'proxyProtocol': 'opaque'}})
            o.append({'apiVersion': 'policy.linkerd.io/v1alpha1', 'kind': 'AuthorizationPolicy', 'metadata': {'name': k, 'namespace': NS},
                      'spec': {'targetRef': {'group': 'policy.linkerd.io', 'kind': 'Server', 'name': k},
                               'requiredAuthenticationRefs': [{'group': 'policy.linkerd.io', 'kind': 'MeshTLSAuthentication', 'name': 'boutique-mesh'}]}})
    elif step == 'l5d-retry':
        pass    # retries and timeouts are Service annotations (run.py apply_steps, L5D_TRAFFIC_ANNOTATIONS)
    elif step in ('istio-authz-l4', 'amb-authz-l4'):
        # identity only (no paths): enforced at L4, by the sidecar on tcp- ports or by ztunnel
        for p in pods:
            o.append({'apiVersion': 'security.istio.io/v1', 'kind': 'AuthorizationPolicy', 'metadata': {'name': p, 'namespace': NS},
                      'spec': {'selector': {'matchLabels': {'app': p}}, 'action': 'ALLOW',
                               'rules': [{'from': [{'source': {'principals': [f'cluster.local/ns/{NS}/sa/default']}}]}]}})
    elif step in ('istio-retry', 'amb-retry'):
        # retries and a request timeout on every backend Service, nothing else
        for svc in services_of(pods):
            o.append({'apiVersion': 'networking.istio.io/v1', 'kind': 'VirtualService', 'metadata': {'name': svc, 'namespace': NS},
                      'spec': {'hosts': [svc], 'http': [{'route': [{'destination': {'host': svc}}], 'timeout': '10s',
                                                         'retries': {'attempts': 2, 'retryOn': 'unavailable'}}]}})
    elif step in ('istio-log', 'istio-tracing', 'amb-log', 'amb-tracing'):
        # one telemetry feature at a time: Envoy's access log, or its tracing at 1%
        spec = ({'accessLogging': [{'providers': [{'name': 'envoy'}]}]} if step.endswith('-log') else
                {'tracing': [{'providers': [{'name': 'otel'}], 'randomSamplingPercentage': 1.0}]})
        if step.startswith('amb-'):
            spec['targetRefs'] = [{'group': 'gateway.networking.k8s.io', 'kind': 'Gateway', 'name': 'waypoint'}]
        o.append({'apiVersion': 'telemetry.istio.io/v1', 'kind': 'Telemetry', 'metadata': {'name': 'mesh', 'namespace': NS},
                  'spec': spec})
    elif step == 'cil-l4':
        # an L3/L4 policy on every backend port, enforced in eBPF (no toPorts rules: no proxy)
        for k, members in by_kind.items():
            o.append({'apiVersion': 'cilium.io/v2', 'kind': 'CiliumNetworkPolicy', 'metadata': {'name': k, 'namespace': NS},
                      'spec': {'endpointSelector': {'matchExpressions': [{'key': 'app', 'operator': 'In', 'values': members}]},
                               'ingress': [{'fromEndpoints': [{'matchLabels': {'ob': '1', 'k8s:io.kubernetes.pod.namespace': NS}}],
                                            'toPorts': [{'ports': [{'port': str(KINDS[k][0]), 'protocol': 'TCP'}]}]}]}})
    elif step == 'istio-telemetry':
        o.append({'apiVersion': 'telemetry.istio.io/v1', 'kind': 'Telemetry', 'metadata': {'name': 'mesh', 'namespace': NS},
                  'spec': {'accessLogging': [{'providers': [{'name': 'envoy'}]}],
                           'tracing': [{'providers': [{'name': 'otel'}], 'randomSamplingPercentage': 1.0}]}})
    elif step in GW_STEPS:
        # Gateway API (GAMMA) HTTPRoutes on every backend Service, the same objects for Linkerd,
        # the Istio sidecars and the ambient waypoint (each mesh's documented route API)
        if step in ('gw-split', 'gw-all'):
            o += [canary_service(p) for p in pods]
        o += [gw_route(p, step) for p in pods]
    elif step == 'dr-cb':
        # circuit breaking (connection pool limits far above the load) and outlier detection
        # on every backend Service and its canary (gw-split): Istio sidecars, or the waypoint in ambient
        for p in pods + [f'{p}-canary' for p in pods]:
            o.append({'apiVersion': 'networking.istio.io/v1', 'kind': 'DestinationRule', 'metadata': {'name': f'{p}-cb', 'namespace': NS},
                      'spec': {'host': f'{p}.{NS}.svc.cluster.local',
                               'trafficPolicy': {'connectionPool': {'tcp': {'maxConnections': 100000},
                                                                    'http': {'http2MaxRequests': 100000, 'http1MaxPendingRequests': 100000}},
                                                 'outlierDetection': {'consecutive5xxErrors': 5, 'interval': '10s',
                                                                      'baseEjectionTime': '30s', 'maxEjectionPercent': 100}}}})
    elif step == 'istio-rl':
        o.append(istio_ratelimit())
    elif step == 'l5d-rl':
        # a Server per backend port that admits every client (accessPolicy), and a local rate
        # limit far above the load on it (never rejects)
        for k, members in by_kind.items():
            o.append({'apiVersion': 'policy.linkerd.io/v1beta3', 'kind': 'Server', 'metadata': {'name': k, 'namespace': NS},
                      'spec': {'podSelector': {'matchExpressions': [{'key': 'app', 'operator': 'In', 'values': members}]},
                               'port': KINDS[k][0], 'accessPolicy': 'all-unauthenticated'}})
            o.append({'apiVersion': 'policy.linkerd.io/v1alpha1', 'kind': 'HTTPLocalRateLimitPolicy', 'metadata': {'name': k, 'namespace': NS},
                      'spec': {'targetRef': {'group': 'policy.linkerd.io', 'kind': 'Server', 'name': k},
                               'total': {'requestsPerSecond': 1000000}}})
    elif step == 'l5d-cb':
        pass    # failure accrual is a Service annotation (run.py apply_steps, L5D_CB_ANN)
    elif step == 'amb-ztlog-off':
        pass    # a ztunnel log level (run.py apply_steps)
    elif step in ('istio-nometrics', 'amb-nometrics'):
        # every Istio standard metric off (Telemetry API), client and server side
        spec = {'metrics': [{'providers': [{'name': 'prometheus'}],
                             'overrides': [{'match': {'metric': 'ALL_METRICS', 'mode': 'CLIENT_AND_SERVER'}, 'disabled': True}]}]}
        if step.startswith('amb-'):
            spec['targetRefs'] = [{'group': 'gateway.networking.k8s.io', 'kind': 'Gateway', 'name': 'waypoint'}]
        o.append({'apiVersion': 'telemetry.istio.io/v1', 'kind': 'Telemetry', 'metadata': {'name': 'nometrics', 'namespace': NS},
                  'spec': spec})
    elif step in ('cil-authz50', 'cil-header', 'cil-all'):
        # the backends' L7 policies of cil-authz with more work per request:
        #   cil-authz50  49 path regexes that never match, then cil-authz's rule
        #   cil-header   any request, a header added when it is missing (headerMatches mismatch ADD)
        #   cil-all      cil-authz's rule with the header added
        for k, members in by_kind.items():
            port, svc = KINDS[k]
            hit = {'method': 'POST', 'path': f'/hipstershop.{svc}/.*'}
            add = {'headerMatches': [{'name': CANARY_HDR, 'value': 'canary', 'mismatch': 'ADD'}]}
            if step == 'cil-authz50':
                # Cilium orders a port's rules by their matcher count: the path-only misses go before the hit
                http = [{'path': miss_regex(svc, i)} for i in range(1, 50)] + [hit]
            elif step == 'cil-header':
                http = [add]
            else:
                http = [dict(hit, **add)]
            src = ({'fromEntities': ['all']} if step == 'cil-header' else
                   {'fromEndpoints': [{'matchLabels': {'ob': '1', 'k8s:io.kubernetes.pod.namespace': NS}}]})
            o.append({'apiVersion': 'cilium.io/v2', 'kind': 'CiliumNetworkPolicy', 'metadata': {'name': k, 'namespace': NS},
                      'spec': {'endpointSelector': {'matchExpressions': [{'key': 'app', 'operator': 'In', 'values': members}]},
                               'ingress': [dict(src, toPorts=[{'ports': [{'port': str(port), 'protocol': 'TCP'}],
                                                               'rules': {'http': http}}])]}})
    else:
        raise SystemExit(f'unknown step {step}')
    return o


def services_of(pods):
    # gen.py makes one Service per backend replica, named like the pod
    return pods


GW_STEPS = ('gw-regex', 'gw-regex50', 'gw-split', 'gw-header', 'gw-all')
CANARY_HDR = 'x-mesh-route'


def miss_regex(svc, i):
    # a path regex of this Service that no OB request matches, longer than the matching one,
    # so any implementation that orders regexes by length still tries it first
    return f'/hipstershop\\.{svc}/(v{i}|beta{i})/[A-Za-z]+'


def canary_service(p):
    # a second Service for the same pod: the 10% backend of gw-split
    port = KINDS[kind_of(p)][0]
    return {'apiVersion': 'v1', 'kind': 'Service', 'metadata': {'name': f'{p}-canary', 'namespace': NS},
            'spec': {'selector': {'app': p}, 'ports': [{'name': 'grpc', 'port': port, 'targetPort': port}]}}


def gw_route(p, step):
    """The HTTPRoute (GAMMA: parentRef = the Service) of Service p for one gw- step:
      gw-regex    one rule: the Service's gRPC path as a regex + a content-type header regex
      gw-regex50  the same rule with 49 more path-only regex matches before it that never match
                  (50 path regexes, 1 header regex: Envoy sorts regexes longest first, Linkerd tries all)
      gw-split    90% to p, 10% to p-canary (the same pod)
      gw-header   any request, one request header added
      gw-all      gw-regex's match, gw-header's filter, gw-split's backends and a 10 s request timeout"""
    port, svc = KINDS[kind_of(p)]
    hdr = {'type': 'RegularExpression', 'name': 'content-type', 'value': 'application/grpc.*'}
    hit = {'path': {'type': 'RegularExpression', 'value': f'/hipstershop\\.{svc}/[A-Za-z]+'}, 'headers': [hdr]}
    one = [{'name': p, 'port': port}]
    split = [{'name': p, 'port': port, 'weight': 90}, {'name': f'{p}-canary', 'port': port, 'weight': 10}]
    add = [{'type': 'RequestHeaderModifier', 'requestHeaderModifier': {'add': [{'name': CANARY_HDR, 'value': 'canary'}]}}]
    rule = {'gw-regex': {'matches': [hit], 'backendRefs': one},
            'gw-regex50': {'matches': [{'path': {'type': 'RegularExpression', 'value': miss_regex(svc, i)}}
                                       for i in range(1, 50)] + [hit], 'backendRefs': one},
            'gw-split': {'backendRefs': split},
            'gw-header': {'filters': add, 'backendRefs': one},
            'gw-all': {'matches': [hit], 'filters': add, 'backendRefs': split, 'timeouts': {'request': '10s'}}}[step]
    return {'apiVersion': 'gateway.networking.k8s.io/v1', 'kind': 'HTTPRoute', 'metadata': {'name': p, 'namespace': NS},
            'spec': {'parentRefs': [{'group': '', 'kind': 'Service', 'name': p, 'port': port}], 'rules': [rule]}}


def istio_ratelimit():
    # Envoy's local rate limit on every backend sidecar's inbound HTTP chain, far above the load
    return {'apiVersion': 'networking.istio.io/v1alpha3', 'kind': 'EnvoyFilter', 'metadata': {'name': 'local-ratelimit', 'namespace': NS},
            'spec': {'workloadSelector': {'labels': {'obtier': 'backend'}},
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


# Linkerd retries/timeouts are Service annotations (Linkerd >= 2.16)
L5D_TRAFFIC_ANNOTATIONS = {'retry.linkerd.io/http': '5xx', 'retry.linkerd.io/grpc': 'unavailable',
                           'retry.linkerd.io/limit': '2', 'timeout.linkerd.io/request': '10s'}
# Linkerd circuit breaking: consecutive-failure accrual, a Service annotation (run.py L5D_CB_ANN)
L5D_CB_ANNOTATIONS = {'balancer.linkerd.io/failure-accrual': 'consecutive',
                      'balancer.linkerd.io/failure-accrual-consecutive-max-failures': '5'}

if __name__ == '__main__':
    group, steps = sys.argv[1], sys.argv[2:]
    assert group in GROUPS, group
    docs = manifest(group)
    if steps:  # only the step objects (the deployment is up already)
        pods = backend_pods(docs)
        docs = [x for s in steps for x in step_objects(s, pods)]
    print('\n---\n'.join(json.dumps(d) for d in docs))
