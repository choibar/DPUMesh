#!/usr/bin/env python3
"""mk.py <group> [step ...] > manifest

DeathStarBench hotelReservation on jet2 for the mesh CPU-overhead measurements, deployed the way the choibar fork
(youngmin's hotelres-bench-patches, master 0c51ca2) deploys it: its own helm chart, rendered here (helm template), so
the same runner, configurations and policy steps as ../overhead/mk.py apply.

From the fork, unchanged: every Deployment, Service and ConfigMap of the chart and its values - consul (the services
register under their Service DNS name, patch 4 of PATCHES.md), jaeger with the services' tracing at 1%
(JAEGER_SAMPLE_RATIO 0.01), memcached:latest, mongo:5, MEMC_TIMEOUT 2, restartPolicy Always, no CPU requests or
limits, one Service per service (gRPC ports appProtocol grpc). The application is build.sh's image of the fork.
Changed after rendering, and nothing else (the last four: the bottleneck check of 2026-11-12, so that every curve ends with
jet2's cores full; HR_APP_CPU_REQUEST= / HR_L5D_PROXY_CPU_REQUEST= / HR_MEMC_TIMEOUT= empty restore the chart's):
  - every application container: a CPU request of 100m (no limit; the chart sets none: BestEffort pods lost the CPU
    to the Burstable ztunnel and waypoint pods while cores were idle); the Linkerd proxies 100m too (Linkerd sets none);
  - the services' memcached timeout 60 s (the chart's 2 s: once the host is full the services exit on the timeout), and
    memcached's connection limit 65,536 (-c; the chart's memcached runs without arguments: 1,024, at which it refuses
    the clients' connections and the services exit);
  - (run_dsb.py) every measured process's open-file soft limit raised to its hard limit;
  - the services' image: build.sh's (the chart names docker.io/deathstarbench/hotel-reservation:latest, which is
    upstream's code), its command `./<service>` -> `<service>` and its working directory /: the chart was written
    for upstream's earlier image (binaries and working directory in /), the fork's Dockerfile puts the binaries in
    /go/bin (on PATH) and works in /workspace. As the chart has it, `./rate` does not start, and the chart's
    config.json (mountPath config.json, relative: containerd mounts it at /config.json) is not the one the service
    reads (./config.json = the image's /workspace/config.json, docker-compose's addresses). Upstream's
    docker-compose made the same command change (0d49cb4);
  - global.nodeSelector / tolerations: every pod on jet2; replicas per service (HR_LAYOUT; the chart's default is 1);
    HR_NODES=frontend=jet1,... (the two-node runs, ../overhead/run_2n.py): those Deployments' pods on that node instead;
  - labels the runner selects by (hr, hrtier, hrrole), the frontend Service's ClusterIP fixed (the load generator's
    target), and the mesh settings of each group below (annotations, appProtocol tcp for Istio L4, Linkerd inject);
  - HR_AUTHORITY_SRV_<SERVICE> on every Go service, in every group (patch_hotel.py; user, 2026-11-12): the gRPC calls
    carry the Service's DNS name as :authority instead of the consul name srv-<service>, which Istio's sidecar
    cannot route (it passed them through: no mTLS, no client-side routes or policies);
  - Linkerd groups but l5d-opaque (L4): the gRPC ports' appProtocol grpc -> kubernetes.io/h2c (user, 2026-11-12). Linkerd (edge-26.8.4) treats an
    appProtocol it does not know, grpc among them, as opaque (L4: no HTTP/2, no L7 policy); kubernetes.io/h2c is
    its name for what the fork's patch 4 declares, HTTP/2 without TLS.

LAYOUT (HR_LAYOUT=frontend=2,search=2,...): replicas per Go service; memcached=N is the chart's
global.memcached.HACount (N pods of each of the three memcached). MongoDB: one per service, as the chart.
HR_TIER: only one deployment phase (run_dsb.py): infra = Services, ConfigMaps, consul, jaeger, memcached, MongoDB;
app = the eight Go services.

<group> is a deployment, the steps are policy objects applied on top (the names of ../overhead/mk.py):
  nosidecar, nosidecar-trace       no mesh (-trace: the services propagate B3 headers)
  l5d-opaque, l5d, l5d-trace, l5d-log, l5d-tracing   Linkerd, sidecars from `linkerd inject --manual`
  istio-l4, istio, istio-trace     Istio sidecars (-l4: every Service port appProtocol tcp)
  ambient, ambient-trace           Istio ambient (+ a waypoint step)
  cilium                           Cilium on jet2
-trace groups (and l5d-tracing) set HR_TRACE_B3=1 (patch_hotel.py): the services' traces (1%, as always in the chart)
carry B3 headers, which the proxies join; the proxies' spans go to ../overhead/otel.yaml."""
import json, os, subprocess, sys, tempfile

HOME = os.path.expanduser('~')
NS = 'hotel'
NODE = 'jet2'
CHART = os.environ.get('HR_CHART') or f'{HOME}/DeathStarBench-choibar/hotelReservation/helm-chart/hotelreservation'
HELM = os.environ.get('HELM') or f'{HOME}/.local/bin/helm'
RELEASE = 'hotelres'              # contains the chart's mainChart: the full name is the release name
FULL = RELEASE
IMAGE = os.environ.get('HR_IMAGE', 'docker.io/library/hotel-reservation:choibar-0c51ca2')
UPSTREAM_IMAGE = 'docker.io/deathstarbench/hotel-reservation:latest'
FE_IP = '10.97.0.101'             # the frontend Service's ClusterIP (Online Boutique's are 10.99.0.10x)
FE_PORT = 5000
WRK2_N = 6                        # wrk2 processes, all to the frontend Service (run.py: one per entry of FRONTENDS)
# Go service -> (port, gRPC service); the frontend serves HTTP
GO = {'frontend': (5000, None), 'search': (8082, 'search.Search'), 'profile': (8081, 'profile.Profile'),
      'geo': (8083, 'geo.Geo'), 'rate': (8084, 'rate.Rate'), 'recommendation': (8085, 'recommendation.Recommendation'),
      'reservation': (8087, 'reservation.Reservation'), 'user': (8086, 'user.User')}
KINDS = {k: v for k, v in GO.items() if v[1]}
MEMC = ('memcached-profile', 'memcached-rate', 'memcached-reserve')
MONGO = ('mongodb-geo', 'mongodb-profile', 'mongodb-rate', 'mongodb-recommendation', 'mongodb-reservation', 'mongodb-user')
LAYOUT = {k: 1 for k in GO}
LAYOUT['memcached'] = 1
for kv in os.environ.get('HR_LAYOUT', '').split(','):
    if '=' in kv:
        k, v = kv.split('=')
        assert k in LAYOUT, k
        LAYOUT[k] = int(v)
N_FE = LAYOUT['frontend']
NPODS = sum(LAYOUT[k] for k in GO) + 2 + len(MEMC) * LAYOUT['memcached'] + len(MONGO)     # + consul, jaeger
FRONTENDS = [f'http://{FE_IP}:{FE_PORT}'] * WRK2_N
L5D_TRACE_ENV = {'LINKERD2_PROXY_TRACE_PROTOCOL': 'opentelemetry',
                 'LINKERD2_PROXY_TRACE_SERVICE_NAME': 'linkerd-proxy',
                 'LINKERD2_PROXY_TRACE_COLLECTOR_SVC_ADDR': 'otel-collector.otel.svc.cluster.local:4317',
                 'LINKERD2_PROXY_TRACE_COLLECTOR_SVC_NAME': 'otel-collector.otel.serviceaccount.identity.linkerd.cluster.local',
                 'LINKERD2_PROXY_ACCESS_LOG': 'json'}
GROUPS = {'nosidecar', 'nosidecar-trace', 'l5d-opaque', 'l5d', 'l5d-trace', 'l5d-log', 'l5d-tracing', 'istio-l4', 'istio',
          'istio-trace', 'ambient', 'ambient-trace', 'cilium'}
APP_TRACE = {'l5d-tracing'}       # B3 headers besides the -trace groups
# workers of each waypoint replica and of every sidecar: the variables of ../overhead/mk.py
WAYPOINT_WORKERS = int(os.environ.get('OB_WAYPOINT_WORKERS', '4'))
PROXY_WORKERS = os.environ.get('OB_PROXY_WORKERS')
# HR_APP_CPU_REQUEST=100m (the bottleneck check, 2026-11-12): a CPU request (no limit) on every application container; the
# chart has none, so the application pods are BestEffort (cpu.weight 1) next to Burstable mesh pods (ztunnel, waypoint)
APP_CPU_REQUEST = os.environ.get('HR_APP_CPU_REQUEST', '100m') or None     # the measurement's default (user, 2026-11-12)
# HR_L5D_PROXY_CPU_REQUEST=100m: the Linkerd proxies' CPU request (config.linkerd.io/proxy-cpu-request; Linkerd sets none)
L5D_PROXY_CPU_REQUEST = os.environ.get('HR_L5D_PROXY_CPU_REQUEST', '100m') or None
# HR_MEMC_TIMEOUT=60: the services' memcached timeout (s; the chart's MEMC_TIMEOUT is 2). The services exit (log.Panic) on
# any memcached error, so once the host is full a 2 s timeout kills them before the curve reaches the full host
MEMC_TIMEOUT = os.environ.get('HR_MEMC_TIMEOUT', '60') or None
# HR_MEMC_CONNS=65536: memcached's connection limit (-c; the chart starts memcached:latest without arguments: 1,024). The
# services' memcached clients open more connections as calls queue; at 1,024 memcached refuses them and the services exit
MEMC_CONNS = os.environ.get('HR_MEMC_CONNS', '65536') or None
# HR_NODES=frontend=jet1: the node of each named Deployment (chart name without -hotelres); every other one stays on NODE
NODES = dict(kv.split('=', 1) for kv in os.environ.get('HR_NODES', '').split(',') if '=' in kv)


def svc(kind):
    """the chart's Service (= Deployment, = pods' app label) of a service kind"""
    return f'{kind}-{FULL}'


def kind_of(name):
    k = name[:-len(FULL) - 1] if name.endswith('-' + FULL) else name
    return k if k in KINDS else None


def chart_docs():
    values = {'global': {'nodeSelector': {'kubernetes.io/hostname': NODE},
                         'tolerations': [{'key': 'dpumesh.io/bench', 'operator': 'Exists', 'effect': 'NoSchedule'}],
                         'memcached': {'HACount': LAYOUT['memcached']}}}
    for k in GO:
        values[k] = {'replicas': LAYOUT[k]}
    with tempfile.NamedTemporaryFile('w', suffix='.json') as f:
        json.dump(values, f)
        f.flush()
        out = subprocess.run([HELM, 'template', RELEASE, CHART, '-n', NS, '-f', f.name], capture_output=True, text=True,
                             check=True).stdout
    import yaml
    return [d for d in yaml.safe_load_all(out) if d]


def tcp_ports(d):
    if d['kind'] == 'Service':
        return [p['port'] for p in d['spec']['ports'] if p.get('protocol', 'TCP') == 'TCP']
    return [p['containerPort'] for c in d['spec']['template']['spec']['containers'] for p in c.get('ports', [])
            if p.get('protocol', 'TCP') == 'TCP']


def manifest(group):
    trace = group.endswith('-trace') or group in APP_TRACE
    docs = chart_docs()
    for d in docs:
        md = d['metadata']
        md['namespace'] = NS        # the chart's templates name none (helm install puts them in -n)
        if d['kind'] == 'Deployment':
            name = md['name'][:-len(FULL) - 1]
            tpl = d['spec']['template']
            go = name in GO
            if name in NODES:
                assert tpl['spec']['nodeSelector'] == {'kubernetes.io/hostname': NODE}, tpl['spec'].get('nodeSelector')
                tpl['spec']['nodeSelector'] = {'kubernetes.io/hostname': NODES[name]}
            for c in tpl['spec']['containers']:
                if c['image'] == UPSTREAM_IMAGE:
                    assert go, name
                    c['image'] = IMAGE
                    assert c['command'] == [f'./{name}'], c['command']
                    assert any(m['mountPath'] == 'config.json' for m in c['volumeMounts']), c['volumeMounts']
                    c['command'] = [name]
                    c['workingDir'] = '/'
                    c['env'] += [{'name': f'HR_AUTHORITY_SRV_{k.upper()}', 'value': f'{svc(k)}.{NS}.svc.cluster.local:{port}'}
                                 for k, (port, _) in KINDS.items()]
                    if trace:
                        c['env'].append({'name': 'HR_TRACE_B3', 'value': '1'})
                    if MEMC_TIMEOUT:
                        for e in c['env']:
                            if e['name'] == 'MEMC_TIMEOUT':
                                e['value'] = MEMC_TIMEOUT
            assert not go or tpl['spec']['containers'][0]['image'] == IMAGE, name
            if MEMC_CONNS and name.startswith('memcached-'):
                c0 = tpl['spec']['containers'][0]
                assert c0['image'].startswith('docker.io/memcached') and not c0.get('args') and not c0.get('command'), c0
                c0['args'] = ['memcached', '-c', MEMC_CONNS]     # the image's entrypoint runs its arguments
            if APP_CPU_REQUEST:
                for c in tpl['spec']['containers']:
                    c.setdefault('resources', {}).setdefault('requests', {})['cpu'] = APP_CPU_REQUEST
            tpl['metadata']['labels'].update({'hr': '1', 'hrtier': 'app' if go else 'db',
                                              'hrrole': 'frontend' if name == 'frontend' else 'backend' if go else 'db'})
            ann = tpl['metadata'].setdefault('annotations', {})
            # one sidecar worker under either mesh (Linkerd's default; the Istio annotation), as Online Boutique
            ann['proxy.istio.io/config'] = json.dumps({'concurrency': int(PROXY_WORKERS) if PROXY_WORKERS else 1})
            if group == 'l5d-opaque' and tcp_ports(d):
                ann['config.linkerd.io/opaque-ports'] = ','.join(map(str, tcp_ports(d)))
            if L5D_PROXY_CPU_REQUEST and group.startswith('l5d'):
                ann['config.linkerd.io/proxy-cpu-request'] = L5D_PROXY_CPU_REQUEST
        if d['kind'] == 'Service':
            if md['name'] == svc('frontend'):
                d['spec']['clusterIP'] = FE_IP
            if group == 'istio-l4':
                for p in d['spec']['ports']:
                    if p.get('protocol', 'TCP') == 'TCP':
                        p['appProtocol'] = 'tcp'
            if group.startswith('l5d') and group != 'l5d-opaque':      # l5d-opaque: L4, grpc stays (opaque to Linkerd)
                for p in d['spec']['ports']:
                    if p.get('appProtocol') == 'grpc':
                        p['appProtocol'] = 'kubernetes.io/h2c'
            if group == 'l5d-opaque' and tcp_ports(d):
                md.setdefault('annotations', {})['config.linkerd.io/opaque-ports'] = ','.join(map(str, tcp_ports(d)))
    if group.startswith('l5d'):
        raw = '\n---\n'.join(json.dumps(d) for d in docs)
        out = subprocess.run([f'{HOME}/.linkerd2/bin/linkerd', 'inject', '--manual', '-'], input=raw,
                             capture_output=True, text=True, check=True).stdout
        import yaml
        docs = [d for d in yaml.safe_load_all(out) if d]
        extra = {'l5d-trace': L5D_TRACE_ENV,
                 'l5d-tracing': {k: v for k, v in L5D_TRACE_ENV.items() if k != 'LINKERD2_PROXY_ACCESS_LOG'},
                 'l5d-log': {'LINKERD2_PROXY_ACCESS_LOG': 'json'}}.get(group)
        for d in docs:
            if d['kind'] != 'Deployment':
                continue
            ps = d['spec']['template']['spec']
            for c in ps.get('initContainers', []) + ps['containers']:
                if c['name'] != 'linkerd-proxy':
                    continue
                if PROXY_WORKERS:
                    for e in c.get('env', []):
                        if e['name'] in ('LINKERD2_PROXY_CORES', 'LINKERD2_PROXY_CORES_MIN'):
                            e['value'] = PROXY_WORKERS
                if extra:
                    c['env'] += [{'name': k, 'value': v} for k, v in extra.items()]
    tier = os.environ.get('HR_TIER')
    if tier:
        assert tier in ('infra', 'app'), tier
        docs = [d for d in docs if (d['kind'] == 'Deployment' and d['spec']['template']['metadata']['labels']['hrtier'] == tier)
                or (d['kind'] != 'Deployment' and tier == 'infra')
                or (d['kind'] == 'Deployment' and tier == 'infra' and d['spec']['template']['metadata']['labels']['hrtier'] == 'db')]
    return docs


def backend_pods():
    """the backend Services the policy steps attach to (the old harness had one per replica)"""
    return sorted(svc(k) for k in KINDS)


def re_svc(s):
    return s.replace('.', '\\.')


def step_objects(step, pods):
    """Policy objects added on top of a running deployment: ../overhead/mk.py's, with this application's
    Services, ports and gRPC paths (/<package>.<Service>/<Method>)."""
    by_kind = {}
    for p in pods:
        by_kind.setdefault(kind_of(p), []).append(p)
    o = []
    sel = lambda members: {'matchExpressions': [{'key': 'app', 'operator': 'In', 'values': members}]}
    from_ns = {'fromEndpoints': [{'matchLabels': {'hr': '1', 'k8s:io.kubernetes.pod.namespace': NS}}]}
    mesh_id = [{'group': 'policy.linkerd.io', 'kind': 'MeshTLSAuthentication', 'name': 'hotel-mesh'}]
    principals = [{'source': {'principals': [f'cluster.local/ns/{NS}/sa/default']}}]
    vs_http = {'timeout': '10s', 'retries': {'attempts': 2, 'retryOn': 'unavailable'}}
    if step in ('l5d-authz', 'l5d-authz-l4'):
        # l5d-authz: a Server per backend port, an HTTPRoute for its gRPC paths, authorized for this
        # namespace's identities; l5d-authz-l4: the Server opaque (no HTTP parsing), authorized itself
        o.append({'apiVersion': 'policy.linkerd.io/v1alpha1', 'kind': 'MeshTLSAuthentication',
                  'metadata': {'name': 'hotel-mesh', 'namespace': NS},
                  'spec': {'identities': [f'*.{NS}.serviceaccount.identity.linkerd.cluster.local']}})
        for k, members in by_kind.items():
            port, svc = KINDS[k]
            server = {'podSelector': sel(members), 'port': port}
            target = {'group': 'policy.linkerd.io', 'kind': 'Server', 'name': k}
            if step == 'l5d-authz-l4':
                server['proxyProtocol'] = 'opaque'
            else:
                o.append({'apiVersion': 'policy.linkerd.io/v1beta3', 'kind': 'HTTPRoute', 'metadata': {'name': k, 'namespace': NS},
                          'spec': {'parentRefs': [target],
                                   'rules': [{'matches': [{'path': {'type': 'PathPrefix', 'value': f'/{svc}/'}}]}]}})
                target = {'group': 'policy.linkerd.io', 'kind': 'HTTPRoute', 'name': k}
            o.append({'apiVersion': 'policy.linkerd.io/v1beta3', 'kind': 'Server', 'metadata': {'name': k, 'namespace': NS},
                      'spec': server})
            o.append({'apiVersion': 'policy.linkerd.io/v1alpha1', 'kind': 'AuthorizationPolicy', 'metadata': {'name': k, 'namespace': NS},
                      'spec': {'targetRef': target, 'requiredAuthenticationRefs': mesh_id}})
    elif step == 'l5d-traffic':
        # inbound local rate limit far above the load (never rejects); the retries and the request
        # timeout are Service annotations (../overhead/run.py apply_steps)
        for k in by_kind:
            o.append(l5d_ratelimit(k))
    elif step == 'l5d-rl':
        # a Server per backend port that admits every client, and the rate limit on it
        for k, members in by_kind.items():
            o.append({'apiVersion': 'policy.linkerd.io/v1beta3', 'kind': 'Server', 'metadata': {'name': k, 'namespace': NS},
                      'spec': {'podSelector': sel(members), 'port': KINDS[k][0], 'accessPolicy': 'all-unauthenticated'}})
            o.append(l5d_ratelimit(k))
    elif step in ('l5d-retry', 'l5d-cb', 'amb-ztlog-off'):
        pass    # Service annotations / a ztunnel log level (../overhead/run.py apply_steps)
    elif step == 'istio-notls':
        o.append({'apiVersion': 'security.istio.io/v1', 'kind': 'PeerAuthentication', 'metadata': {'name': 'default', 'namespace': NS},
                  'spec': {'mtls': {'mode': 'DISABLE'}}})
        o.append({'apiVersion': 'networking.istio.io/v1', 'kind': 'DestinationRule', 'metadata': {'name': 'notls', 'namespace': NS},
                  'spec': {'host': f'*.{NS}.svc.cluster.local', 'trafficPolicy': {'tls': {'mode': 'DISABLE'}}}})
    elif step in ('istio-authz', 'amb-authz', 'istio-authz-l4', 'amb-authz-l4'):
        # this namespace's identity and the Service's gRPC paths; -l4: the identity only (enforced at L4, by
        # the sidecar on tcp- ports or by ztunnel). amb-authz attaches to the Service at the waypoint (an L7
        # policy picked by a workload selector would be enforced by ztunnel as DENY).
        for p in pods:
            rule = {'from': principals}
            if not step.endswith('-l4'):
                rule['to'] = [{'operation': {'paths': [f'/{KINDS[kind_of(p)][1]}/*']}}]
            where = ({'targetRefs': [{'group': '', 'kind': 'Service', 'name': p}]} if step == 'amb-authz' else
                     {'selector': {'matchLabels': {'app': p}}})
            o.append({'apiVersion': 'security.istio.io/v1', 'kind': 'AuthorizationPolicy', 'metadata': {'name': p, 'namespace': NS},
                      'spec': dict(where, action='ALLOW', rules=[rule])})
    elif step in ('istio-traffic', 'amb-traffic', 'istio-retry', 'amb-retry'):
        # retries and a request timeout on every backend Service; -traffic adds a fault filter that never
        # fires and (sidecars only: waypoints take no EnvoyFilter) the local rate limit
        if step == 'istio-traffic':
            o.append(istio_ratelimit())
        http = dict(vs_http, fault={'abort': {'percentage': {'value': 0.0}, 'httpStatus': 503}}) if step.endswith('-traffic') else vs_http
        for svc in pods:
            o.append({'apiVersion': 'networking.istio.io/v1', 'kind': 'VirtualService', 'metadata': {'name': svc, 'namespace': NS},
                      'spec': {'hosts': [svc], 'http': [dict(http, route=[{'destination': {'host': svc}}])]}})
    elif step == 'amb-waypoint':
        # the namespace's waypoint; ../overhead/run.py scales it and labels the namespace to use it
        o.append({'apiVersion': 'gateway.networking.k8s.io/v1', 'kind': 'Gateway',
                  'metadata': {'name': 'waypoint', 'namespace': NS, 'labels': {'istio.io/waypoint-for': 'service'}},
                  'spec': {'gatewayClassName': 'istio-waypoint',
                           'infrastructure': {'annotations': {'proxy.istio.io/config': json.dumps({'concurrency': WAYPOINT_WORKERS})}},
                           'listeners': [{'name': 'mesh', 'port': 15008, 'protocol': 'HBONE'}]}})
    elif step in ('istio-telemetry', 'amb-telemetry', 'istio-log', 'amb-log', 'istio-tracing', 'amb-tracing'):
        # Envoy's access log, its tracing at 1%, or both (-telemetry); a waypoint takes Telemetry through targetRefs
        log = {'accessLogging': [{'providers': [{'name': 'envoy'}]}]}
        tracing = {'tracing': [{'providers': [{'name': 'otel'}], 'randomSamplingPercentage': 1.0}]}
        spec = log if step.endswith('-log') else tracing if step.endswith('-tracing') else {**log, **tracing}
        if step.startswith('amb-'):
            spec['targetRefs'] = [{'group': 'gateway.networking.k8s.io', 'kind': 'Gateway', 'name': 'waypoint'}]
        o.append({'apiVersion': 'telemetry.istio.io/v1', 'kind': 'Telemetry', 'metadata': {'name': 'mesh', 'namespace': NS},
                  'spec': spec})
    elif step in ('istio-nometrics', 'amb-nometrics'):
        # every Istio standard metric off (Telemetry API), client and server side
        spec = {'metrics': [{'providers': [{'name': 'prometheus'}],
                             'overrides': [{'match': {'metric': 'ALL_METRICS', 'mode': 'CLIENT_AND_SERVER'}, 'disabled': True}]}]}
        if step.startswith('amb-'):
            spec['targetRefs'] = [{'group': 'gateway.networking.k8s.io', 'kind': 'Gateway', 'name': 'waypoint'}]
        o.append({'apiVersion': 'telemetry.istio.io/v1', 'kind': 'Telemetry', 'metadata': {'name': 'nometrics', 'namespace': NS},
                  'spec': spec})
    elif step == 'istio-rl':
        o.append(istio_ratelimit())
    elif step == 'dr-cb':
        # circuit breaking (connection pool limits far above the load) and outlier detection on every
        # backend Service and its canary (gw-split): Istio sidecars, or the waypoint in ambient
        for p in pods + [f'{p}-canary' for p in pods]:
            o.append({'apiVersion': 'networking.istio.io/v1', 'kind': 'DestinationRule', 'metadata': {'name': f'{p}-cb', 'namespace': NS},
                      'spec': {'host': f'{p}.{NS}.svc.cluster.local',
                               'trafficPolicy': {'connectionPool': {'tcp': {'maxConnections': 100000},
                                                                    'http': {'http2MaxRequests': 100000, 'http1MaxPendingRequests': 100000}},
                                                 'outlierDetection': {'consecutive5xxErrors': 5, 'interval': '10s',
                                                                      'baseEjectionTime': '30s', 'maxEjectionPercent': 100}}}})
    elif step in GW_STEPS:
        # Gateway API (GAMMA) HTTPRoutes on every backend Service: the same objects for Linkerd, the Istio
        # sidecars and the ambient waypoint
        if step in ('gw-split', 'gw-all'):
            o += [canary_service(p) for p in pods]
        o += [gw_route(p, step) for p in pods]
    elif step in ('cil-l4', 'cil-l7', 'cil-authz', 'cil-authz50', 'cil-header', 'cil-all'):
        # CiliumNetworkPolicy on every backend port:
        #   cil-l4       an L3/L4 rule (this namespace's pods), enforced in eBPF: no proxy
        #   cil-l7       any HTTP request from anywhere, also on the frontends' port: everything through cilium-envoy
        #   cil-authz    POST /<Service>/... from this namespace's pods
        #   cil-authz50  49 path regexes that never match, then cil-authz's rule
        #   cil-header   any request, a header added when it is missing
        #   cil-all      cil-authz's rule with the header added
        groups = dict(by_kind)
        if step == 'cil-l7':
            groups['frontend'] = [f'frontend-{FULL}']
        for k, members in groups.items():
            port, svc = GO['frontend'] if k == 'frontend' else KINDS[k]
            hit = {'method': 'POST', 'path': f'/{svc}/.*'}
            add = {'headerMatches': [{'name': CANARY_HDR, 'value': 'canary', 'mismatch': 'ADD'}]}
            ports = {'ports': [{'port': str(port), 'protocol': 'TCP'}]}
            if step == 'cil-l7':
                ports['rules'] = {'http': [{}]}
            elif step == 'cil-authz':
                ports['rules'] = {'http': [hit]}
            elif step == 'cil-authz50':
                # Cilium orders a port's rules by their matcher count: the path-only misses go before the hit
                ports['rules'] = {'http': [{'path': miss_regex(svc, i)} for i in range(1, 50)] + [hit]}
            elif step == 'cil-header':
                ports['rules'] = {'http': [add]}
            elif step == 'cil-all':
                ports['rules'] = {'http': [dict(hit, **add)]}
            src = {'fromEntities': ['all']} if step in ('cil-l7', 'cil-header') else from_ns
            o.append({'apiVersion': 'cilium.io/v2', 'kind': 'CiliumNetworkPolicy', 'metadata': {'name': k, 'namespace': NS},
                      'spec': {'endpointSelector': sel(members), 'ingress': [dict(src, toPorts=[ports])]}})
    else:
        raise SystemExit(f'unknown step {step}')
    return o


GW_STEPS = ('gw-regex', 'gw-regex50', 'gw-split', 'gw-header', 'gw-all')
CANARY_HDR = 'x-mesh-route'


def miss_regex(svc, i):
    # a path regex of this Service that no request matches, longer than the matching one, so an
    # implementation that orders regexes by length still tries it first
    return f'/{re_svc(svc)}/(v{i}|beta{i})/[A-Za-z]+'


def canary_service(p):
    # a second Service for the same pods: the 10% backend of gw-split (its port as the chart's Services in this group)
    port = KINDS[kind_of(p)][0]
    proto = 'kubernetes.io/h2c' if GROUP.startswith('l5d') and GROUP != 'l5d-opaque' else 'grpc'
    return {'apiVersion': 'v1', 'kind': 'Service', 'metadata': {'name': f'{p}-canary', 'namespace': NS},
            'spec': {'selector': {'app': p}, 'ports': [{'name': str(port), 'port': port, 'targetPort': port, 'appProtocol': proto}]}}


def gw_route(p, step):
    """The HTTPRoute (GAMMA: parentRef = the Service) of Service p for one gw- step:
      gw-regex    one rule: the Service's gRPC path as a regex + a content-type header regex
      gw-regex50  the same rule with 49 more path-only regex matches before it that never match
      gw-split    90% to p, 10% to p-canary (the same pod)
      gw-header   any request, one request header added
      gw-all      gw-regex's match, gw-header's filter, gw-split's backends and a 10 s request timeout"""
    port, svc = KINDS[kind_of(p)]
    hdr = {'type': 'RegularExpression', 'name': 'content-type', 'value': 'application/grpc.*'}
    hit = {'path': {'type': 'RegularExpression', 'value': f'/{re_svc(svc)}/[A-Za-z]+'}, 'headers': [hdr]}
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


def l5d_ratelimit(k):
    return {'apiVersion': 'policy.linkerd.io/v1alpha1', 'kind': 'HTTPLocalRateLimitPolicy', 'metadata': {'name': k, 'namespace': NS},
            'spec': {'targetRef': {'group': 'policy.linkerd.io', 'kind': 'Server', 'name': k},
                     'total': {'requestsPerSecond': 1000000}}}


def istio_ratelimit():
    # Envoy's local rate limit on every backend sidecar's inbound HTTP chain, far above the load
    return {'apiVersion': 'networking.istio.io/v1alpha3', 'kind': 'EnvoyFilter', 'metadata': {'name': 'local-ratelimit', 'namespace': NS},
            'spec': {'workloadSelector': {'labels': {'hrrole': 'backend'}},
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


GROUP = ''          # the group of this invocation (canary_service)

if __name__ == '__main__':
    group, steps = sys.argv[1], sys.argv[2:]
    assert group in GROUPS, group
    GROUP = group
    if steps:   # only the step objects (the deployment is up already)
        docs = [x for s in steps for x in step_objects(s, backend_pods())]
    else:
        docs = manifest(group)
    print('\n---\n'.join(json.dumps(d) for d in docs))
