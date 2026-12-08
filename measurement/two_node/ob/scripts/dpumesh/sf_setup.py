"""Provision shared SF prerequisites on the selected OB hosts."""
import json
from pathlib import PurePosixPath
import shlex
import time

import yaml

from lab import DPUS, DPU_RUNTIME, FUNCTION_DRIVER, HOSTS, NS, REPO, SF_REQUIRED, kjson, kube, run, save
from sf import allocated_functions, available_functions, verify_dpu_tls

ACCOUNT = 'ob-sf-dra'
RBAC_NAME = 'dpumesh-ob-sf-dra-jihoon'
UNIT = 'ob-sf-dra-rapids4.service'
PREVIOUS_UNIT = 'ob-sf-dra-1205-0541.service'
PREVIOUS_KIT = '/opt/dpumesh-ob-sf-support-1205-0541'
STATE_DIR = PurePosixPath('/var/lib/dpumesh-ob-dra-rapids4')


def ensure_access():
    fixture = REPO / 'bench/sf-identity/cluster.yaml'
    for obj in yaml.safe_load_all(fixture.read_text()):
        kind = obj['kind']
        meta = obj['metadata']
        if (kind, meta['name']) == ('ServiceAccount', 'sf-dra'):
            meta.update(name=ACCOUNT, namespace=NS)
        elif kind in ('ClusterRole', 'ClusterRoleBinding') and meta['name'] == 'dpumesh-sf-dra':
            meta['name'] = RBAC_NAME
            if kind == 'ClusterRoleBinding':
                obj['roleRef']['name'] = RBAC_NAME
                obj['subjects'] = [dict(kind='ServiceAccount', name=ACCOUNT, namespace=NS)]
        elif kind != 'DeviceClass':
            continue
        scope = ('-n', NS) if kind == 'ServiceAccount' else ()
        current = kube('get', kind, meta['name'], *scope, '--ignore-not-found', '-o', 'json')
        if not current.strip():
            kube('create', *scope, '-f', '-', data=json.dumps(obj))
            continue
        # Refuse conflicting shared definitions rather than update them in place.
        current = json.loads(current)
        for field in ('spec', 'rules', 'subjects', 'roleRef'):
            if field in obj and current.get(field) != obj[field]:
                raise RuntimeError(f'{kind}/{meta["name"]} has a different {field}')


def driver_status(node, slices, options):
    if len(available_functions(slices, node)) >= SF_REQUIRED[node]:
        return 'reuse'
    active = run(node, shlex.join(['systemctl', 'list-units', '--state=active,activating,reloading,deactivating',
                                  '--plain', '--no-legend', '--type=service'])).splitlines()
    managed = {line.split()[0] for line in active if line.split()}
    if UNIT in managed:
        raise RuntimeError(f'{node}: {UNIT} is running but has insufficient SFs; inspect its journal and token')
    previous = PREVIOUS_UNIT in managed
    if previous and not options['replace']:
        raise RuntimeError(f'{node}: {PREVIOUS_UNIT} is active; review its claims and use --replace-sf-dra')
    # Detect a manual or differently named DRA instance before taking its kubelet socket.
    processes = run(node, 'ps -C dpumesh-dra -o pid=', check=False).split()
    if previous:
        pid = run(node, shlex.join(['systemctl', 'show', '-p', 'MainPID', '--value', PREVIOUS_UNIT])).strip()
        if processes != [pid]:
            raise RuntimeError(f'{node}: another DRA process is present')
        old_state = PurePosixPath(PREVIOUS_KIT) / 'claims.json'
        run(node, shlex.join(['python3', '-c',
            'import json, pathlib, sys; p = pathlib.Path(sys.argv[1]); '
            'sys.exit("Previous DRA still holds claims" if p.exists() and json.loads(p.read_text()) else 0)',
            str(old_state)]))
    elif processes:
        raise RuntimeError(f'{node}: an existing DRA process must be reviewed before OB setup')
    kit = PurePosixPath(options['kit'])
    for name in ('dpumesh-dra', 'selected-functions'):
        run(node, shlex.join(['test', '-x', str(kit / 'bin' / name)]))
    for name in ('ca.crt', 'cert.pem', 'key.pem'):
        run(node, shlex.join(['test', '-s', str(kit / 'tls' / name)]))
    host_tls = kit / 'tls'
    dpu_tls = PurePosixPath(DPU_RUNTIME) / 'tls'
    host_ca = run(node, shlex.join(['openssl', 'x509', '-in', str(host_tls / 'ca.crt'),
                                    '-noout', '-fingerprint', '-sha256'])).strip()
    dpu_ca = run(node + 'dpu', shlex.join(['openssl', 'x509', '-in',
                   str(dpu_tls / 'ca.crt'), '-noout', '-fingerprint', '-sha256'])).strip()
    if host_ca != dpu_ca:
        raise RuntimeError(f'{node}: DRA and DPU runtime TLS CA fingerprints differ')
    run(node, shlex.join(['openssl', 'verify', '-purpose', 'sslclient',
                          '-CAfile', str(host_tls / 'ca.crt'), str(host_tls / 'cert.pem')]))
    verify_dpu_tls(node)
    return 'replace' if previous else 'start'


def start_driver(node, action, options, cluster):
    kit = PurePosixPath(options['kit'])
    token = kube('create', 'token', ACCOUNT, '-n', NS, '--duration=24h').strip()
    config = dict(apiVersion='v1', kind='Config', **{'current-context': 'dra'},
                  clusters=[dict(name='rapids4', cluster=cluster)],
                  contexts=[dict(name='dra', context=dict(cluster='rapids4', user='dra', namespace=NS))],
                  users=[dict(name='dra', user=dict(token=token))])
    # The token goes over stdin into a root-only file, outside run artifacts.
    config_path = STATE_DIR / 'kubeconfig'
    run(node, f'umask 077; install -d -m 700 {STATE_DIR} && '
              f'cat > {config_path}.new && mv -f {config_path}.new {config_path}', data=json.dumps(config))
    if action == 'replace':
        run(node, shlex.join(['systemctl', 'stop', PREVIOUS_UNIT]))
    run(node, shlex.join([
        'systemd-run', '--unit=' + UNIT, '--collect', str(kit/'bin/dpumesh-dra'),
        '--node-name', node, '--kubeconfig', str(config_path),
        '--functions-bin', str(kit/'bin/selected-functions'), '--parent-pci', '0000:0b:00.0',
        '--mounts', f'/opt/mellanox,{kit}:/opt/dpumesh',
        '--dpu-address', '192.168.100.2:4795', '--dpu-server-name', node + '-dpu',
        '--ca', str(kit/'tls/ca.crt'), '--cert', str(kit/'tls/cert.pem'), '--key', str(kit/'tls/key.pem'),
        '--state-file', str(STATE_DIR/'claims.json'),
    ]))


def provision(options):
    slices = kjson('get', 'resourceslices.resource.k8s.io')['items']
    actions = {node: driver_status(node, slices, options) for node in HOSTS}
    if 'replace' in actions.values() and allocated_functions(kjson('get', 'resourceclaims', '-A')['items']):
        raise RuntimeError(f'Active {FUNCTION_DRIVER} claims exist; refusing to replace a DRA service')
    cluster = {
        key: kube('config', 'view', '--minify', '--flatten', '--raw',
                  '-o', 'jsonpath={.clusters[0].cluster.' + key + '}').strip()
        for key in ('server', 'certificate-authority-data')
    }
    if not all(cluster.values()):
        raise RuntimeError('The current kubeconfig must provide an API URL and trusted CA')
    ensure_access()
    for node, action in actions.items():
        if action != 'reuse':
            start_driver(node, action, options, cluster)
    deadline = time.monotonic() + 60
    required = {node: SF_REQUIRED[node] for node in HOSTS}
    while True:
        slices = kjson('get', 'resourceslices.resource.k8s.io')['items']
        counts = {node: len(available_functions(slices, node)) for node in HOSTS}
        if all(counts[node] >= required[node] for node in HOSTS):
            break
        if time.monotonic() >= deadline:
            raise RuntimeError(f'Insufficient published SFs: {counts}, need '
                               f'{required}; inspect {UNIT}')
        time.sleep(1)
    save('sf-setup.json', dict(actions=actions, available_sfs=counts, service=UNIT))
