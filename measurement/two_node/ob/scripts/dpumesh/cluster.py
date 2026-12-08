"""Fixed OB control plane; run_remote executes locally on rapids4."""
import json
import shlex
from urllib.parse import urlparse
from accounts import LOADGEN_HOME

CONTROL_PLANE = 'rapids4'
API_ENDPOINT = '10.200.0.4:6443'
API_ENDPOINTS = {API_ENDPOINT, 'rapids4.snu.ac.kr:6443', '147.46.78.169:6443'}
KUBECONFIG = LOADGEN_HOME + '/.kube/config'


def kubectl(run_remote, *args, **kwargs):
    return run_remote(shlex.join(['kubectl', '--kubeconfig=' + KUBECONFIG,
                                 *map(str, args)]), **kwargs)


def validate_control_plane(run_remote):
    """Reject an old jet2 cluster even if its admin.conf was copied to rapids4."""
    def get(*args):
        return json.loads(kubectl(run_remote, *args, '-o', 'json'))
    config = get('config', 'view', '--minify')
    endpoint = config['clusters'][0]['cluster']['server']
    if urlparse(endpoint).scheme != 'https' or urlparse(endpoint).netloc not in API_ENDPOINTS:
        raise RuntimeError(f'Expected Kubernetes API at {API_ENDPOINT}, got {endpoint}')
    nodes = get('get', 'nodes')['items']
    controls = {n['metadata']['name'] for n in nodes if any(k in n['metadata'].get('labels', {})
                for k in ('node-role.kubernetes.io/control-plane', 'node-role.kubernetes.io/master'))}
    if controls != {CONTROL_PLANE}:
        raise RuntimeError(f'Expected rapids4 as sole Kubernetes control plane, got {sorted(controls)}')
    pods = get('get', 'pods', '-n', 'kube-system')['items']
    for component in ('kube-apiserver', 'kube-controller-manager', 'kube-scheduler', 'etcd'):
        matches = [p for p in pods if p['metadata'].get('labels', {}).get('component') == component]
        if not matches or any(p['spec'].get('nodeName') != CONTROL_PLANE or
                not any(c['type'] == 'Ready' and c['status'] == 'True'
                        for c in p.get('status', {}).get('conditions', [])) for p in matches):
            raise RuntimeError(f'{component} must be Ready on rapids4 only')
    return {'control_plane': CONTROL_PLANE, 'api_endpoint': endpoint}
