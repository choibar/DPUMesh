"""Host-built OB runtimes without host device access or a host-root mount."""
import concurrent.futures
import json
from accounts import APP_USER, APP_UID, APP_GID, APP_HOME
from redis_fixture import is_redis_pod


def host_runtime(pod, extra_paths=()):
    spec = pod['spec']
    container = spec['containers'][0]
    script = container['command'][-1]
    container.update(image='bench/echo-grpc:batch500us-20261028', imagePullPolicy='Never')
    # Only the launcher raises memlock and changes UID. The application runs
    # as the original benchmark user, without effective capabilities.
    container['securityContext'] = {
        'privileged': False, 'allowPrivilegeEscalation': False, 'runAsUser': 0,
        'capabilities': {'drop': ['ALL'], 'add': ['SYS_RESOURCE', 'SETUID', 'SETGID']}}
    container['command'] = ['/bin/bash', '-c',
        f'ulimit -l unlimited && exec /usr/bin/setpriv --reuid={APP_UID} --regid={APP_GID} '
        '--init-groups /bin/bash -c "$0"', script]
    paths = ['/usr', APP_HOME, '/opt/mellanox', '/etc/passwd', '/etc/group', *extra_paths]
    paths = list(dict.fromkeys(paths))
    spec['volumes'] = [dict(name=f'runtime-{i}', hostPath=dict(path=path,
        type='File' if path in ('/etc/passwd', '/etc/group') else 'Directory'))
        for i, path in enumerate(paths)]
    container['volumeMounts'] = [dict(name=f'runtime-{i}', mountPath=path, readOnly=True)
                                for i, path in enumerate(paths)]
    spec['automountServiceAccountToken'] = False


def validate_device_isolation(pods, sf=False):
    """Fail before deployment if a template reintroduces unrestricted devices."""
    for pod in pods:
        spec = pod['spec']
        for c in spec.get('containers', []) + spec.get('initContainers', []):
            if c.get('securityContext', {}).get('privileged'):
                raise ValueError(f"{pod['metadata']['name']}/{c['name']}: privileged forbidden")
        for volume in spec.get('volumes', []):
            path = volume.get('hostPath', {}).get('path', '')
            if path == '/' or path == '/dev' or path.startswith('/dev/'):
                raise ValueError(f"{pod['metadata']['name']}: host device/root mount forbidden: {path}")
        claims = spec.get('resourceClaims', [])
        if sf and not is_redis_pod(pod['metadata']['name']):
            if claims != [{'name': 'sf', 'resourceClaimTemplateName': 'sf'}]:
                raise ValueError('Every DPUMesh application must request its own SF')
        elif claims:
            raise ValueError('TCP/Redis Pods must not request SF devices')


def verify_devices(pods, kube, sf=False):
    """Check the real application namespace, including CDI-injected devices."""
    validate_device_isolation(pods, sf=sf)
    code = '''import glob,json,os,pathlib,pwd
status=dict(x.split(':',1) for x in pathlib.Path('/proc/1/status').read_text().splitlines() if ':' in x)
devices=glob.glob('/dev/infiniband/*')
dev=os.environ.get('DPUMESH_DEV','')
expected=[str(pathlib.Path('/dev/infiniband')/pathlib.Path(x).name) for x in glob.glob('/sys/class/infiniband/'+dev+'/device/infiniband_verbs/uverbs*')] if dev else []
print(json.dumps(dict(uid=status['Uid'].strip(),gid=status['Gid'].strip(),user=pwd.getpwuid(int(status['Uid'].split()[0])).pw_name,cap_eff=status['CapEff'].strip(),no_new_privs=status['NoNewPrivs'].strip(),devices=devices,dev=dev,expected=expected)))'''
    def verify(pod):
        name = pod['metadata']['name']
        output = kube('exec', '-n', pod['metadata']['namespace'], name, '-c', 'server',
                      '--', '/usr/bin/python3', '-c', code)
        value = json.loads(output)
        if value['user'] != APP_USER or set(value['gid'].split()) != {str(APP_GID)}:
            raise RuntimeError(f'{name}: application account/GID mismatch: {value}')
        if set(value['uid'].split()) != {str(APP_UID)} or int(value['cap_eff'], 16) or value['no_new_privs'] != '1':
            raise RuntimeError(f'{name}: application privilege check failed: {value}')
        if sf:
            if not value['dev'] or len(value['expected']) != 1 or value['devices'] != value['expected']:
                raise RuntimeError(f'{name}: expected only its allocated SF uverbs node: {value}')
        elif value['devices']:
            raise RuntimeError(f'{name}: TCP baseline unexpectedly has RDMA devices: {value}')
        return name, value

    # Keep API/exec concurrency bounded and join outstanding checks before
    # propagating an error to deployment cleanup.
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        return dict(pool.map(verify, (pod for pod in pods if not is_redis_pod(pod['metadata']['name']))))
