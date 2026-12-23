"""Read-only preflight for the provisioned host-SF pool and current binaries."""
from lab import *


def available_functions(slices, node):
    pools = {}
    for item in slices:
        spec = item['spec']
        if spec.get('driver') != FUNCTION_DRIVER or spec.get('nodeName') != node:
            continue
        pool = spec['pool']
        pools.setdefault(pool['name'], []).append(spec)
    devices = {}
    for pool, specs in pools.items():
        generation = max(s['pool']['generation'] for s in specs)
        current = [s for s in specs if s['pool']['generation'] == generation]
        if len(current) != current[0]['pool']['resourceSliceCount']:
            continue
        for spec in current:
            for device in spec.get('devices') or []:
                parent = device.get('attributes', {}).get('parent', {}).get('string')
                if parent != '0000:0b:00.0':
                    raise RuntimeError(f'{node}: DRA SF {device["name"]} belongs to {parent}; '
                                       'OB serves host SFs on PF0 (03:00.0 / 0b:00.0)')
                devices[(pool, device['name'])] = device
    return devices


def verify_dpu_tls(host):
    dpu = host + 'dpu'
    tls = pathlib.PurePosixPath(DPU_RUNTIME) / 'tls'
    command = shlex.join(['openssl', 'verify', '-purpose', 'sslserver',
                          '-verify_hostname', host + '-dpu', '-CAfile',
                          str(tls / 'ca.crt'), str(tls / 'cert.pem')])
    try:
        run(dpu, command)
    except RuntimeError as error:
        raise RuntimeError(f'{dpu}: OB mTLS certificate validation failed in {tls}: {error}') from error


def preflight():
    nodes = kjson('get', 'nodes')['items']
    for node in HOSTS:
        if not any(n['metadata']['name'] == node and any(
                c['type'] == 'Ready' and c['status'] == 'True'
                for c in n.get('status', {}).get('conditions', [])) for n in nodes):
            raise RuntimeError(f'{node} not Ready')
    device_class = kjson('get', 'deviceclass.resource.k8s.io', FUNCTION_CLASS)
    selectors = device_class.get('spec', {}).get('selectors', [])
    expected = [{'cel': {'expression': 'device.driver == "function.dpumesh.io"'}}]
    if selectors != expected:
        raise RuntimeError(f'{FUNCTION_CLASS}: expected selector for {FUNCTION_DRIVER}')
    slices = kjson('get', 'resourceslices.resource.k8s.io')['items']
    selected = {}
    for node in HOSTS:
        count = SF_REQUIRED[node]
        available = available_functions(slices, node)
        if len(available) < count:
            raise RuntimeError(f'{node}: need {count} free host SFs, found {len(available)}; '
                               'provision the PF0 SF pool and start control/host/dra first')
        selected[node] = sorted(device['attributes']['vhca']['int'] for device in available.values())
    save('selected-sfs.json', selected)
    checks = {}
    for node in HOSTS:
        stream = str(pathlib.PurePosixPath(HOST_BUILD) / 'grpc/libdpumesh_stream.so')
        try:
            run(node, shlex.join(['test', '-s', stream]))
        except RuntimeError as error:
            raise RuntimeError(
                f'{node}: Host gRPC stream library check failed at {stream}. '
                'Set --host-build to the build directory on each experiment Host.'
            ) from error
        path = str(pathlib.PurePosixPath(HOST_BUILD) / 'lib/libdpumesh.so.6')
        code = ('from pathlib import Path; import hashlib; '
                f'data=Path({path!r}).read_bytes(); '
                'assert b"DPUMESH_DEV\\0" in data, "Host library lacks SF support"; '
                'print(hashlib.sha256(data).hexdigest())')
        checks[node] = run(node, 'python3 -c ' + shlex.quote(code)).strip()
    for node in DPUS:
        path = str(pathlib.PurePosixPath(DPU_RUNTIME) / 'linkerd2-proxy/target/release/linkerd2-proxy')
        direction_check = ('assert b"bidirectional contract:" in data, "Proxy lacks bidirectional node pools"; '
                           if bidirectional(CONFIG) and len(HOSTS) == 2 else '')
        code = ('from pathlib import Path; import hashlib; '
                f'data=Path({path!r}).read_bytes(); '
                'assert b"DMESH_FUNCTIONS\\0" in data, "Proxy lacks SF support"; '
                f'{direction_check}'
                'print(hashlib.sha256(data).hexdigest())')
        checks[node] = run(node, 'python3 -c ' + shlex.quote(code)).strip()
    save('sf-preflight.json', dict(driver=FUNCTION_DRIVER, parent_pci='0000:0b:00.0',
                                    host_build=HOST_BUILD, dpu_runtime=DPU_RUNTIME, sha256=checks))
    return checks


def allocated_functions(claims):
    return {(result['pool'], result['device'])
            for claim in claims
            for result in claim.get('status', {}).get('allocation', {}).get('devices', {}).get('results', [])
            if result.get('driver') == FUNCTION_DRIVER}


def wait_released(allocated, timeout=120):
    # Unprepare may return while RELEASE is still pending in the DRA driver.
    # Keep the DPU alive until each of this run's SFs is offered again.
    deadline = time.monotonic() + timeout
    while allocated:
        slices = kjson('get', 'resourceslices.resource.k8s.io')['items']
        available = set().union(*(set(available_functions(slices, node)) for node in HOSTS))
        allocated = allocated - available
        if not allocated:
            return
        if time.monotonic() >= deadline:
            raise RuntimeError(f'SFs still awaiting DPU release: {sorted(allocated)}; runtime retained')
        time.sleep(1)
