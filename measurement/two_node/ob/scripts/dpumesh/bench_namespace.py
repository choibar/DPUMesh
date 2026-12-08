"""Scope OB resources and Service selectors to one run in the existing namespace."""

NAMESPACE = 'jihoon'
RUN_LABEL = 'bench.dpumesh.io/ob-run'


def scope_manifest(items, run_id):
    for item in items:
        kind = item['kind']
        if kind not in ('Pod', 'Service', 'ResourceClaimTemplate'):
            raise ValueError(f'Unexpected OB resource kind: {kind}')
        metadata = item['metadata']
        metadata['namespace'] = NAMESPACE
        metadata.setdefault('labels', {})[RUN_LABEL] = run_id
        if kind == 'Service':
            item['spec']['selector'][RUN_LABEL] = run_id
        elif kind == 'ResourceClaimTemplate':
            item['spec'].setdefault('metadata', {}).setdefault('labels', {})[RUN_LABEL] = run_id


def owns(item, run_id):
    metadata = item['metadata']
    return metadata.get('namespace') == NAMESPACE and metadata.get('labels', {}).get(RUN_LABEL) == run_id


def require_available(kjson, items):
    kinds = {'Pod': 'pods', 'Service': 'services',
             'ResourceClaimTemplate': 'resourceclaimtemplates.resource.k8s.io'}
    resources = ','.join(sorted({kinds[item['kind']] for item in items}))
    existing = kjson('get', resources, '-n', NAMESPACE)['items']
    names = {(obj['kind'], obj['metadata']['name']) for obj in existing}
    collisions = sorted(names & {(obj['kind'], obj['metadata']['name']) for obj in items})
    if collisions:
        raise RuntimeError(f'{NAMESPACE} already contains OB resource names: {collisions}')
