"""Shared, offline OB replica/placement configuration (requires PyYAML)."""
from pathlib import Path

import yaml
from accounts import LOCAL_USER
from experiment_config import validate_experiment
from redis_fixture import REDIS_PRIMARY, REDIS_REPLICA

NODES = ('jet1', 'jet2')
LOADGEN = LOCAL_USER + '@rapids4.snu.ac.kr'

def experiment_hosts(config):
    hosts = tuple(node for node, count in counts_per_node(config).items() if count)
    if hosts not in (('jet2',), ('jet1', 'jet2')):
        raise ValueError('OB intra-node requires jet2; inter-node requires jet1 and jet2')
    return hosts


def bidirectional(config):
    return config.get('experiment', {}).get('lb', {}).get('peer_direction') == 'bidirectional'

REPLICA_ENV = {'frontend': 'N_FE', 'productcatalogservice': 'N_CAT',
               'currencyservice': 'N_CUR', 'recommendationservice': 'N_REC'}
SERVICES = (*REPLICA_ENV, 'checkoutservice', 'cartservice', 'shippingservice',
            'adservice', 'emailservice', 'paymentservice', REDIS_PRIMARY)


class UniqueLoader(yaml.SafeLoader):
    """Reject duplicate keys so a typo cannot silently override placement."""


def _mapping(loader, node):
    result = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node)
        if not isinstance(key, str) or key in result:
            raise ValueError(f'YAML key must be a unique string: {key!r}')
        result[key] = loader.construct_object(value_node)
    return result


UniqueLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _mapping)


def load_config(path):
    data = yaml.load(Path(path).read_text(), Loader=UniqueLoader)
    if not isinstance(data, dict) or 'services' not in data or set(data) - {'services', 'experiment'}:
        raise ValueError('OB config must contain services and optionally experiment')
    if 'experiment' in data:
        validate_experiment(data['experiment'])
    services = data['services']
    if not isinstance(services, dict) or set(services) != set(SERVICES):
        raise ValueError('services must contain exactly: ' + ', '.join(SERVICES))
    for name, entry in services.items():
        if name == REDIS_PRIMARY and isinstance(entry, dict) and set(entry) == {'primary', 'replica'}:
            if any(node not in NODES for node in entry.values()) or entry['primary'] == entry['replica']:
                raise ValueError('redis-cart: primary and replica must use different nodes (jet1 and jet2)')
            continue
        if not isinstance(entry, dict) or set(entry) not in ({'replicas', 'node'}, {'replicas_per_node'}):
            options = 'replicas and node, or replicas_per_node'
            if name == REDIS_PRIMARY:
                options += ', or primary and replica'
            raise ValueError(f'{name}: specify {options}')
        if 'replicas_per_node' in entry:
            counts = entry['replicas_per_node']
            if not isinstance(counts, dict) or not counts or set(counts) - set(NODES):
                raise ValueError(f'{name}: replicas_per_node must map jet1 and/or jet2 to Pod counts')
        else:
            if entry['node'] not in NODES:
                raise ValueError(f'{name}: node must be jet1 or jet2')
            counts = replicas_by_node(entry)
        # Frontend VIPs start at .101; .250 is reserved for Redis. Shared
        # backend Services use the harness DPUMESH_BACKEND_MAX=32 limit.
        maximum = 149 if name == 'frontend' else 32
        if name in REPLICA_ENV and name != 'frontend' and not bidirectional(data):
            maximum = 255
        if any(type(count) is not int or count < 1 for count in counts.values()) or sum(counts.values()) > maximum:
            raise ValueError(f'{name}: replica counts must be positive integers with a total in 1..{maximum}')
        if name == REDIS_PRIMARY and sum(counts.values()) != 1:
            raise ValueError('redis-cart: use one Pod or specify primary and replica nodes')
    return data


def service_for_pod(name):
    for service in SERVICES:
        if name == service or (name.startswith(service + '-') and name[len(service) + 1:].isdigit()):
            return service
    raise ValueError(f'Unknown OB Pod: {name}')


def pod_node(config, name):
    if name == REDIS_REPLICA:
        return config['services'][REDIS_PRIMARY]['replica']
    service = service_for_pod(name)
    index = 1 if service == name else int(name.rsplit('-', 1)[1])
    nodes = replica_nodes(config, service)
    if not 1 <= index <= len(nodes):
        raise ValueError(f'Unknown OB Pod: {name}')
    return nodes[index - 1]


def replicas_by_node(entry):
    if 'primary' in entry:
        return {entry['primary']: 1, entry['replica']: 1}
    if 'replicas_per_node' in entry:
        return {node: entry['replicas_per_node'][node] for node in NODES if node in entry['replicas_per_node']}
    return {entry['node']: entry['replicas']}


def replica_nodes(config, service):
    return tuple(node for node, count in replicas_by_node(config['services'][service]).items()
                 for _ in range(count))


def local_replica_indices(config, service, node):
    nodes = replica_nodes(config, service)
    local = [i for i, host in enumerate(nodes, 1) if node == host]
    return local or list(range(1, len(nodes) + 1))


def counts_per_node(config, sf=False):
    counts = dict.fromkeys(NODES, 0)
    for name, entry in config['services'].items():
        if not sf or name != REDIS_PRIMARY:
            for node, count in replicas_by_node(entry).items():
                counts[node] += count
    return counts


def frontend_targets(services, config):
    addresses = {'jet1': '147.46.78.187', 'jet2': '147.46.78.185'}
    targets = []
    for service in services:
        name = service['metadata']['name']
        if name.startswith('frontend-'):
            address = addresses[pod_node(config, name)]
            targets.append(f"http://{address}:{service['spec']['ports'][0]['nodePort']}")
    return ','.join(targets)
