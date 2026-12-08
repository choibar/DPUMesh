"""Explicit PF0 underlay contract; validation never mutates a host or cluster."""
import ipaddress
import json
from pathlib import Path
import re
import shlex

from ob_config import UniqueLoader
import yaml


def load_network(path):
    cfg = yaml.load(Path(path).read_text(), Loader=UniqueLoader)
    if not isinstance(cfg, dict) or set(cfg) != {'interface', 'minimum_speed_mbps', 'routing_mode', 'tunnel_protocol', 'workers'}:
        raise ValueError('Invalid cluster network configuration keys')
    if not re.fullmatch(r'[a-zA-Z0-9_.-]+', cfg['interface']):
        raise ValueError('Invalid interface')
    if type(cfg['minimum_speed_mbps']) is not int or cfg['minimum_speed_mbps'] < 100000:
        raise ValueError('Expected a high-speed data link (at least 100000 Mbps)')
    if (cfg['routing_mode'], cfg['tunnel_protocol']) != ('tunnel', 'vxlan'):
        raise ValueError('This configuration requires Cilium VXLAN')
    if set(cfg['workers']) != {'jet1', 'jet2'}:
        raise ValueError('Specify jet1 and jet2')
    for worker in cfg['workers'].values():
        if set(worker) != {'node_ip', 'data_address'}:
            raise ValueError('Specify node_ip and data_address')
        ipaddress.IPv4Address(worker['node_ip'])
        ipaddress.IPv4Interface(worker['data_address'])
    a, b = cfg['workers'].values()
    aa, bb = (ipaddress.IPv4Interface(x['data_address']) for x in (a, b))
    if aa.network != bb.network or aa.ip == bb.ip or a['node_ip'] == b['node_ip']:
        raise ValueError('Workers need unique addresses on one data subnet')
    node_ips = (ipaddress.IPv4Address(a['node_ip']), ipaddress.IPv4Address(b['node_ip']))
    if node_ips != (aa.ip, bb.ip) and any(ip in aa.network for ip in node_ips):
        raise ValueError('Use both PF0 addresses as node IPs, or keep both node IPs outside the data subnet')
    return cfg


def peer(cfg, node):
    return next(value for name, value in cfg['workers'].items() if name != node)


def route_args(cfg, node):
    remote = peer(cfg, node)
    gateway = str(ipaddress.IPv4Interface(remote['data_address']).ip)
    if remote['node_ip'] == gateway:
        return None  # The peer is on the connected PF0 subnet.
    return [remote['node_ip'] + '/32', 'via', gateway,
            'dev', cfg['interface'], 'src', cfg['workers'][node]['node_ip']]


def inspect_link(cfg, node, run):
    dev = cfg['interface']
    addresses = json.loads(run(node, shlex.join(['ip', '-j', 'address', 'show'])))
    link = next((a for a in addresses if a['ifname'] == dev), None)
    own = cfg['workers'][node]
    wanted = ipaddress.IPv4Interface(own['data_address'])
    if not link or not any(a.get('local') == str(wanted.ip) and a.get('prefixlen') == wanted.network.prefixlen
                           for a in link.get('addr_info', [])):
        raise RuntimeError(f'{node}: configure {own["data_address"]} on {dev} first')
    if not any(a.get('local') == own['node_ip'] for link_info in addresses for a in link_info.get('addr_info', [])):
        raise RuntimeError(f'{node}: configured Kubernetes node_ip is not a local address')
    speed = int(run(node, f'cat /sys/class/net/{dev}/speed').strip())
    carrier = run(node, f'cat /sys/class/net/{dev}/carrier').strip()
    if carrier != '1' or speed < cfg['minimum_speed_mbps']:
        raise RuntimeError(f'{node}: {dev} carrier={carrier}, speed={speed} Mbps')
    return {'interface': dev, 'speed_mbps': speed, 'mtu': link['mtu']}


def inspect_route(cfg, node, run):
    remote = peer(cfg, node)
    routes = json.loads(run(node, shlex.join(['ip', '-j', 'route', 'get', remote['node_ip'],
                                             'from', cfg['workers'][node]['node_ip']])))
    route = route_args(cfg, node)
    gateway = route[2] if route else None
    if len(routes) != 1 or routes[0].get('dev') != cfg['interface'] or routes[0].get('gateway') != gateway:
        raise RuntimeError(f'{node}: Cilium peer route uses the wrong underlay: {routes}; '
                           f'expected {cfg["interface"]} with gateway {gateway}')
    return routes[0]


def validate_network(cfg, hosts, run, kube):
    # Intra-node OB must not connect to jet1 or require a worker-to-worker link.
    if tuple(hosts) == ('jet2',):
        return {'scope': 'intra-node', 'inter_node_underlay': 'not used'}
    if set(hosts) != {'jet1', 'jet2'}:
        raise ValueError('Unexpected OB hosts')
    cm = json.loads(kube('get', 'configmap', 'cilium-config', '-n', 'kube-system', '-o', 'json'))['data']
    if cm.get('routing-mode') != cfg['routing_mode'] or cm.get('tunnel-protocol') != cfg['tunnel_protocol']:
        raise RuntimeError('Cilium is not using the configured VXLAN routing mode')
    # Both Kubernetes and Cilium must advertise the PF0-routed tunnel endpoints.
    for resource, field in [('nodes', 'status'), ('ciliumnodes', 'spec')]:
        objects = json.loads(kube('get', resource, '-o', 'json'))['items']
        for node in hosts:
            obj = next((o for o in objects if o['metadata']['name'] == node), {})
            ips = {a['ip' if field == 'spec' else 'address'] for a in obj.get(field, {}).get('addresses', [])
                   if a['type'] == 'InternalIP'}
            if ips != {cfg['workers'][node]['node_ip']}:
                raise RuntimeError(f'{resource}/{node}: unexpected tunnel endpoint {ips}')
    result = {'scope': 'inter-node', 'config': cfg, 'hosts': {}}
    for node in hosts:
        link = inspect_link(cfg, node, run)
        link['route'] = inspect_route(cfg, node, run)
        run(node, shlex.join(['ping', '-n', '-c', '2', '-W', '2', '-I', cfg['workers'][node]['node_ip'],
                             peer(cfg, node)['node_ip']]))
        result['hosts'][node] = link
    return result
