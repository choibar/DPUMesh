"""Reject management-network comparisons without making remote changes."""
import json
from pathlib import Path
import shlex
import unittest
from network import load_network, validate_network, route_args


class UnderlayTests(unittest.TestCase):
    def setUp(self):
        self.cfg = load_network(Path(__file__).resolve().parents[1] / 'cluster/network.yaml')
        self.calls = []
        self.route_dev = 'ens4f0np0'
        self.speed = 200000
        self.endpoint = None

    def kube(self, *args):
        if 'configmap' in args:
            return json.dumps({'data': {'routing-mode': 'tunnel', 'tunnel-protocol': 'vxlan'}})
        native = 'ciliumnodes' in args
        return json.dumps({'items': [{'metadata': {'name': n}, 'spec' if native else 'status': {'addresses': [
            {'type': 'InternalIP', 'ip' if native else 'address': self.endpoint or w['node_ip']}]}}
            for n, w in self.cfg['workers'].items()]})

    def remote(self, node, command):
        self.calls.append((node, command))
        own = self.cfg['workers'][node]
        remote = self.cfg['workers']['jet2' if node == 'jet1' else 'jet1']
        args = shlex.split(command)
        if args[:4] == ['ip', '-j', 'address', 'show']:
            return json.dumps([{'ifname': 'ens4f0np0', 'mtu': 1500, 'addr_info': [
                {'local': own['data_address'].split('/')[0], 'prefixlen': 24}]},
                {'ifname': 'enp68s0', 'addr_info': [{'local': own['node_ip'], 'prefixlen': 24}]}])
        if args[:4] == ['ip', '-j', 'route', 'get']:
            route = {'dev': self.route_dev}
            if remote['node_ip'] != remote['data_address'].split('/')[0]:
                route['gateway'] = remote['data_address'].split('/')[0]
            return json.dumps([route])
        if command.endswith('/speed'):return str(self.speed)
        if command.endswith('/carrier'):return '1'
        if args[0] == 'ping':return ''
        raise AssertionError(command)

    def test_both_workers_use_data_link(self):
        result = validate_network(self.cfg, ('jet1', 'jet2'), self.remote, self.kube)
        self.assertEqual(set(result['hosts']), {'jet1', 'jet2'})
        self.assertIsNone(route_args(self.cfg, 'jet1'))

    def test_management_node_ips_use_explicit_next_hop(self):
        self.cfg['workers']['jet1']['node_ip'] = '147.46.78.187'
        self.cfg['workers']['jet2']['node_ip'] = '147.46.78.185'
        validate_network(self.cfg, ('jet1', 'jet2'), self.remote, self.kube)
        self.assertEqual(route_args(self.cfg, 'jet1'), ['147.46.78.185/32', 'via', '10.200.0.2',
                         'dev', 'ens4f0np0', 'src', '147.46.78.187'])

    def test_management_route_is_rejected(self):
        self.route_dev = 'enp68s0'
        with self.assertRaisesRegex(RuntimeError, 'wrong underlay'):
            validate_network(self.cfg, ('jet1', 'jet2'), self.remote, self.kube)

    def test_low_speed_or_wrong_tunnel_endpoint_is_rejected(self):
        self.speed = 1000
        with self.assertRaisesRegex(RuntimeError, 'speed=1000'):
            validate_network(self.cfg, ('jet1', 'jet2'), self.remote, self.kube)
        self.endpoint = '147.46.78.187'
        with self.assertRaisesRegex(RuntimeError, 'unexpected tunnel endpoint'):
            validate_network(self.cfg, ('jet1', 'jet2'), self.remote, self.kube)

    def test_intra_does_not_contact_jet1_or_require_inter_node_link(self):
        def forbidden(*args):raise AssertionError('Remote access in intra-node network check')
        self.assertEqual(validate_network(self.cfg, ('jet2',), forbidden, forbidden)['scope'], 'intra-node')


if __name__ == '__main__':
    unittest.main()
