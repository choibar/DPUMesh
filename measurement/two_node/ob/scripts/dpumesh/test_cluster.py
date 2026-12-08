"""Control-plane placement checks without connecting to a cluster."""
import json
import shlex
import unittest
from cluster import kubectl, validate_control_plane, KUBECONFIG


class ClusterPlacement(unittest.TestCase):
    def transport(self, control='rapids4', server='https://10.200.0.4:6443', component_node=None):
        def remote(command, **kwargs):
            args = shlex.split(command)
            self.assertEqual(args[:2], ['kubectl', '--kubeconfig=' + KUBECONFIG])
            if 'view' in args:
                return json.dumps({'clusters': [{'cluster': {'server': server}}]})
            if 'nodes' in args:
                return json.dumps({'items': [{'metadata': {'name': control, 'labels': {
                    'node-role.kubernetes.io/control-plane': ''}}}]})
            return json.dumps({'items': [{'metadata': {'labels': {'component': name}},
                'spec': {'nodeName': component_node or control},
                'status': {'conditions': [{'type': 'Ready', 'status': 'True'}]}}
                for name in ('kube-apiserver', 'kube-controller-manager', 'kube-scheduler', 'etcd')]})
        return remote

    def test_rapids4_control_plane(self):
        self.assertEqual(validate_control_plane(self.transport())['control_plane'], 'rapids4')
        self.assertEqual(validate_control_plane(self.transport(server='https://147.46.78.169:6443'))['control_plane'], 'rapids4')

    def test_reject_old_api_or_worker_control_plane(self):
        for kwargs in ({'server': 'https://jet2:6443'}, {'control': 'jet2'}, {'component_node': 'jet2'}):
            with self.subTest(kwargs=kwargs), self.assertRaises(RuntimeError):
                validate_control_plane(self.transport(**kwargs))

    def test_stdin_and_arguments_are_preserved(self):
        calls = []
        kubectl(lambda *a, **k: calls.append((a, k)), 'apply', '-f', '-', data=b'{"kind":"List"}')
        self.assertEqual(shlex.split(calls[0][0][0])[-3:], ['apply', '-f', '-'])
        self.assertEqual(calls[0][1]['data'], b'{"kind":"List"}')
