"""Offline integration checks; the access adapter rejects all remote calls."""
import copy
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import unittest

import yaml
from ob_config import SERVICES, frontend_targets, load_config, LOADGEN
from pod_security import validate_device_isolation

REPO = Path(__file__).resolve().parents[5]
RUNNER = REPO / 'measurement/two_node/ob/scripts/run_dpumesh_sweep.py'
GENERATOR = REPO / 'measurement/two_node/ob/scripts/k8sob/gen.py'
BASE = {'services': {name: {'replicas': 1, 'node': 'jet1' if name in
        ('frontend', 'checkoutservice', 'recommendationservice') else 'jet2'} for name in SERVICES}}


class OBConfig(unittest.TestCase):
    def test_intra_targets_only_jet2_and_keeps_rapids4(self):
        for entry in self.config['services'].values():
            entry['node'] = 'jet2'
        result = self.prepare()
        self.assertEqual(result.returncode, 0, result.stderr)
        plan = json.loads((self.output / 'plan.json').read_text())
        self.assertEqual(plan['hosts'], ['jet2'])
        self.assertEqual(plan['loadgen'], LOADGEN)
        self.assertEqual(plan['orchestrator'], 'rapids4')
        self.assertEqual(plan['flow_placement'], 'least-instr')
        self.assertTrue(plan['flow_stats'])
        self.assertEqual(plan['perf_user_access'], 1)
        self.assertFalse(plan['proxy_tracing'])
        self.assertFalse(plan['flowstat_log'])
        env = dict(os.environ, DMESH_OB_REPO=str(REPO), DMESH_OB_ACCESS=str(self.adapter),
                   DMESH_OB_CONFIG=str(self.output / 'config.yaml'))
        # Exercise publication as well as manifest preparation. Any access to
        # the excluded host or DPU fails; all transport is mocked locally.
        code = '''
import lab
assert lab.HOSTS == ('jet2',) and lab.DPUS == ('jet2dpu',)
assert lab.POOL_LINES == []
try:
    lab.run('jet1', 'hostname')
except ValueError:
    pass
else:
    raise AssertionError('excluded host accepted')
calls = []
def run(node, command, **kwargs):
    assert node == 'jet2dpu', node
    return '11' * 32
lab.run = run
lab.kjson = lambda *args: {'items': []}
lab.put = lambda *args: calls.append(args)
lab.publish()
docs = [x[2] for x in calls if x[1].endswith('/topology.next')]
assert len(docs) == 1
assert 'node=jet2,' in docs[0]
assert 'jet1' not in docs[0] and 'node_pool=' not in docs[0]
'''
        subprocess.run([sys.executable, '-c', code], cwd=self.output, env=env, check=True)
        sys.path.insert(0, str(REPO / 'measurement/two_node/ob/scripts'))
        from run_linkerd_sweep import Sweep
        from unittest.mock import patch
        from types import SimpleNamespace
        baseline = Sweep(SimpleNamespace(config=self.path, output=self.root / 'linkerd',
                                         mesh='linkerd', rates=None, no_proxy_metrics=False))
        self.assertEqual(baseline.nodes, ('jet2',))
        with self.assertRaises(ValueError):
            baseline.run('jet1', 'hostname')
        with patch('run_linkerd_sweep.local', return_value='rapids4') as local:
            self.assertEqual(baseline.lg('hostname'), 'rapids4')
            local.assert_called_once_with('hostname')

    def test_reject_unrestricted_devices_before_deployment(self):
        pod = {'metadata': {'name': 'app'}, 'spec': {'containers': [{'name': 'server'}]}}
        for path in ('/', '/dev', '/dev/infiniband', '/dev/vfio/1'):
            candidate = copy.deepcopy(pod)
            candidate['spec']['volumes'] = [{'hostPath': {'path': path}}]
            with self.subTest(path=path), self.assertRaises(ValueError):
                validate_device_isolation([candidate])
        pod['spec']['initContainers'] = [{'name': 'unsafe-init', 'securityContext': {'privileged': True}}]
        with self.assertRaises(ValueError):
            validate_device_isolation([pod])

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / 'input.yaml'
        self.output = self.root / 'result'
        self.adapter = self.root / 'access.py'
        self.adapter.write_text('def remote(*args, **kwargs):\n    raise AssertionError("remote action in offline test")\n')
        self.config = copy.deepcopy(BASE)

    def prepare(self, *overrides):
        self.path.write_text(yaml.safe_dump(self.config))
        return subprocess.run([sys.executable, str(RUNNER), '--config', str(self.path),
            '--output', str(self.output), '--access-module', str(self.adapter), *overrides], capture_output=True, text=True)

    def test_experiment_yaml_reaches_plan_and_environment(self):
        self.config['experiment'] = {
            'measurement': {'rates_rps': [4200, 7000], 'warmup_s': 9, 'duration_s': 73,
                            'between_points_s': 4, 'cpu_sample_interval_s': .25},
            'statistics': {'interval_ms': 250, 'log': True},
            'lb': {'enabled': False, 'worker_instructions': True},
            'autoscale': {'enabled': True, 'saturation_instr_ps': 2_000_000_000,
                          'overload_pct': 70, 'overload_periods': 3, 'load_ms': 750,
                          'cooldown_ms': 4500, 'flow_cooldown_ms': 25000, 'steer_ms': 7000},
            'quiet': {'interval_s': 3, 'windows': 2, 'timeout_s': 100,
                      'preflight_max_cores': .2, 'main_max_cores': .25},
            'runtime': {'host_build': '/tmp/host-build', 'dpu_runtime': '/tmp/dpu-build', 'dpa_mux': 32},
        }
        result = self.prepare()
        self.assertEqual(result.returncode, 0, result.stderr)
        plan = json.loads((self.output / 'plan.json').read_text())
        expected = json.loads((self.output / 'expected-runtime-env.json').read_text())
        for key, value in {
                'DMESH_FLOW_PLACEMENT': 'round-robin', 'DMESH_FLOWSTAT_MS': '250',
                'DMESH_FLOWSTAT_LOG': '1', 'DMESH_WORKER_INSTR': '1',
                'DMESH_AUTOSCALE': '1', 'DMESH_SATURATION_INSTR_PS': '2000000000',
                'DMESH_OVERLOAD_PCT': '70', 'DMESH_OVERLOAD_PERIODS': '3', 'DMESH_LOAD_MS': '750',
                'DMESH_AUTOSCALE_COOLDOWN_MS': '4500', 'DMESH_FLOW_COOLDOWN_MS': '25000',
                'DMESH_MIGRATE_PERIOD_MS': '0', 'DMESH_MIGRATE_STEER_MS': '7000',
                'DMESH_MIGRATE_SPARE': '1', 'DMESH_SCALE_AFTER_MS': '0',
                'DMESH_DPA_MUX': '32'}.items():
            self.assertEqual(expected[key], value, key)
        self.assertEqual(plan['rates'], [4200, 7000])
        self.assertEqual((plan['warmup_s'], plan['measurement_s'], plan['cpu_sample_interval_s']), (9, 73, .25))
        effective = load_config(self.output / 'effective-config.yaml')['experiment']
        self.assertEqual(effective['quiet']['preflight_max_cores'], .2)
        self.assertEqual(effective['measurement']['duration_s'], 73)
        items = json.loads((self.output / 'manifest-rdma.json').read_text())['items']
        frontend = next(p for p in items if p['kind'] == 'Pod' and p['metadata']['name'] == 'frontend-1')
        self.assertIn('CART_SERVICE_ADDR=10.', frontend['spec']['containers'][0]['command'][-1])
        self.assertFalse((self.output / 'state.json').exists())
        self.assertFalse((self.output / 'points').exists())

    def test_lb_and_autoscale_switches_are_independent(self):
        import itertools
        for lb, autoscale in itertools.product((False, True), repeat=2):
            with self.subTest(lb=lb, autoscale=autoscale):
                self.output = self.root / f'case-{lb}-{autoscale}'
                self.config['experiment'] = {'lb': {'enabled': lb}, 'autoscale': {'enabled': autoscale}}
                result = self.prepare()
                self.assertEqual(result.returncode, 0, result.stderr)
                env = json.loads((self.output / 'expected-runtime-env.json').read_text())
                self.assertEqual(env['DMESH_FLOW_PLACEMENT'], 'least-instr' if lb else 'round-robin')
                self.assertEqual(env['DMESH_AUTOSCALE'], '1' if autoscale else '0')
                self.assertEqual(env['DMESH_MIGRATE_SPARE'], env['DMESH_AUTOSCALE'])

    def test_explicit_cli_overrides_yaml_and_effective_snapshot(self):
        self.config['experiment'] = {
            'measurement': {'rates_rps': [7000]}, 'lb': {'worker_instructions': True},
            'autoscale': {'enabled': True},
        }
        result = self.prepare('--rates', '4321', '--no-autoscale', '--no-worker-instr')
        self.assertEqual(result.returncode, 0, result.stderr)
        plan = json.loads((self.output / 'plan.json').read_text())
        self.assertEqual(plan['rates'], [4321])
        self.assertFalse(plan['worker_instr'])
        effective = load_config(self.output / 'effective-config.yaml')['experiment']
        self.assertFalse(effective['autoscale']['enabled'])
        self.assertEqual(load_config(self.output / 'config.yaml'), self.config)

    def test_invalid_experiment_settings_rejected_offline(self):
        for section, key, value in [
                ('measurement', 'duration_s', 0), ('measurement', 'warmup_s', True),
                ('measurement', 'rates_rps', [7000, 6000]), ('measurement', 'rates_rps', []),
                ('measurement', 'cpu_sample_interval_s', float('nan')),
                ('measurement', 'cpu_sample_interval_s', 10**1000),
                ('measurement', 'between_points_s', -1), ('statistics', 'interval_ms', 0),
                ('statistics', 'interval_ms', 2**64),
                ('statistics', 'log', 'false'), ('lb', 'enabled', 1), ('lb', 'policy', 'unknown'),
                ('autoscale', 'overload_pct', 101), ('autoscale', 'load_ms', 0),
                ('autoscale', 'overload_periods', 0), ('autoscale', 'steer_ms', 0),
                ('autoscale', 'enabled', 'true'), ('quiet', 'windows', 0),
                ('quiet', 'timeout_s', 1), ('runtime', 'host_build', 'relative'),
                ('runtime', 'dpa_mux', True), ('autoscale', 'typo', 150)]:
            with self.subTest(section=section, key=key, value=value):
                self.config['experiment'] = {section: {key: value}}
                self.path.write_text(yaml.safe_dump(self.config))
                with self.assertRaises(ValueError):
                    load_config(self.path)

    def test_custom_counts_placement_snapshot_and_call_graph(self):
        for name, count in {'frontend': 2, 'productcatalogservice': 2,
                            'recommendationservice': 5, 'checkoutservice': 2, 'cartservice': 2}.items():
            self.config['services'][name]['replicas'] = count
        self.config['services']['adservice']['node'] = 'jet1'
        result = self.prepare()
        self.assertEqual(result.returncode, 0, result.stderr)
        plan = json.loads((self.output / 'plan.json').read_text())
        self.assertEqual(plan['pods'], 19)
        self.assertEqual(plan['pods_per_node'], {'jet1': 10, 'jet2': 9})
        self.assertEqual(plan['sf_per_node'], {'jet1': 10, 'jet2': 8})
        self.assertEqual(plan['config'], self.config)
        self.assertEqual(load_config(self.output / 'config.yaml'), self.config)
        items = json.loads((self.output / 'manifest-rdma.json').read_text())['items']
        pods = {p['metadata']['name']: p for p in items if p['kind'] == 'Pod'}
        self.assertEqual(len(pods), 19)
        self.assertEqual(pods['adservice']['spec']['nodeSelector'], {'kubernetes.io/hostname': 'jet1'})
        services = {s['metadata']['name']: s for s in items if s['kind'] == 'Service'}
        for name, port in [('checkoutservice', 5050), ('cartservice', 7070)]:
            self.assertNotIn(name, pods)
            selector = services[name]['spec']['selector']
            for index in (1, 2):
                pod = pods[f'{name}-{index}']
                self.assertTrue(all(pod['metadata']['labels'][key] == val for key, val in selector.items()))
                command = pod['spec']['containers'][0]['command'][-1]
                self.assertIn(f'DPUMESH_SERVICE="$DPUMESH_POD_IP:{port}"', command)
                self.assertIn(f'DPUMESH_WORKLOAD={name}-{index}', command)
                self.assertEqual(len(pod['spec']['resourceClaims']), 1)
        # Recommendation's catalog target wraps at the configured count, not 4.
        graph = (self.output / 'call-graph.csv').read_text()
        self.assertIn('/recommendationservice-5,jihoon/productcatalogservice-1', graph)
        self.assertNotIn('/productcatalogservice-3', graph)
        self.assertIn('PRODUCT_CATALOG_SERVICE_ADDR=10.99.1.1:3550',
                      pods['recommendationservice-5']['spec']['containers'][0]['command'][-1])
        # Subsequent render uses the output snapshot even if the source changes.
        before = (self.output / 'manifest-rdma.json').read_text()
        self.path.write_text('invalid source after preparation')
        env = dict(os.environ, DMESH_OB_REPO=str(REPO), DMESH_OB_ACCESS=str(self.adapter))
        env.pop('DMESH_OB_CONFIG', None)
        rerender = subprocess.run([sys.executable, '-c', 'from lab import render; render()'],
                                 cwd=self.output, env=env, capture_output=True, text=True)
        self.assertEqual(rerender.returncode, 0, rerender.stderr)
        self.assertEqual((self.output / 'manifest-rdma.json').read_text(), before)
        self.assertFalse((self.output / 'state.json').exists())

    def test_default_prepare_and_yaml_overrides_legacy_environment(self):
        self.path.write_text(yaml.safe_dump(self.config))
        env = dict(os.environ, N_FE='bad', N_CAT='99', N_CUR='99', N_REC='99',
                   NODE='wrong-node', ONLY='absent', FE_RR='0')
        result = subprocess.run([sys.executable, str(GENERATOR), 'tcp', '--config', str(self.path)],
                                env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        docs = [json.loads(s) for s in result.stdout.split('\n---\n') if s.strip()]
        pods = [d for d in docs if d['kind'] == 'Pod']
        self.assertEqual(len(pods), 11)
        self.assertEqual(sum(p['spec']['nodeSelector']['kubernetes.io/hostname'] == 'jet1' for p in pods), 3)
        result = self.prepare()
        self.assertEqual(result.returncode, 0, result.stderr)
        plan = json.loads((self.output / 'plan.json').read_text())
        self.assertEqual(plan['pods'], 11)
        self.assertEqual(plan['sf_per_node'], {'jet1': 3, 'jet2': 7})

    def test_scale_config_exposes_both_nodes_to_grpc_load_balancing(self):
        self.config = load_config(RUNNER.parent.parent / 'config_inter_scale.yaml')
        self.config['experiment']['statistics']['recommendation_timing'] = True
        result = self.prepare()
        self.assertEqual(result.returncode, 0, result.stderr)
        plan = json.loads((self.output / 'plan.json').read_text())
        self.assertEqual(plan['peer_direction'], 'bidirectional')
        self.assertEqual(plan['pods_per_node'], {'jet1': 16, 'jet2': 16})
        self.assertEqual(plan['sf_per_node'], {'jet1': 15, 'jet2': 15})
        items = json.loads((self.output / 'manifest-rdma.json').read_text())['items']
        pods = {p['metadata']['name']: p for p in items if p['kind'] == 'Pod'}
        services = {s['metadata']['name']: s for s in items if s['kind'] == 'Service'}
        placements = {name: p['spec']['nodeSelector']['kubernetes.io/hostname'] for name, p in pods.items()}
        groups = {s['metadata']['name']: {placements[name] for name, p in pods.items()
                  if all(p['metadata']['labels'].get(k) == v for k, v in s['spec']['selector'].items())}
                  for s in services.values()}
        self.assertEqual(placements['redis-cart'], 'jet2')
        self.assertEqual(placements['redis-cart-replica'], 'jet1')
        self.assertEqual(groups['redis-cart'], {'jet2'})
        self.assertNotIn('redis-cart-replica', services)
        for name in ('redis-cart', 'redis-cart-replica'):
            self.assertNotIn('resourceClaims', pods[name]['spec'])
        replica = pods['redis-cart-replica']['spec']['containers'][0]
        self.assertEqual(replica['args'], ['redis-server', '--replicaof', '10.99.0.250', '6379'])
        probe = replica['readinessProbe']['exec']['command']
        redis_cli = self.root / 'redis-cli'
        redis_cli.write_text('#!/bin/sh\nprintf %s "$REDIS_TEST_INFO"\n')
        redis_cli.chmod(0o700)
        for status, syncing, ready in (('up', 0, True), ('down', 0, False), ('up', 1, False)):
            with self.subTest(status=status, syncing=syncing):
                info = f'role:slave\r\nmaster_link_status:{status}\r\nmaster_sync_in_progress:{syncing}\r\n'
                env = dict(os.environ, PATH=os.pathsep.join((str(self.root), os.defpath)), REDIS_TEST_INFO=info)
                result = subprocess.run(probe, env=env, capture_output=True, text=True)
                self.assertEqual(result.returncode == 0, ready, result.stderr)
        self.assertEqual(frontend_targets(services.values(), self.config),
                         'http://147.46.78.187:30391,http://147.46.78.187:30392,'
                         'http://147.46.78.185:30393,http://147.46.78.185:30394')
        graph = (self.output / 'call-graph.csv').read_text().splitlines()
        self.assertEqual(len(graph), 35)
        cross_node_directions = set()
        for edge in graph:
            source, destination = (name.split('/')[1] for name in edge.split(','))
            self.assertEqual(groups[destination], {'jet1', 'jet2'}, edge)
            cross_node_directions.update((a, b) for a in groups[source] for b in groups[destination] if a != b)
        self.assertEqual(cross_node_directions, {('jet1', 'jet2'), ('jet2', 'jet1')})
        for node in ('jet1', 'jet2'):
            commands = {}
            for name in ('frontend', 'checkoutservice', 'cartservice', 'recommendationservice'):
                pod = next(p for key, p in pods.items() if key.startswith(name + '-') and placements[key] == node)
                commands[name] = shlex.split(pod['spec']['containers'][0]['command'][-1])
            self.assertIn('CHECKOUT_SERVICE_ADDR=10.99.1.6:5050', commands['frontend'])
            self.assertIn('CART_SERVICE_ADDR=10.99.1.3:7070', commands['checkoutservice'])
            self.assertIn('REDIS_ADDR=10.99.0.250:6379', commands['cartservice'])
            self.assertIn(f'OB_RECOMMENDATION_TIMING_NODE={node}', commands['recommendationservice'])
        env = dict(os.environ, DMESH_OB_REPO=str(REPO), DMESH_OB_ACCESS=str(self.adapter))
        receipt = subprocess.check_output([sys.executable, '-c', 'from lab import POOL_LINES; print(*POOL_LINES)'],
                                          cwd=self.output, env=env, text=True)
        self.assertEqual(receipt.strip(), 'node_pool=jet1,jet2,15,1,bidirectional')

    def test_scale_keeps_sharded_replica_selection_local_with_asymmetric_counts(self):
        for name in ('productcatalogservice', 'recommendationservice'):
            self.config['services'][name] = {'replicas_per_node': {'jet2': 2, 'jet1': 3}}
        self.config['services']['frontend'] = {'replicas_per_node': {'jet2': 1, 'jet1': 1}}
        # Frontend on jet2 may only reach jet2's non-replicated services.
        self.config['services']['checkoutservice']['node'] = 'jet2'
        result = self.prepare()
        self.assertEqual(result.returncode, 0, result.stderr)
        graph = (self.output / 'call-graph.csv').read_text()
        self.assertIn('/frontend-2,jihoon/productcatalogservice-4', graph)
        self.assertIn('/frontend-2,jihoon/productcatalogservice-5', graph)
        self.assertNotIn('/frontend-2,jihoon/productcatalogservice-3', graph)
        self.assertIn('/recommendationservice-4,jihoon/productcatalogservice-4', graph)

    def test_reverse_rpc_direction_rejected_before_execution(self):
        self.config['services']['checkoutservice']['node'] = 'jet2'
        self.config['services']['paymentservice']['node'] = 'jet1'
        result = self.prepare()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('call graph direction violation', result.stderr)
        self.assertFalse((self.output / 'manifest-rdma.json').exists())
        self.assertFalse((self.output / 'state.json').exists())

    def test_invalid_configs(self):
        for field, value in [('replicas', 0), ('replicas', -1), ('replicas', True),
                             ('replicas', 1.5), ('replicas', '2'), ('replicas', 150), ('node', 'jet3')]:
            config = copy.deepcopy(BASE)
            config['services']['frontend'][field] = value
            with self.subTest(field=field, value=value):
                self.path.write_text(yaml.safe_dump(config))
                with self.assertRaises(ValueError):
                    load_config(self.path)
        for name, counts in [('frontend', {}), ('frontend', {'jet3': 1}),
                             ('frontend', {'jet1': 0}), ('frontend', {'jet2': True}),
                             ('frontend', {'jet1': 75, 'jet2': 75}),
                             ('redis-cart', {'jet1': 1, 'jet2': 1})]:
            with self.subTest(name=name, counts=counts):
                config = copy.deepcopy(BASE)
                config['services'][name] = {'replicas_per_node': counts}
                self.path.write_text(yaml.safe_dump(config))
                with self.assertRaises(ValueError):
                    load_config(self.path)
        for placement in ({'primary': 'jet1', 'replica': 'jet1'},
                          {'primary': 'jet2', 'replica': 'jet3'}, {'primary': 'jet2'}):
            with self.subTest(redis=placement):
                config = copy.deepcopy(BASE)
                config['services']['redis-cart'] = placement
                self.path.write_text(yaml.safe_dump(config))
                with self.assertRaises(ValueError):
                    load_config(self.path)
        for kind in ('missing', 'extra', 'redis', 'duplicate'):
            config = copy.deepcopy(BASE)
            if kind == 'missing': del config['services']['frontend']
            if kind == 'extra': config['services']['frontend']['replica'] = 1
            if kind == 'redis': config['services']['redis-cart']['replicas'] = 2
            text = yaml.safe_dump(config)
            if kind == 'duplicate': text += 'services: {}\n'
            with self.subTest(kind=kind):
                self.path.write_text(text)
                with self.assertRaises(ValueError):
                    load_config(self.path)


if __name__ == '__main__':
    unittest.main()
