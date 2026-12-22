"""Offline checks for the OB SF manifest and pre-IP DRA publication."""
import json
import os
import shlex
import subprocess
import sys
from pathlib import Path
import tempfile
import unittest
from unittest.mock import call, patch

os.environ.setdefault('DMESH_OB_REPO', str(Path(__file__).resolve().parents[5]))
os.environ.setdefault('DMESH_OB_ACCESS', str(Path(__file__).with_name('ssh_access.py')))
# Provide run metadata for direct imports of helpers outside a rendered run.
read_text = Path.read_text
def read_fixture(path, *args, **kwargs):
    if path == Path(__file__).with_name('plan.json'):
        return json.dumps({'run_id': '0' * 32})
    return read_text(path, *args, **kwargs)
with patch.object(Path, 'read_text', read_fixture):
    import lab
    import sf


class HostSF(unittest.TestCase):
    def test_go_targets_keep_literal_service_addresses(self):
        with tempfile.TemporaryDirectory() as root, patch.object(lab, 'ROOT', Path(root)):
            (Path(root) / 'accounts.json').write_text(json.dumps(lab.ACCOUNTS))
            pods = {d['metadata']['name']: d for d in lab.render()['items'] if d['kind'] == 'Pod'}
        for name, pod in pods.items():
            if not name.startswith('frontend-'):
                continue
            command = pod['spec']['containers'][0]['command'][-1]
            self.assertIn('CART_SERVICE_ADDR=10.', command)
            values = dict(token.split('=', 1) for token in shlex.split(command) if '=' in token)
            self.assertNotIn('dmesh:///', values['PRODUCT_CATALOG_SERVICE_ADDR'])
            self.assertIn(',', values['PRODUCT_CATALOG_SERVICE_ADDR'])
        self.assertIn('PAYMENT_SERVICE_ADDR=10.',
                      pods['checkoutservice']['spec']['containers'][0]['command'][-1])

    def test_crashed_runtime_logs_use_saved_invocation(self):
        with tempfile.TemporaryDirectory() as root, \
                patch.object(lab, 'ROOT', Path(root)), \
                patch.object(lab, 'DPUS', ('jet1dpu',)), \
                patch.object(lab, 'run', side_effect=['', 'current invocation only']) as run:
            (Path(root)/'state.json').write_text(json.dumps(dict(runtime_invocations={'jet1dpu': 'a'*32})))
            lab.logs('failure')
            self.assertIn('_SYSTEMD_INVOCATION_ID='+'a'*32, run.call_args.args[1])
            self.assertNotIn('journalctl -u', run.call_args.args[1])
            self.assertEqual((Path(root)/'failure-jet1dpu.log').read_text(), 'current invocation only')

    def test_unready_transport_prevents_timed_point(self):
        import measure
        for response, attempts, error in (
                ('503', 1, 'refusing to start'),
                ('000', 1, 'refusing to start'),
                ('', 2, f'{lab.DPUS[0]}: no HTTP status')):
            with self.subTest(response=response), \
                    patch.object(lab, 'check_publication'), \
                    patch.object(lab, 'run', return_value=response) as run, \
                    patch.object(measure, 'check_host_smt') as check_host:
                with self.assertRaisesRegex(RuntimeError, error):
                    measure.point(7200)
                check_host.assert_not_called()
                self.assertEqual(run.call_count, attempts)
                self.assertIn('--max-time 5', run.call_args.args[1])
                self.assertEqual(run.call_args.kwargs['timeout'], 20)

    def test_readiness_retries_ssh_timeout_on_the_affected_dpu(self):
        timeout = subprocess.TimeoutExpired('ssh', 20)
        nodes = ('jet1dpu', 'jet2dpu')
        with patch.object(lab, 'DPUS', nodes), patch.object(lab, 'check_publication'), \
                patch.object(lab, 'run', side_effect=['200', timeout, '200']) as run:
            self.assertTrue(lab.ready())
            self.assertEqual([request.args[0] for request in run.call_args_list],
                             ['jet1dpu', 'jet2dpu', 'jet2dpu'])

    def test_empty_resource_slice_is_an_empty_pool(self):
        from sf import available_functions
        spec = dict(driver=lab.FUNCTION_DRIVER, nodeName='jet1',
                    pool=dict(name='jet1', generation=1, resourceSliceCount=1))
        for devices in (None, []):
            with self.subTest(devices=devices):
                self.assertEqual(available_functions([dict(spec=dict(spec, devices=devices))], 'jet1'), {})

    def test_missing_worker_invalidates_arm_receipt(self):
        import measure
        def snap(t, count):
            return dict(t=t, online='0-15', cpu=[0]*8,
                        extra=dict(rdma={}, runtime_threads={
                            str(i): dict(comm=f'dmesh-shard-{i}', ticks=int(t*10))
                            for i in range(count)}))
        for before, after, expected in ((15, 15, True), (0, 0, False),
                                        (15, 14, False), (14, 15, False)):
            with self.subTest(before=before, after=after):
                result = measure.arm_summary(dict(hz=100, snaps=[snap(1, before), snap(31, after)]))
                self.assertEqual(result['workers_complete'], expected)

    def test_manifest_requests_one_sf_per_native_pod(self):
        with tempfile.TemporaryDirectory() as root, patch.object(lab, 'ROOT', Path(root)):
            (Path(root) / 'accounts.json').write_text(json.dumps(lab.ACCOUNTS))
            items = lab.render()['items']
        templates = [d for d in items if d['kind'] == 'ResourceClaimTemplate']
        self.assertEqual(len(templates), 1)
        self.assertEqual(templates[0]['spec']['spec']['devices']['requests'][0]['exactly']
                         ['deviceClassName'], 'sf.dpumesh.io')
        pods = [d for d in items if d['kind'] == 'Pod']
        self.assertEqual(len(pods), lab.POD_COUNT)
        counts = {'jet1': 0, 'jet2': 0}
        for pod in pods:
            name = pod['metadata']['name']
            expected_node = lab.pod_node(name)
            self.assertEqual(pod['spec']['nodeSelector']['kubernetes.io/hostname'], expected_node)
            if lab.is_redis_pod(name):
                self.assertNotIn('resourceClaims', pod['spec'])
                continue
            counts[pod['spec']['nodeSelector']['kubernetes.io/hostname']] += 1
            self.assertEqual(pod['spec']['resourceClaims'],
                             [{'name': 'sf', 'resourceClaimTemplateName': 'sf'}])
            app = pod['spec']['containers'][0]
            self.assertEqual(app['resources']['claims'], [{'name': 'sf'}])
            self.assertNotIn('dpumesh.io/channel', json.dumps(app['resources']))
            self.assertFalse(app['securityContext']['privileged'])
            self.assertTrue(all(m['readOnly'] for m in app['volumeMounts']))
            self.assertFalse(any(v.get('hostPath', {}).get('path') == '/' or
                                 v.get('hostPath', {}).get('path', '').startswith('/dev')
                                 for v in pod['spec']['volumes']))
            self.assertIn('test -n "$DPUMESH_DEV"', app['command'][-1])
            self.assertNotIn('DPUMESH_PCI_ADDR=', app['command'][-1])
            self.assertNotIn('DPUMESH_DEV=', app['command'][-1])
        self.assertEqual(counts, lab.SF_REQUIRED)
        # Moving callers must preserve the signed node-pool request direction.
        sys.path.insert(0, str(lab.REPO))
        from control.controller.dpumesh_controller import validate_call_graph
        services = [d for d in items if d['kind'] == 'Service']
        for pod in pods:
            pod['spec']['nodeName'] = pod['spec']['nodeSelector']['kubernetes.io/hostname']
        with tempfile.TemporaryDirectory() as root:
            graph = Path(root) / 'call-graph.csv'
            graph.write_text(lab.call_graph(pods, services))
            validate_call_graph(graph, ['node_pool=jet1,jet2,15,1'], pods, services)

    def test_claim_published_before_pod_ip_and_deduplicated(self):
        uid = 'aaaaaaaa-1234-1234-1234-123456789abc'
        pod = {'metadata': {'uid': uid, 'namespace': lab.NS, 'name': 'frontend-1',
                            'labels': {'app': 'frontend-1'}},
               'spec': {'nodeName': 'jet1'}, 'status': {'phase': 'Pending'}}
        claim = {'status': {'reservedFor': [{'resource': 'pods', 'uid': uid}],
                            'allocation': {'devices': {'results': [
                                {'driver': lab.FUNCTION_DRIVER, 'pool': 'jet1', 'device': 'sf-305'}]}}}}
        facts = {'pods': [pod], 'services': [], 'endpointslices': [],
                 'resourceclaims.resource.k8s.io': [claim]}
        writes = []
        with tempfile.TemporaryDirectory() as root, patch.object(lab, 'ROOT', Path(root)), \
                patch.dict(os.environ, DMESH_OB_ACCESS=str(Path(root) / 'access.py')), \
                patch.object(lab, '_publication_nodes', None), \
                patch.object(lab, 'kjson', side_effect=lambda *args: {'items': facts[args[1]]}), \
                patch.object(lab, 'run', return_value='11' * 32) as run, \
                patch.object(lab, 'put', side_effect=lambda *args: writes.append(args)):
            lab.publish()
            documents = [args[2] for args in writes if args[1].endswith('/topology.next')]
            self.assertEqual(len(documents), 2)
            self.assertIn(f'function=jet1,305,{uid},frontend-1,-\n', documents[0])
            self.assertIn('node_pool=jet1,jet2,15,1\n', documents[0])
            self.assertNotIn('\npod=', documents[0])
            count = len(writes)
            lab.publish()
            self.assertEqual(len(writes), count)
            pod['status']['podIP'] = '10.244.0.9'
            lab.publish()
            documents = [args[2] for args in writes if args[1].endswith('/topology.next')]
            self.assertEqual(len(documents), 4)
            self.assertIn(f'pod={uid},jet1,{lab.NS},default,10.244.0.9,frontend-1\n', documents[-1])
            read_key = 'cat /etc/dpumesh/node-static.pub'
            self.assertEqual([request for request in run.call_args_list if request.args[1] == read_key],
                             [call(node, read_key) for node in lab.DPUS])
            old, new = (int(doc.splitlines()[0].split('=')[1]) for doc in (documents[0], documents[-1]))
            self.assertGreater(new, old)

    def test_capacity_ignores_old_and_incomplete_slices_and_rejects_wrong_pf(self):
        def item(generation, count=1, parent='0000:0b:00.0'):
            return {'spec': {'driver': lab.FUNCTION_DRIVER, 'nodeName': 'jet1',
                             'pool': {'name': 'jet1', 'generation': generation, 'resourceSliceCount': count},
                             'devices': [{'name': 'sf-305', 'attributes': {'parent': {'string': parent}}}]}}
        self.assertEqual(len(sf.available_functions([item(1), item(2)], 'jet1')), 1)
        self.assertEqual(sf.available_functions([item(1), item(2, count=2)], 'jet1'), {})
        self.assertEqual(sf.available_functions([item(1)], 'jet2'), {})
        with self.assertRaisesRegex(RuntimeError, 'PF0'):
            sf.available_functions([item(1, parent='0000:0b:00.1')], 'jet1')

    def test_preflight_accepts_sf_binaries_and_refuses_old_host_library(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            host = root / 'host/lib/libdpumesh.so.6'
            proxy = root / 'dpu/linkerd2-proxy/target/release/linkerd2-proxy'
            host.parent.mkdir(parents=True)
            stream = root / 'host/grpc/libdpumesh_stream.so'
            stream.parent.mkdir(parents=True)
            stream.write_bytes(b'test stream runtime')
            proxy.parent.mkdir(parents=True)
            host.write_bytes(b'new library: DPUMESH_DEV\0')
            proxy.write_bytes(b'new proxy: DMESH_FUNCTIONS\0')
            selectors = [{'cel': {'expression': 'device.driver == "function.dpumesh.io"'}}]
            with patch.object(sf, 'HOST_BUILD', str(root / 'host')), \
                    patch.object(sf, 'DPU_RUNTIME', str(root / 'dpu')), \
                    patch.object(sf, 'available_functions', return_value={i: {'attributes': {'vhca': {'int': i}}} for i in range(32)}), \
                    patch.object(sf, 'kjson', side_effect=lambda *args:
                                 {'spec': {'selectors': selectors}} if args[1].startswith('deviceclass') else {'items': [{'metadata': {'name': n}, 'status': {'conditions': [{'type': 'Ready', 'status': 'True'}]}} for n in sf.HOSTS] if args[1] == 'nodes' else []}), \
                    patch.object(sf, 'save'), \
                    patch.object(sf, 'run', side_effect=lambda node, command:
                                 subprocess.check_output(shlex.split(command), text=True, stderr=subprocess.PIPE)):
                checks = sf.preflight()
                self.assertEqual(set(checks), set(lab.HOSTS + lab.DPUS))
                config = {'experiment': {'lb': {'peer_direction': 'bidirectional'}}}
                with patch.object(sf, 'CONFIG', config):
                    with self.assertRaises(subprocess.CalledProcessError) as error:
                        sf.preflight()
                    self.assertIn('Proxy lacks bidirectional node pools', error.exception.stderr)
                    proxy.write_bytes(b'new proxy: DMESH_FUNCTIONS\0[node pool] bidirectional contract:')
                    self.assertEqual(set(sf.preflight()), set(lab.HOSTS + lab.DPUS))
                host.write_bytes(b'old library: DPUMESH_PCI_ADDR\0')
                with self.assertRaises(subprocess.CalledProcessError):
                    sf.preflight()

    def test_release_waits_for_allocated_sfs_to_return(self):
        wanted = {('jet1', 'sf-305')}
        with patch.object(sf, 'kjson', return_value={'items': []}), \
                patch.object(sf, 'available_functions', side_effect=[{}, {}, {('jet1', 'sf-305'): {}}, {}]), \
                patch.object(sf.time, 'sleep') as sleep:
            sf.wait_released(wanted)
            sleep.assert_called_once_with(1)
        with patch.object(sf, 'kjson', return_value={'items': []}), \
                patch.object(sf, 'available_functions', return_value={}):
            with self.assertRaisesRegex(RuntimeError, 'runtime retained'):
                sf.wait_released(wanted, timeout=0)


if __name__ == '__main__':
    unittest.main()
