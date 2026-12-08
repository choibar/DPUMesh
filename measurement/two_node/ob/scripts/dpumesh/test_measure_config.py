"""Timing integration with synthetic k6/CPU receipts; no workload or SSH."""
import json
import os
from pathlib import Path
import shlex
import tempfile
import unittest
from unittest.mock import patch

os.environ.setdefault('DMESH_OB_REPO', str(Path(__file__).resolve().parents[5]))
os.environ.setdefault('DMESH_OB_ACCESS', str(Path(__file__).with_name('ssh_access.py')))
read_text = Path.read_text


def read_fixture(path, *args, **kwargs):
    if path == Path(__file__).with_name('plan.json'):
        return json.dumps({'run_id': '0' * 32})
    return read_text(path, *args, **kwargs)


with patch.object(Path, 'read_text', read_fixture):
    import lab

import load
import measure
import quiet
from experiment_config import plan_options, validate_experiment


class TimingConfiguration(unittest.TestCase):
    def test_nondefault_duration_controls_k6_cpu_window_timeouts_and_rps(self):
        plan = plan_options(validate_experiment({'measurement': {
            'warmup_s': 7, 'duration_s': 19, 'cpu_sample_interval_s': .25}}))
        env = load.load_environment(dict(tag='test', rate=7000, target='http://example',
                                         warmup_s=7, measurement_s=19), Path('/tmp'))
        self.assertEqual((env['WARM_S'], env['MEASURE_S']), ('7', '19'))
        requests, collectors, waiters = [], [], []

        def cpu(request, timeout):
            requests.append(request)
            collectors.append(timeout)
            return json.dumps(dict(snaps=[{'t': t} for t in request['at']], missing=[]))

        def remote(node, command, data, timeout):
            return cpu(json.loads(data), timeout)

        def local(command, timeout=120):
            if command.startswith('echo '):
                return cpu(json.loads(shlex.split(command)[1]), timeout)
            if 'nohup' in command:
                return '123'
            if '.phase.json' in command:
                return json.dumps(dict(setup_at=100))
            if command.startswith('for i in '):
                waiters.append((command, timeout))
                return json.dumps(dict(status=0, finished_at=130, process_start=100))
            if '.k6.json' in command:
                return json.dumps(dict(measure_s=19, reqs={'count': 1900}, failed={'rate': 0},
                                       dropped={'count': 0}, dur={'avg': 3, 'p(50)': 2, 'p(99)': 5}))
            return ''

        with tempfile.TemporaryDirectory() as temp, patch.object(lab, 'ROOT', Path(temp)), \
                patch.object(measure, 'ROOT', Path(temp)), \
                patch.object(measure, 'require_ready', return_value=True), \
                patch.object(measure, 'check_host_smt'), \
                patch.object(measure, 'inventory', return_value=([], {n: {} for n in lab.HOSTS + lab.DPUS})), \
                patch.object(measure, 'offset', return_value=(0, 0)), \
                patch.object(measure, 'targets', return_value='http://example'), \
                patch.object(measure, 'lg', side_effect=local), \
                patch.object(measure, 'run', side_effect=remote), \
                patch.object(measure, 'node_summary', return_value=dict(user_slice=0, other_pods_cores=0, host=1)), \
                patch.object(measure, 'arm_summary', return_value=dict(workers_complete=True)), \
                patch.object(measure, 'kjson', return_value={'items': []}), \
                patch.object(measure, 'ready', return_value=True):
            (Path(temp) / 'plan.json').write_text(json.dumps(plan))
            result = measure.point(7000)
            self.assertEqual(result['success_rps'], 100)
            self.assertEqual(result['measurement_s'], 19)
            self.assertTrue(result['usable'])
            launch = json.loads((Path(temp) / 'points/rdma-r7000/launch.json').read_text())
            self.assertEqual(launch['config']['warmup_s'], 7)
            self.assertEqual(launch['config']['measurement_s'], 19)
        self.assertEqual(len(requests), 5)
        self.assertTrue(all(r['at'] == [107, 126] for r in requests))
        self.assertEqual([r['core_interval_s'] for r in requests if 'core_interval_s' in r], [.25] * 4)
        self.assertEqual(collectors, [46] * 5)
        self.assertIn('seq 1 56', waiters[0][0])
        self.assertEqual(waiters[0][1], 61)

    def test_quiet_uses_configured_windows_interval_and_threshold(self):
        plan = plan_options(validate_experiment({'quiet': {
            'interval_s': .5, 'windows': 2, 'timeout_s': 10, 'preflight_max_cores': .1}}))
        def snaps(t):
            return [dict(t=t, usage=t * 50000, jobs=[]) for _ in lab.HOSTS]
        with tempfile.TemporaryDirectory() as temp, patch.object(lab, 'ROOT', Path(temp)), \
                patch.object(quiet, 'ROOT', Path(temp)), \
                patch.object(quiet, 'parallel', side_effect=[snaps(0), snaps(1), snaps(2)]), \
                patch.object(quiet.time, 'sleep') as sleep, \
                patch.object(quiet.time, 'monotonic', return_value=0):
            (Path(temp) / 'plan.json').write_text(json.dumps(plan))
            quiet.wait_quiet('test')
            result = json.loads((Path(temp) / 'quiet-test.json').read_text())
            self.assertEqual(len(result['windows']), 2)
            self.assertEqual(result['settings']['preflight_max_cores'], .1)
            self.assertEqual(sleep.call_count, 2)
            sleep.assert_called_with(.5)


if __name__ == '__main__':
    unittest.main()
