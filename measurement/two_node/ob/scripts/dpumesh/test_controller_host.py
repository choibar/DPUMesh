"""Guard against executing worker commands on the orchestrator (and vice versa)."""
import os
import json
import base64
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import controller_host as host
import ssh_access

SCRIPTS = Path(__file__).resolve().parent.parent


class ControllerTransport(unittest.TestCase):
    def test_wrong_host_cannot_execute_local_or_remote_commands(self):
        with patch.object(host.socket, 'gethostname', return_value='jet2'), \
                patch('subprocess.run') as execute:
            for action in (lambda: host.local('touch /tmp/forbidden'),
                           lambda: ssh_access.remote('jet2', 'id')):
                with self.assertRaisesRegex(RuntimeError, 'rapids4'):
                    action()
            execute.assert_not_called()

    def test_local_k6_and_kubectl_never_use_ssh_or_worker_adapter(self):
        with patch.object(host, 'validate_orchestrator', return_value={'user': host.LOCAL_USER}), \
                patch('subprocess.run', return_value=SimpleNamespace(returncode=0, stdout=b'ok', stderr=b'')) as run:
            self.assertEqual(host.local('kubectl apply -f -', data='{}', timeout=7), 'ok')
            self.assertEqual(run.call_args.args[0], ['bash', '-c', 'kubectl apply -f -'])
            self.assertEqual(run.call_args.kwargs['input'], b'{}')
            self.assertEqual(run.call_args.kwargs['timeout'], 7)

    def test_local_account_switch_is_noninteractive(self):
        for uid, user, prefix in [(0, 'root', ['runuser', '-u', host.LOCAL_USER, '--']),
                                  (1010, 'other-operator', ['sudo', '-n', '-H', '-u', host.LOCAL_USER, '--'])]:
            with self.subTest(user=user), \
                    patch.object(host, 'validate_orchestrator', return_value={'user': user}), \
                    patch.object(host.os, 'geteuid', return_value=uid), \
                    patch('subprocess.run', return_value=SimpleNamespace(returncode=0, stdout=b'', stderr=b'')) as run:
                host.local('k6 version')
                self.assertEqual(run.call_args.args[0], prefix + ['bash', '-c', 'k6 version'])

    def test_jet2_is_remote_and_payload_is_not_shell_interpolated(self):
        command = "printf '%s' 'literal $(do-not-run) `also-not-run`'"
        with patch.object(ssh_access, 'validate_orchestrator'), \
                patch.object(ssh_access, 'credentials', return_value='test-only-secret'), \
                patch.dict(os.environ, {'DMESH_BENCH_JET2': 'operator@jet2-test'}), \
                patch('subprocess.run', return_value=SimpleNamespace(returncode=0, stdout=b'bytes', stderr=b'')) as run:
            self.assertEqual(ssh_access.remote('jet2', command, data=b'stdin'), b'bytes')
            argv = run.call_args.args[0]
            self.assertEqual(argv[0], 'ssh')
            self.assertEqual(argv[-2], 'operator@jet2-test')
            self.assertNotIn('test-only-secret', repr(argv))
            packet = json.loads(run.call_args.kwargs['input'])
            self.assertEqual(packet['command'], command)
            self.assertEqual(base64.b64decode(packet['data']), b'stdin')
            self.assertNotIn('shell', run.call_args.kwargs)

    def test_command_failures_propagate_and_check_false_preserves_stdout(self):
        with patch.object(host, 'validate_orchestrator', return_value={'user': host.LOCAL_USER}), \
                patch('subprocess.run', return_value=SimpleNamespace(returncode=7, stdout=b'partial', stderr=b'failed')):
            with self.assertRaisesRegex(RuntimeError, 'failed'):
                host.local('false')
            self.assertEqual(host.local('false', check=False), 'partial')

    def test_cleanup_inherits_credentials_without_prompt_or_password_environment(self):
        directory = str(Path(ssh_access.__file__).parent)
        code = f'''import sys,os
sys.path.insert(0,{directory!r})
import ssh_access
assert ssh_access._cleanup_credentials
assert ssh_access._credentials == {{'operator@test': 'test-only-secret'}}
assert 'DMESH_OB_AUTH_FD' not in os.environ
assert all('test-only-secret' not in v for v in os.environ.values())
print('inherited')
'''
        with patch.dict(ssh_access._credentials, {'operator@test': 'test-only-secret'}, clear=True):
            result = ssh_access.run_cleanup([sys.executable, '-c', code], capture_output=True, text=True, check=True)
        self.assertEqual(result.stdout.strip(), 'inherited')

    def test_remote_authentication_and_binary_stdin_are_separate(self):
        import io
        payload = b'\x00binary\nstdin\xff'
        request = dict(command='cat', password='test-only-secret', data=base64.b64encode(payload).decode())
        with patch('sys.stdin', io.StringIO(json.dumps(request))), \
                patch('os.geteuid', return_value=1004), \
                patch('subprocess.run', side_effect=[SimpleNamespace(returncode=0), SimpleNamespace(returncode=0)]) as run:
            with self.assertRaises(SystemExit) as exited:
                exec(ssh_access._REMOTE, {})
        self.assertEqual(exited.exception.code, 0)
        self.assertEqual(run.call_args_list[0].kwargs['input'], b'test-only-secret\n')
        self.assertEqual(run.call_args_list[1].kwargs['input'], payload)

    def test_both_run_entrypoints_reject_worker_before_creating_output(self):
        for name in ['run_linkerd_sweep.py', 'run_dpumesh_sweep.py']:
            with self.subTest(runner=name), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / 'not-created'
                code = f'''import sys,runpy
from unittest.mock import patch
sys.path.insert(0,{str(SCRIPTS)!r})
sys.argv=[{name!r},'--run','--output',{str(output)!r}]
with patch('socket.gethostname',return_value='jet2'):
    runpy.run_path({str(SCRIPTS / name)!r},run_name='__main__')
'''
                result = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('Run the OB controller on rapids4', result.stderr)
                self.assertFalse(output.exists())


if __name__ == '__main__':
    unittest.main()
