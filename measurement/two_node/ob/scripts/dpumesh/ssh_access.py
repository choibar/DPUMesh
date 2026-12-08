"""Key-authenticated access from rapids4 to experiment hosts and DPUs.

DMESH_BENCH_JET1, DMESH_BENCH_JET2, DMESH_BENCH_JET1DPU,
DMESH_BENCH_JET2DPU override SSH destinations. Non-root destinations use
password-authenticated sudo. DPU aliases (including ProxyJump if required) live in rapids4's
SSH configuration. No experiment node is treated as the local machine.
Passwords are prompted on the controlling terminal and retained only in memory.
No credentials are stored in this module or the experiment result directory.
"""
import os
import shlex
import subprocess
import base64
import getpass
import json
import threading
from controller_host import validate_orchestrator
from accounts import ACCOUNTS

DESTINATIONS = {**{node: ACCOUNTS['host_ssh_user'] + '@' + node + '.snu.ac.kr'
                  for node in ('jet1', 'jet2')},
                **{node + 'dpu': ACCOUNTS['dpu_ssh_user'] + '@' + node + '-dpu'
                   for node in ('jet1', 'jet2')}}

_credentials = {}
_credential_lock = threading.Lock()
_inherited_fd = os.environ.pop('DMESH_OB_AUTH_FD', None)
_cleanup_credentials = _inherited_fd is not None
if _inherited_fd is not None:
    # The descriptor is inherited only by the cleanup process. Consume and
    # close it before launching SSH; environment contains no password bytes.
    with os.fdopen(int(_inherited_fd), 'r') as stream:
        inherited = json.load(stream)
    if not isinstance(inherited, dict) or any(not isinstance(k, str) or not isinstance(v, str)
                                              for k, v in inherited.items()):
        raise RuntimeError('Invalid inherited authentication data')
    _credentials.update(inherited)
    del inherited


def run_cleanup(command, **kwargs):
    """Pass in-memory credentials to automatic cleanup without a disk file."""
    with _credential_lock:
        packet = json.dumps(_credentials).encode()
    read_fd, write_fd = os.pipe()
    try:
        # Bound the single write so it cannot block before the child starts.
        if len(packet) > os.fpathconf(write_fd, 'PC_PIPE_BUF'):
            raise RuntimeError('Authentication data exceeds cleanup pipe capacity')
        os.write(write_fd, packet)
        os.close(write_fd)
        write_fd = None
        environment = dict(kwargs.pop('env', os.environ))
        environment['DMESH_OB_AUTH_FD'] = str(read_fd)
        return subprocess.run(command, pass_fds=(read_fd,), env=environment, **kwargs)
    finally:
        os.close(read_fd)
        if write_fd is not None:
            os.close(write_fd)

# Decode all input before sudo: authentication must never consume the command's
# stdin (binary uploads and python3 - scripts both depend on exact bytes).
# Both sudo children have this same parent, allowing the default ppid timestamp
# policy to reuse the validation. No remote password file or helper is created.
_REMOTE = r'''
import base64,json,os,subprocess,sys
request=json.load(sys.stdin)
command=request['command']
payload=base64.b64decode(request['data'],validate=True)
if os.geteuid()!=0:
    auth=subprocess.run(['sudo','-S','-p','','-v'],
        input=(request['password']+'\n').encode(),stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    if auth.returncode:
        print('DPUMESH_SUDO_AUTH_FAILED: sudo validation failed',file=sys.stderr)
        sys.exit(auth.returncode)
    args=['sudo','-n','--','/bin/bash','-c',command]
else:
    args=['/bin/bash','-c',command]
request.pop('password',None)
sys.exit(subprocess.run(args,input=payload).returncode)
'''


def credentials(destination, ssh_args, timeout):
    with _credential_lock:
        if destination not in _credentials:
            probe=subprocess.run(ssh_args+['id -u'],capture_output=True,timeout=timeout)
            if probe.returncode:
                raise RuntimeError(destination+': SSH identity check failed: '+probe.stderr.decode(errors='replace')[-2000:])
            if probe.stdout.strip()==b'0':
                password=''
            else:
                if _cleanup_credentials:
                    raise RuntimeError(destination+': no inherited sudo credential for cleanup; refusing to prompt')
                # Fail without a controlling terminal; never fall back to
                # echoed stdin, which may hold a script or experiment data.
                with open('/dev/tty','w') as terminal:
                    password=getpass.getpass('sudo password for '+destination+': ',stream=terminal)
                if '\n' in password or '\r' in password:
                    raise ValueError('sudo password must not contain a newline')
            _credentials[destination]=password
        return _credentials[destination]


def remote(node, command, data=None, timeout=120, check=True):
    if node not in DESTINATIONS:
        raise ValueError(f'Unknown experiment node: {node}')
    validate_orchestrator()
    if isinstance(data, str): data = data.encode()
    destination = os.environ.get('DMESH_BENCH_' + node.upper(), DESTINATIONS[node])
    args = ['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10', destination]
    password=credentials(destination,args,timeout)
    packet=json.dumps(dict(command=command,password=password,
                           data=base64.b64encode(data or b'').decode())).encode()
    value = subprocess.run(args+['python3 -c '+shlex.quote(_REMOTE)],
                           input=packet, capture_output=True, timeout=timeout)
    if b'DPUMESH_SUDO_AUTH_FAILED' in value.stderr:
        with _credential_lock:
            _credentials.pop(destination,None)
        raise RuntimeError(node+': sudo authentication failed; check the password and sudo policy')
    if check and value.returncode:
        raise RuntimeError(f'{node}: command failed ({value.returncode}): {value.stderr.decode(errors="replace")[-2000:]}')
    return value.stdout
