"""OB orchestration runs on rapids4 with the configured workload account."""
import os
import pwd
import socket
import subprocess
from accounts import LOCAL_USER

ORCHESTRATOR = 'rapids4'


def validate_orchestrator():
    hostname = socket.gethostname()
    if hostname.split('.')[0] != ORCHESTRATOR:
        raise RuntimeError('Run the OB controller on rapids4; offline preparation is allowed on other hosts')
    return dict(orchestrator=ORCHESTRATOR, hostname=hostname,
                user=pwd.getpwuid(os.geteuid()).pw_name, pid=os.getpid(),
                local_workload_user=LOCAL_USER)


def local(command, data=None, timeout=120, check=True):
    """Execute locally, with the same stdin/result contract as the SSH adapter.

    No SSH to localhost and no jet2 relay. Authentication is set up before
    launching the sweep; this function never prompts or stores passwords.
    """
    identity = validate_orchestrator()
    args = ['bash', '-c', command]
    if identity['user'] != LOCAL_USER:
        if os.geteuid() == 0:
            args = ['runuser', '-u', LOCAL_USER, '--', *args]
        else:
            args = ['sudo', '-n', '-H', '-u', LOCAL_USER, '--', *args]
    if isinstance(data, str):
        data = data.encode()
    result = subprocess.run(args, input=data, capture_output=True, timeout=timeout)
    if check and result.returncode:
        raise RuntimeError(f'rapids4 local command failed ({result.returncode}): '
                           + result.stderr.decode(errors='replace')[-2000:])
    return result.stdout.decode()
