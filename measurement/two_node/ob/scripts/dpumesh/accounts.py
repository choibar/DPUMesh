"""Single account configuration, copied beside helpers for each experiment."""
import json
import os
from pathlib import Path
import re

ACCOUNTS = json.loads(Path(os.environ.get('DMESH_OB_ACCOUNTS',
                           str(Path(__file__).with_name('accounts.json')))).read_text())
for key in ('controller_user', 'app_user', 'host_ssh_user', 'dpu_ssh_user'):
    if not isinstance(ACCOUNTS[key], str) or not re.fullmatch(r'[a-z_][a-z0-9_-]*[$]?', ACCOUNTS[key]):
        raise ValueError('Invalid account: ' + key)
for key in ('app_uid', 'app_gid'):
    if type(ACCOUNTS[key]) is not int or ACCOUNTS[key] <= 0:
        raise ValueError('Application UID/GID must be positive integers: ' + key)
for key in ('loadgen_home', 'app_home', 'dpu_runtime_home'):
    if not isinstance(ACCOUNTS[key], str) or not re.fullmatch(r'/[A-Za-z0-9_./-]+', ACCOUNTS[key]):
        raise ValueError('Invalid home path: ' + key)

LOCAL_USER = ACCOUNTS['controller_user']
APP_USER = ACCOUNTS['app_user']
APP_UID = ACCOUNTS['app_uid']
APP_GID = ACCOUNTS['app_gid']
APP_HOME = ACCOUNTS['app_home']
LOADGEN_HOME = ACCOUNTS['loadgen_home']
K6 = LOADGEN_HOME + '/k6bin/k6'
