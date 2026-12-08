"""Two scheduled CPU/thread and Linkerd Prometheus snapshots; read-only."""
import concurrent.futures
import json
import os
import sys
import time
import urllib.error
import urllib.request

import nodesnap as n

request = json.load(sys.stdin)
containers = request.get('containers', {})
ids = n.cgroups()
found = {k: ids[k] for k in containers if k in ids}
roles = {k: v['role'] for k, v in containers.items()}
out = dict(hz=os.sysconf('SC_CLK_TCK'), missing=sorted(set(containers) - set(found)), snaps=[])


def metrics(item):
    name, address = item
    start = time.time()
    try:
        with urllib.request.urlopen('http://' + address + ':4191/metrics', timeout=5) as response:
            text = response.read().decode()
        return name, dict(start=start, end=time.time(), text=text)
    except (OSError, urllib.error.URLError) as error:
        # Keep the scheduled CPU samples when an overloaded proxy cannot
        # serve its admin endpoint. Missing metrics are not zero counters.
        return name, dict(start=start, end=time.time(), error=str(error))


for at in request['at']:
    while (left := at - time.time()) > 0:
        time.sleep(min(left, .05))
    snap = n.snap(found, roles, request.get('nic'), request.get('pidfile'), app_threads=True)
    snap['scheduled_at'] = at
    proxies = request.get('proxies', {})
    snap['metrics'] = {}
    if proxies:
        with concurrent.futures.ThreadPoolExecutor(16) as pool:
            snap['metrics'] = dict(pool.map(metrics, proxies.items()))
    out['snaps'].append(snap)
print(json.dumps(out))
