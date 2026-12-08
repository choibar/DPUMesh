from lab import *
from redis_fixture import is_redis_pod


def smoke():
    code = r'''
import concurrent.futures,http.cookiejar,json,urllib.request,urllib.parse
targets=json.loads(TARGETS)
def check_frontend(target):
 results=[]
 jar=http.cookiejar.CookieJar();opener=urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))
 requests=[('/',None),('/product/0PUK6V6EV0',None),('/cart',dict(product_id='0PUK6V6EV0',quantity='1')),('/cart',None),
 ('/cart/checkout',dict(email='someone@example.com',street_address='1600 Amphitheatre Parkway',zip_code='94043',city='Mountain View',state='CA',country='United States',credit_card_number='4432801561520454',credit_card_expiration_month='12',credit_card_expiration_year='2030',credit_card_cvv='672'))]
 for path,data in requests:
  request=urllib.request.Request(target+path,data=urllib.parse.urlencode(data).encode() if data else None)
  with opener.open(request,timeout=30) as response:
   body=response.read();assert response.status==200 and len(body)>100,(target,path,response.status,len(body))
   results.append(dict(target=target,path=path,status=response.status,bytes=len(body)))
 return results
# Each frontend owns its cookie jar and sequential cart/checkout requests.
# map preserves target order and the context joins requests on failure.
with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
 results=[result for frontend in pool.map(check_frontend,targets) for result in frontend]
print(json.dumps(results))
'''.replace('TARGETS', repr(json.dumps(targets().split(','))))
    result = json.loads(lg('python3 -c ' + shlex.quote(code), timeout=240))
    save('smoke.json', result)


def deploy():
    state = json.loads((ROOT / 'state.json').read_text())
    kube('get', 'namespace', NS)
    wanted = json.loads((ROOT / 'manifest-rdma.json').read_text())['items']
    used = {s['spec'].get('clusterIP') for s in kjson('get', 'services', '-A')['items']}
    assert not any(d['kind'] == 'Service' and d['spec']['clusterIP'] in used for d in wanted), 'A baseline Service VIP is already in use'
    ports = {p.get('nodePort') for s in kjson('get', 'services', '-A')['items'] for p in s['spec'].get('ports', [])}
    assert not any(p['nodePort'] in ports for d in wanted if d['kind'] == 'Service'
                   for p in d['spec']['ports'] if p.get('nodePort')), 'A requested NodePort is already in use'
    state['resources_started'] = True
    save('state.json', state)
    redis = [f"pod/{d['metadata']['name']}" for d in wanted
             if d['kind'] == 'Pod' and is_redis_pod(d['metadata']['name'])]
    infra = [d for d in wanted if d['kind'] in ('Service', 'ResourceClaimTemplate') or is_redis_pod(d['metadata']['name'])]
    apps = [d for d in wanted if d not in infra]
    kube('create', '-n', NS, '-f', '-', data=json.dumps(dict(apiVersion='v1', kind='List', items=infra)))
    kube('wait', '--for=condition=Ready', *redis, '-n', NS, '--timeout=120s', timeout=140)
    import runtime
    runtime.start()
    start_publication()
    kube('create', '-n', NS, '-f', '-', data=json.dumps(dict(apiVersion='v1', kind='List', items=apps)))
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        check_publication()
        pods = run_items('pods')
        if len(pods) == POD_COUNT and all(p.get('status', {}).get('podIP') for p in pods):
            break
        time.sleep(1)
    else: raise RuntimeError(f'{POD_COUNT} OB Pods were not placed')
    # A process opens its native channel after the signed Pod publication.
    check_publication()
    publish()
    time.sleep(3)
    for node in HOSTS:
        put(node, H + '/startup-release', b'ready\n')
    save('startup-release.json', dict(at=time.time(), hosts=HOSTS))
    kube('wait', '--for=condition=Ready', 'pods', '-l', RUN_SELECTOR, '-n', NS, '--timeout=180s', timeout=200)
    check_publication()
    publish()
    pods = run_items('pods')
    assert len(pods) == POD_COUNT
    assert all(p['spec']['nodeName'] == pod_node(p['metadata']['name']) for p in pods)
    from pod_security import verify_devices
    save('device-isolation.json', verify_devices(pods, kube, sf=True))
    # Match the historical open-file limit, scoped to this experiment's Pods.
    for node in HOSTS:
        ids = [c['containerID'].split('://')[-1] for p in pods if p['spec']['nodeName'] == node
               for c in p['status'].get('containerStatuses', []) if c.get('state', {}).get('running')]
        code = '''import json,pathlib,subprocess,importlib.util
spec=importlib.util.spec_from_file_location('nodesnap',PATH);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
groups=m.cgroups()
for cid in IDS:
 for pid in pathlib.Path(groups[cid],'cgroup.procs').read_text().split():
  subprocess.run(['prlimit','--pid',pid,'--nofile=524288:524288'],check=True)
'''.replace('PATH', repr(H + '/nodesnap.py')).replace('IDS', repr(ids))
        run(node, 'python3 -c ' + shlex.quote(code))
    # Pod Ready can describe the startup shell before the native app listens.
    code = '''import socket,time,urllib.parse,json
pending=set(json.loads(TARGETS));deadline=time.monotonic()+90
while pending and time.monotonic()<deadline:
 for target in list(pending):
  u=urllib.parse.urlsplit(target)
  try:
   with socket.create_connection((u.hostname,u.port or 80),timeout=1):pass
   pending.remove(target)
  except OSError:pass
 if pending:time.sleep(.2)
assert not pending, 'Frontend listeners unavailable: '+str(sorted(pending))
'''.replace('TARGETS', repr(json.dumps(targets().split(','))))
    lg('python3 -c ' + shlex.quote(code), timeout=100)
    smoke()
    for node in DPUS:
        run(node, 'python3 ' + H + '/pin_arm.py')
    assert ready()
    print(f'OB ready: {POD_COUNT} Pods, placement={PODS_PER_NODE}; '
          'every frontend passed checkout smoke', flush=True)
