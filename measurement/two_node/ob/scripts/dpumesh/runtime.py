from lab import *
from experiment_config import runtime_environment


def proxy_environment(node, plan):
    """W15 OB fixture settings plus the resolved per-run experiment controls."""
    env = {
        'DMESH_BUSY_POLL': '0',
        'DMESH_FUNCTIONS': 'host-sf',
        'DMESH_NUM_WORKERS': '15',
        'DMESH_PEER_REGISTRATION': '1',
        'DMESH_ROUTES': D + '/routes.json',
        'DMESH_SHARD_ROUTES': '1',
        'DPUMESH_CONTROLLER_KEY_DIR': D + '/controller.keys',
        'DPUMESH_DPA_FENCE_STATS_MS': '0',
        'DPUMESH_L7_TRACE_SCOPE': 'private',
        'DPUMESH_LOCAL_CA': D + '/tls/ca.crt',
        'DPUMESH_LOCAL_CERT': D + '/tls/cert.pem',
        'DPUMESH_LOCAL_KEY': D + '/tls/key.pem',
        'DPUMESH_LOCAL_PORT': '4795',  # Host DRA control
        'DPUMESH_NODE_NAME': node.removesuffix('dpu'),
        'DPUMESH_NODE_POOL_FIXTURE': '0',
        'DPUMESH_PEER_BIND': DPU_PEER_IP[node],
        'DPUMESH_PEER_POOL': 'node-h2',
        'DPUMESH_PEER_RDMA_DEVICE': 'mlx5_2',
        'DPUMESH_TOPOLOGY_FILE': D + '/topology.v1',
        'DPUMESH_WAIT_DIAG': '0',
        'DPU_PCI': '03:00.0',
        'LD_LIBRARY_PATH': D + '/lib:/opt/mellanox/doca/lib/aarch64-linux-gnu:/opt/mellanox/flexio/lib',
        'LINKERD2_PROXY_DESTINATION_PROFILE_NETWORKS': '10.0.0.0/8',
        'LINKERD2_PROXY_LOG': 'off',
        'MOCK_CPUS': '0',
        'MOCK_POLICY_REQUIRE_ID': f'default.{NS}.serviceaccount.identity.linkerd.cluster.local',
        'PEER_BENCH_RUN_DIR': D + '/mock-logs',
        'PROXY_CPUS': '1-15',
        'REP_PCI': '0b:00.0',
    }
    env.update(runtime_environment(plan))
    return env


def current_gid(node, device, bind_ip):
 # GID indices change when interface addresses are added/removed. Select the
 # active IPv4 RoCEv2 GID by address instead of reusing a previous run's index.
 code = '''import ipaddress,json,pathlib
p=pathlib.Path('/sys/class/infiniband')/DEVICE/'ports/1'
assert 'ACTIVE' in (p/'state').read_text()
matches=[]
for f in (p/'gids').iterdir():
 try:
  kind=(p/'gid_attrs/types'/f.name).read_text().strip()
  address=ipaddress.IPv6Address(f.read_text().strip()).ipv4_mapped
 except OSError:
  continue  # Unpopulated GID slots may return EINVAL from sysfs.
 if kind=='RoCE v2' and str(address)==ADDRESS:
  matches.append(int(f.name))
assert len(matches)==1,(DEVICE,ADDRESS,matches)
print(json.dumps(matches[0]))
'''.replace('DEVICE',repr(device)).replace('ADDRESS',repr(bind_ip))
 return str(json.loads(run(node,'python3 -c '+shlex.quote(code))))

def start():
 state=json.loads((ROOT/'state.json').read_text())
 plan=json.loads((ROOT/'plan.json').read_text())
 state_lock=threading.Lock()
 def prepare_dpu(n):
  assert not run(n,"pgrep -x linkerd2-proxy; pgrep -x dpumesh_crypto_",check=False).strip(),n
  binary_cache(n,'stage',destination=D,
   entries=[dict(source=DPU_RUNTIME,path='.',cached=False)],
   cache_paths=['lib','dpumesh_crypto_owner']+[
    'linkerd2-proxy/target/release/'+name for name in
    ('linkerd2-proxy','mock-identity','mock-policy','mock-destination')])
  # Use this checkout's SF defaults even when the packaged launcher is older.
  put(n,D+'/bench/peer-e2e/run-dpu.sh',(REPO/'bench/peer-e2e/run-dpu.sh').read_bytes(),0o755)
  digest=run(n,'sha256sum '+D+'/linkerd2-proxy/target/release/linkerd2-proxy').split()[0]
  assert digest==json.loads((ROOT/'binary-provenance.json').read_text())['sha256'][n]
  save(n+'-runtime-sha256.txt',digest+'\n')
  for name in ('collect.py','nodesnap.py','pin_arm.py'):put(n,H+'/'+name,(ROOT/name).read_bytes())
 # Finish all copies and checks before any runtime starts. parallel() waits
 # for every task on failure too, so cleanup cannot race a remaining task.
 parallel(prepare_dpu,DPUS)
 ips=json.loads(run('jet2dpu','ip -j addr show dev enp3s0f0s0'))
 peer_ip=DPU_PEER_IP['jet2dpu']
 if not any(a.get('local')==peer_ip for i in ips for a in i['addr_info']):
  state['added_ip']=True;save('state.json',state);run('jet2dpu',f'ip addr add {peer_ip}/24 dev enp3s0f0s0')
 def start_crypto(n):
  before=run(n,'sysctl -n kernel.perf_user_access').strip()
  with state_lock:
   state.setdefault('pmu_before',{})[n]=before;save('state.json',state)
  run(n,'sysctl -w kernel.perf_user_access=1')
  assert run(n,'sysctl -n kernel.perf_user_access').strip()=='1'
  run(n,'mkdir -p /run/dpumesh-runtime')
  for unit,cmd in [(CRYPTO,shlex.join(['systemd-run','--unit='+CRYPTO,'--collect','--property=LimitMEMLOCK=infinity','taskset','-c','0',D+'/dpumesh_crypto_owner','--socket','/run/dpumesh-runtime/crypto.sock','--pci','0000:03:00.0','--sf-iface','en3f0pf0sf0','--sa-limit','256']))]:
   with state_lock:
    state['started'].append([n,unit]);save('state.json',state)
   run(n,cmd)
 parallel(start_crypto,DPUS)
 # Publish shared authority only after both crypto launch commands finish;
 # every proxy must see that publication before it starts.
 publish()
 def start_proxy(n):
  env=proxy_environment(n,plan)
  env['DPUMESH_PEER_GID_INDEX']=current_gid(n,env['DPUMESH_PEER_RDMA_DEVICE'],env['DPUMESH_PEER_BIND'])
  save(n+'-runtime-env.json',env)
  args=['systemd-run','--unit='+UNIT,'--collect','--property=LimitMEMLOCK=infinity','--property=LimitNOFILE=65536','--property=TimeoutStopSec=45s']
  if 'DMESH_QDELAY' not in env:
   args.append('--property=UnsetEnvironment=DMESH_QDELAY')
  args.extend('--setenv='+k+'='+v for k,v in env.items())
  args.extend(['/bin/bash',D+'/bench/peer-e2e/run-dpu.sh'])
  with state_lock:
   state['started'].append([n,UNIT]);save('state.json',state)
  run(n,shlex.join(args))
  # --collect can unload the unit after stop; retain its identity now.
  invocation=run(n,'systemctl show '+UNIT+' -p InvocationID --value').strip()
  if len(invocation)!=32 or any(c not in '0123456789abcdef' for c in invocation) or invocation=='0'*32:
   raise RuntimeError(n+': runtime InvocationID unavailable')
  with state_lock:
   state.setdefault('runtime_invocations',{})[n]=invocation;save('state.json',state)
 parallel(start_proxy,DPUS)
 deadline=time.monotonic()+120
 while time.monotonic()<deadline:
  if ready():break
  time.sleep(2)
 else:logs('startup-failed');raise RuntimeError('W15 peer prewarm failed')
 def check_affinity(n):
  run(n,'python3 '+H+'/pin_arm.py')
 parallel(check_affinity,DPUS)
 print('Current W15 RDMA runtime and host-SF endpoints ready',flush=True)
