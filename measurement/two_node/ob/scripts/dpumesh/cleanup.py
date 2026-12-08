"""Retire only experiment-owned workloads/configuration and restore saved knobs."""
from lab import *
validate_orchestrator()
state=json.loads((ROOT/'state.json').read_text());result={'steps':[],'errors':[]}
def action(name,fn,log=None):
 try:
  value=fn()
  if log and value:save(log,value)
  result['steps'].append(name);save('cleanup.json',result)
 except Exception as e:
  result['errors'].append({'step':name,'error':str(e)});save('cleanup.json',result)

def collect_recommendation_timing():
    errors = {}
    for pod in run_items('pods'):
        name = pod['metadata']['name']
        if not name.startswith('recommendationservice-'):
            continue
        try:
            rows = kube('exec', '-n', NS, name, '-c', 'server', '--', '/usr/bin/setpriv',
                        '--reuid=' + str(ACCOUNTS['app_uid']), '--regid=' + str(ACCOUNTS['app_gid']),
                        '--init-groups', '/usr/bin/cat', '/tmp/dpumesh-ob-recommendation-timing.csv',
                        timeout=20)
        except RuntimeError as error:
            errors[name] = str(error)
        else:
            save('recommendation-timing/' + name + '.csv', rows)
    return errors

if state.get('resources_started'):
 from sf import allocated_functions, wait_released
 if RECOMMENDATION_TIMING:
  # Diagnostic collection is independent of SF release and restoration.
  try:
   timing_errors = collect_recommendation_timing()
  except Exception as error:
   timing_errors = {'collection': str(error)}
  if timing_errors:save('recommendation-timing-errors.json',timing_errors)
 # Capture claim allocations before Kubernetes deletes their records.
 if 'cleanup_sf_allocations' not in state:
  allocated=allocated_functions(run_items('resourceclaims.resource.k8s.io'))
  state['cleanup_sf_allocations']=sorted(allocated);save('state.json',state)
 else:
  allocated={tuple(item) for item in state['cleanup_sf_allocations']}
 action('resources',lambda:kube('delete','pods,services,resourceclaimtemplates.resource.k8s.io',
                                '-n',NS,'-l',RUN_SELECTOR,'--ignore-not-found',
                                '--wait=true','--timeout=120s',timeout=150))
 if not result['errors']:action('sf-release',lambda:wait_released(allocated))
 if result['errors']:
  state['stage']='cleanup-errors';save('state.json',state)
  raise SystemExit('SF cleanup incomplete; keeping the DPU runtime alive for release')
def runtime_invocation(node):
 invocation=state.get('runtime_invocations',{}).get(node,'')
 if not invocation:
  # Older runs or an interrupted startup may not have saved the ID yet.
  # Query before stop, while the transient unit still exists.
  invocation=run(node,'systemctl show '+UNIT+' -p InvocationID --value',check=False).strip()
 if len(invocation)!=32 or any(c not in '0123456789abcdef' for c in invocation) or invocation=='0'*32:
  raise RuntimeError(node+': no runtime InvocationID; refusing unfiltered journal collection')
 state.setdefault('runtime_invocations',{})[node]=invocation;save('state.json',state)
 return invocation

def runtime_log(node):
 invocation=state.get('runtime_invocations',{}).get(node,'')
 if len(invocation)!=32 or any(c not in '0123456789abcdef' for c in invocation) or invocation=='0'*32:
  raise RuntimeError(node+': no valid saved runtime InvocationID; journal collection skipped')
 return run(node,'journalctl _SYSTEMD_INVOCATION_ID='+invocation+' --no-pager -o cat',timeout=60)

# Drain/stop runtime before removing its crypto owner or Host identity feed.
for node in DPUS:
 if [node,UNIT] not in state['started']:continue
 action(node+'-runtime-invocation',lambda n=node:runtime_invocation(n))
 action(node+'-runtime',lambda n=node:run(n,'systemctl stop '+UNIT,timeout=75,check=False))
 action(node+'-runtime-log',lambda n=node:runtime_log(n),log='cleanup-'+node+'-runtime-log.txt')
for node,unit in dict.fromkeys(tuple(x) for x in state['started']):
 if unit==UNIT:continue
 action(node+'-'+unit,lambda n=node,u=unit:run(n,'systemctl stop '+u,timeout=60,check=False))
for node,value in state.get('pmu_before',{}).items():
 action(node+'-pmu-restored',lambda n=node,v=value:run(n,'sysctl -w kernel.perf_user_access='+shlex.quote(v)))
for node in dict.fromkeys(state['knobs']):
 action(node+'-knobs-restored',lambda n=node:run(n,shlex.join(['python3',H+'/knobs.py','restore',KNOBS_STATE])))
for node in dict.fromkeys(state['agent_dropins']):
 action(node+'-agent-restored',lambda n=node:run(n,'rm -f /run/systemd/system/dpumeshd.service.d/93-ob-sweep.conf /run/dpumesh-ob-sweep-20261202/agent.env; systemctl daemon-reload; systemctl restart dpumeshd.service; systemctl is-active dpumeshd.service'))
if state.get('added_ip'):
 action('jet2dpu-address',lambda:run('jet2dpu',f'ip addr del {DPU_PEER_IP["jet2dpu"]}/24 dev enp3s0f0s0'))
state['stage']='stopped' if not result['errors'] else 'cleanup-errors';save('state.json',state);save('cleanup.json',result)
if result['errors']:
 print(json.dumps(result,indent=2),file=sys.stderr)
 raise SystemExit(1)
