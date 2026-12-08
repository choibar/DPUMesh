from lab import *
from experiment_config import quiet_options
probe=r'''
import pathlib,json,time
r=[]
for p in pathlib.Path('/proc').iterdir():
 if not p.name.isdigit():continue
 try:
  c=(p/'comm').read_text().strip()
  if c in ('runtime-capacit','bench-server'):r.append(dict(pid=p.name,comm=c))
 except OSError:pass
v=dict(x.split() for x in pathlib.Path('/sys/fs/cgroup/user.slice/cpu.stat').read_text().splitlines())
print(json.dumps(dict(t=time.monotonic(),usage=int(v['usage_usec']),jobs=r)))
'''
def wait_quiet(tag):
 settings=quiet_options(json.loads((ROOT/'plan.json').read_text()))
 def snap(n):return json.loads(run(n,'python3 -c '+shlex.quote(probe)))
 old=dict(zip(HOSTS,parallel(snap,HOSTS)));windows=[];began=time.monotonic()
 while True:
  time.sleep(settings['interval_s']);new=dict(zip(HOSTS,parallel(snap,HOSTS)))
  row={n:(new[n]['usage']-old[n]['usage'])/1e6/(new[n]['t']-old[n]['t']) for n in HOSTS}
  clear=not any(x['jobs'] for x in new.values())
  windows.append(dict(cores=row,clear=clear));windows=windows[-settings['windows']:];old=new
  status=dict(duration_s=time.monotonic()-began,windows=windows,settings=settings)
  save('quiet-'+tag+'.json',status)
  if len(windows)==settings['windows'] and all(x['clear'] for x in windows) and all(sum(x['cores'][n] for x in windows)/len(windows)<settings['preflight_max_cores'] for n in HOSTS):break
  if time.monotonic()-began>settings['timeout_s']:raise TimeoutError('Other work prevents quiet window')
 print('Quiet preflight passed: '+tag,flush=True)
