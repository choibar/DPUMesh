"""Keep fifteen shard threads on CPUs1-15; all experiment control threads on CPU0."""
import json,os,pathlib,subprocess,sys
units=['dpumesh-ob-sweep-20261202.service','dpumesh-ob-sweep-crypto-20261202.service']
result=[];workers={}
for unit in units:
 cg=pathlib.Path('/sys/fs/cgroup/system.slice',unit)
 for pid in (cg/'cgroup.procs').read_text().split():
  for t in pathlib.Path('/proc',pid,'task').iterdir():
   try:
    name=(t/'comm').read_text().strip()
    cpu=int(name.removeprefix('dmesh-shard-'))+1 if name.startswith('dmesh-shard-') else 0
    assert 0<=cpu<=15
    if '--check' not in sys.argv:os.sched_setaffinity(int(t.name),{cpu})
    affinity=sorted(os.sched_getaffinity(int(t.name)))
    assert affinity==[cpu],(name,affinity,cpu)
    result.append(dict(unit=unit,pid=pid,tid=t.name,comm=name,affinity=affinity))
    if name.startswith('dmesh-shard-'):workers[name]=affinity
   except ProcessLookupError:pass
assert workers=={f'dmesh-shard-{i}':[i+1] for i in range(15)},workers
print(json.dumps(result,indent=2))
