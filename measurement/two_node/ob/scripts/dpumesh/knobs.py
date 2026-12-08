"""Save/restore Host CPU state; fix core clocks at 2.3 GHz with SMT/turbo off."""
import glob,json,pathlib,subprocess,sys
ROOT=pathlib.Path('/sys/devices/system/cpu')
TARGET_KHZ=2300000
state=pathlib.Path(sys.argv[2] if len(sys.argv) > 2 else '/run/dpumesh-ob-sweep-20261202/knobs.json')
def read(p):
 try:return pathlib.Path(p).read_text().strip()
 except OSError:return None
def write(p,v):pathlib.Path(p).write_text(str(v)+'\n')
def read_all():
 paths=[ROOT/'smt/control',ROOT/'intel_pstate/no_turbo']
 paths+=list(ROOT.glob('cpu[0-9]*/online'))
 for k in ('scaling_governor','scaling_min_freq','scaling_max_freq'):paths+=list(ROOT.glob('cpu[0-9]*/cpufreq/'+k))
 for p in ROOT.glob('cpu[0-9]*/cpuidle/state[0-9]*'):
  if read(p/'name') in ('C6','C6P'):paths.append(p/'disable')
 for k in ('min_freq_khz','max_freq_khz'):paths+=list(ROOT.glob('intel_uncore_frequency/uncore0*/'+k))
 return {str(p):v for p in paths if (v:=read(p)) is not None}
def frequencies(values):
 for p in ROOT.glob('cpu[0-9]*/cpufreq'):
  if read(p.parent/'online')=='0':continue
  if str(p/'scaling_min_freq') not in values:continue
  lo=int(values[str(p/'scaling_min_freq')]);hi=int(values[str(p/'scaling_max_freq')])
  write(p/'scaling_min_freq',min(lo,int(read(p/'scaling_min_freq'))));write(p/'scaling_max_freq',hi);write(p/'scaling_min_freq',lo)
  write(p/'scaling_governor',values[str(p/'scaling_governor')])
mode=sys.argv[1]
if mode=='apply':
 assert not state.exists(),'Already applied: preserve original snapshot'
 targets={}
 for p in ROOT.glob('cpu[0-9]*/cpufreq'):
  if read(p.parent/'online')=='0':continue
  targets[str(p)]=str(TARGET_KHZ)
 assert targets,'No online CPU frequency policies available'
 old=read_all();old['irqbalance_active']=subprocess.run(['systemctl','is-active','--quiet','irqbalance']).returncode==0
 old['thp']=read('/sys/kernel/mm/transparent_hugepage/enabled').split('[')[1].split(']')[0]
 state.parent.mkdir(parents=True,exist_ok=True);state.write_text(json.dumps(old,indent=2))
 write(ROOT/'smt/control','off');write(ROOT/'intel_pstate/no_turbo',1)
 v=read_all()
 for p,target in targets.items():
  v[p+'/scaling_min_freq']=target;v[p+'/scaling_max_freq']=target
  v[p+'/scaling_governor']='performance'
 frequencies(v)
 for p in v:
  if '/cpuidle/' in p:write(p,1)
  elif p.endswith('/min_freq_khz'):write(p,read(p.replace('min_freq_khz','max_freq_khz')))
 write('/sys/kernel/mm/transparent_hugepage/enabled','madvise')
 if old['irqbalance_active']:subprocess.run(['systemctl','stop','irqbalance'],check=True)
elif mode=='restore':
 old=json.loads(state.read_text());write(ROOT/'smt/control',old[str(ROOT/'smt/control')])
 for p,v in old.items():
  if p.endswith('/online') and read(p)!=v:write(p,v)
 frequencies(old)
 for p,v in old.items():
  if '/cpuidle/' in p or p.endswith('/no_turbo'):write(p,v)
  elif p.endswith('/min_freq_khz'):write(p,min(int(v),int(read(p))))
 for p,v in old.items():
  if p.endswith('/max_freq_khz'):write(p,v)
 for p,v in old.items():
  if p.endswith('/min_freq_khz'):write(p,v)
 write('/sys/kernel/mm/transparent_hugepage/enabled',old['thp'])
 if old['irqbalance_active']:subprocess.run(['systemctl','start','irqbalance'],check=True)
 errors={p:(v,read(p)) for p,v in old.items() if p.startswith('/sys/') and read(p)!=v}
 assert not errors,errors
print(json.dumps(dict(mode=mode,online=read(ROOT/'online'),values=read_all()),indent=2))
