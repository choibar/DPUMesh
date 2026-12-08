"""Baseline nodesnap counters plus DPU runtime/thread/RDMA receipts."""
import importlib.util,json,os,pathlib,sys,time
spec=importlib.util.spec_from_file_location('nodesnap',str(pathlib.Path(__file__).with_name('nodesnap.py')))
n=importlib.util.module_from_spec(spec);spec.loader.exec_module(n)
request=json.load(sys.stdin);containers=request.get('containers',{});ids=n.cgroups()
found={k:ids[k] for k in containers if k in ids};roles={k:v['role'] for k,v in containers.items()}
out={'hz':os.sysconf('SC_CLK_TCK'),'cgroups':found,'missing':sorted(set(containers)-set(found)),'snaps':[]}
def extra():
 result={'services':{},'runtime_threads':{},'rdma':{}}
 for unit in request.get('units',[]):
  cg=pathlib.Path('/sys/fs/cgroup/system.slice')/unit
  result['services'][unit]=n.cpustat(str(cg))
  try:pids=(cg/'cgroup.procs').read_text().split()
  except OSError:pids=[]
  for pid in pids:
   for p in pathlib.Path('/proc',pid,'task').glob('*/stat'):
    try:
     st=p.read_text();v=st[st.rindex(')')+2:].split()
     result['runtime_threads'][p.parent.name]={'comm':st[st.index('(')+1:st.rindex(')')],'ticks':int(v[11])+int(v[12]),'pid':pid,'affinity':sorted(os.sched_getaffinity(int(p.parent.name))),'processor':int(v[36]),'schedstat':list(map(int,(p.parent/'schedstat').read_text().split())),'wchan':(p.parent/'wchan').read_text().strip()}
    except OSError:pass
 if request.get('rdma'):
  root=pathlib.Path('/sys/class/infiniband/mlx5_2/ports/1')
  for name in ('counters/port_xmit_data','counters/port_rcv_data','counters/port_xmit_packets','counters/port_rcv_packets','hw_counters/rx_write_requests','hw_counters/packet_seq_err'):
   try:result['rdma'][name]=int((root/name).read_text())
   except OSError:pass
 return result
out['cpu_samples']=[]
def core_sample():
 sample={'t':time.time(),'cpu_per':{l.split()[0]:list(map(int,l.split()[1:9])) for l in pathlib.Path('/proc/stat').read_text().splitlines() if l.startswith('cpu') and l.split()[0]!='cpu'}}
 if request.get('units'):sample['runtime_threads']=extra()['runtime_threads']
 out['cpu_samples'].append(sample)
interval=float(request.get('core_interval_s',0))
next_core=request['at'][0] if interval else float('inf')
for at in request['at']:
 while (left:=at-time.time())>0:
  if time.time()>=next_core:
   core_sample();next_core+=interval
  time.sleep(min(left,.05))
 s=n.snap(found,roles,request.get('nic'),None,app_threads=True);s['extra']=extra();s['cpu_per']={l.split()[0]:list(map(int,l.split()[1:9])) for l in pathlib.Path('/proc/stat').read_text().splitlines() if l.startswith('cpu') and l.split()[0]!='cpu'};s['scheduled_at']=at
 out['snaps'].append(s)
 if interval:
  core_sample();next_core=time.time()+interval
print(json.dumps(out))
