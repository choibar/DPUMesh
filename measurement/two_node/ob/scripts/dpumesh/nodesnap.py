#!/usr/bin/env python3
"""nodesnap.py: one node's CPU counters at given times, for the two-node runs (run_2n.py starts it on each node).

  nodesnap.py --at EPOCH [--at EPOCH ...] [--dev IFACE] [--pidfile FILE] [--app-threads] < spec.json > out.json
  nodesnap.py --resolve < spec.json     which containers of the spec run on this node (no snapshot)
  nodesnap.py --now                     this node's clock (the driver measures the offset to its own)

spec.json: {"containers": {container id: {"role": app | redis | sidecar | meshctl | meshcp, ...}}}, the containers
the driver found on this node through the API server. The script finds each one's cgroup under kubepods.slice
(cri-containerd-<id>.scope) and, at every --at time (this node's clock), records what run.py's snap() records on
jet2, in the same fields, so hostdp.py and cpu_split.py read a node's snapshot unchanged:

  t, ncpu, online, cpu        /proc/stat's first line (USER_HZ): user nice system idle iowait irq softirq steal
  softirqs, veth_pkts, lo_pkts (packet totals are null if a counter cannot be read)
  cg {id: cpu.stat}           app, redis and proxy containers (roles app, redis, sidecar)
  ctxsw {id: {tid: [voluntary, involuntary]}}   the same containers
  thr {id: {tid: [comm, utime + stime ticks]}}  every thread of the proxies (role sidecar); with --app-threads
                              (run.py's OB_APP_THREADS=1) of the application containers too
  wait {id: {run_delay_ns, threads, psi_us}}    with --app-threads, per application container: how long its
                              threads waited for a CPU (run.py cpu_wait)
  meshctl {id: cpu.stat}      node agents (istio-cni, cilium-agent)
  kubepods, system, containerd, kubelet, user   cpu.stat of those cgroups (user = the login sessions)
and, new for two nodes:
  meshcp {id: cpu.stat}       mesh control-plane pods on this node (istiod, Linkerd, cilium-operator)
  other {id: cpu.stat}        other users' pods on this node (role other: namespaces outside the measurement)
  nic {rx_packets, tx_packets, rx_bytes, tx_bytes}   the node's network device (--dev): what crosses nodes
  cpuidle {state name: [entries, residency us]}      summed over the online CPUs (C6/C6P must not move)
  proc {pid, pids, ticks, cgroup}   the processes named by --pidfile, their CPU ticks summed (k6, or one wrk2
                              per frontend, when the load generator is this node)

Reads only /proc and /sys; needs no root. Standard library only (it is copied to the other node as it is)."""
import glob, json, os, re, socket, sys, time

CG = '/sys/fs/cgroup'
CPU = '/sys/devices/system/cpu'


def cpustat(path):
    d = {}
    try:
        for l in open(f'{path}/cpu.stat'):
            k, v = l.split()
            d[k] = int(v)
    except OSError:
        pass
    return d


def cgroups():
    """container id -> cgroup dir of every container on this node"""
    ids = {}
    for root, dirs, _ in os.walk(f'{CG}/kubepods.slice'):
        for d in dirs:
            m = re.match(r'cri-containerd-([0-9a-f]+)\.scope$', d)
            if m:
                ids[m.group(1)] = os.path.join(root, d)
    return ids


def ctxsw(path):
    d = {}
    try:
        tids = open(f'{path}/cgroup.threads').read().split()
    except OSError:
        tids = []
    for t in tids:
        try:
            v = n = 0
            for l in open(f'/proc/{t}/status'):
                if l.startswith('voluntary_ctxt_switches'):
                    v = int(l.split()[1])
                elif l.startswith('nonvoluntary_ctxt_switches'):
                    n = int(l.split()[1])
            d[t] = [v, n]
        except OSError:
            pass
    return d


def thread_ticks(path):
    t = {}
    try:
        pids = open(f'{path}/cgroup.procs').read().split()
    except OSError:
        return t
    for pid in pids:
        for f in glob.glob(f'/proc/{pid}/task/*/stat'):
            try:
                st = open(f).read()
            except OSError:
                continue
            v = st[st.rindex(')') + 2:].split()
            t[f.split('/')[4]] = [st[st.index('(') + 1:st.rindex(')')], int(v[11]) + int(v[12])]
    return t


def online():
    cpus = []
    for part in open(f'{CPU}/online').read().strip().split(','):
        a, _, b = part.partition('-')
        cpus += list(range(int(a), int(b or a) + 1))
    return cpus


def cpuidle():
    idle = {}
    for c in online():
        for s in glob.glob(f'{CPU}/cpu{c}/cpuidle/state[0-9]*'):
            try:
                name, u, t = open(f'{s}/name').read().strip(), int(open(f'{s}/usage').read()), int(open(f'{s}/time').read())
            except OSError:
                continue
            e = idle.setdefault(name, [0, 0])
            e[0] += u
            e[1] += t
    return idle


def cpu_wait(path):
    """run.py cpu_wait for one container: the sum of its threads' run-queue delay (ns, schedstat field 2) and the
    cgroup's cpu.pressure totals (us)"""
    delay = n = 0
    try:
        pids = open(f'{path}/cgroup.procs').read().split()
    except OSError:
        return None
    for pid in pids:
        for f in glob.glob(f'/proc/{pid}/task/*/schedstat'):
            try:
                delay += int(open(f).read().split()[1])
                n += 1
            except (OSError, IndexError, ValueError):
                continue
    psi = {}
    try:
        for l in open(f'{path}/cpu.pressure'):
            psi[l.split()[0]] = int(l.rsplit('total=', 1)[1])
    except (OSError, IndexError, ValueError):
        pass
    return {'run_delay_ns': delay, 'threads': n, 'psi_us': psi}


def proc(pidfile):
    """every pid of the file must be alive: a load generator that ended inside the window has no CPU to report"""
    try:
        pids = [int(x) for x in open(pidfile).read().split()]
        ticks = 0
        for pid in pids:
            st = open(f'/proc/{pid}/stat').read()
            v = st[st.rindex(')') + 2:].split()
            ticks += int(v[11]) + int(v[12])
        return {'pid': pids[0], 'pids': pids, 'ticks': ticks, 'cgroup': open(f'/proc/{pids[0]}/cgroup').read().strip()}
    except (OSError, ValueError, IndexError):
        return None


def packet_total(pattern):
    total = 0
    for path in glob.glob(pattern):
        try:
            with open(path) as counter:
                total += int(counter.read())
        except OSError:
            # An interface may disappear or become unreadable after globbing.
            # A partial total would distort the difference between snapshots.
            return None
    return total


def snap(found, roles, dev, pidfile, app_threads=False):
    t = time.time()
    stat = open('/proc/stat').read().split('\n')
    by = lambda *rs: [k for k in found if roles[k] in rs]
    s = {'t': t, 'ncpu': os.cpu_count(), 'online': open(f'{CPU}/online').read().strip(),
         'cpu': [int(x) for x in stat[0].split()[1:9]],
         'softirqs': {l.split(':')[0].strip(): sum(int(x) for x in l.split(':')[1].split())
                      for l in open('/proc/softirqs').readlines()[1:]},
         'veth_pkts': packet_total('/sys/class/net/veth*/statistics/[rt]x_packets'),
         'lo_pkts': packet_total('/sys/class/net/lo/statistics/[rt]x_packets'),
         'cg': {k: cpustat(found[k]) for k in by('app', 'redis', 'sidecar')},
         'ctxsw': {k: ctxsw(found[k]) for k in by('app', 'redis', 'sidecar')},
         'thr': {k: thread_ticks(found[k]) for k in by('sidecar', *(('app',) if app_threads else ()))},
         'wait': {k: w for k in (by('app') if app_threads else []) for w in [cpu_wait(found[k])] if w},
         'meshctl': {k: cpustat(found[k]) for k in by('meshctl')},
         'meshcp': {k: cpustat(found[k]) for k in by('meshcp')},
         'other': {k: cpustat(found[k]) for k in by('other')},
         'kubepods': cpustat(f'{CG}/kubepods.slice'), 'system': cpustat(f'{CG}/system.slice'),
         'containerd': cpustat(f'{CG}/system.slice/containerd.service'),
         'kubelet': cpustat(f'{CG}/system.slice/kubelet.service'), 'user': cpustat(f'{CG}/user.slice'),
         'cpuidle': cpuidle()}
    if dev:
        try:
            s['nic'] = {k: int(open(f'/sys/class/net/{dev}/statistics/{k}').read())
                        for k in ('rx_packets', 'tx_packets', 'rx_bytes', 'tx_bytes')}
        except OSError:
            s['nic'] = None
    if pidfile:
        s['proc'] = proc(pidfile)
    s['took'] = time.time() - t
    return s


def main():
    a = sys.argv[1:]
    if a == ['--now']:
        print(json.dumps({'node': socket.gethostname(), 't': time.time()}))
        return
    at, dev, pidfile, resolve, app_threads = [], None, None, False, False
    while a:
        o = a.pop(0)
        if o == '--at':
            at.append(float(a.pop(0)))
        elif o == '--dev':
            dev = a.pop(0)
        elif o == '--pidfile':
            pidfile = a.pop(0)
        elif o == '--resolve':
            resolve = True
        elif o == '--app-threads':
            app_threads = True
        else:
            raise SystemExit(f'unknown argument {o}')
    spec = json.load(sys.stdin)['containers']
    ids = cgroups()
    found = {k: ids[k] for k in spec if k in ids}
    roles = {k: v['role'] for k, v in spec.items()}
    out = {'node': socket.gethostname(), 'hz': os.sysconf('SC_CLK_TCK'), 'cgroups': found,
           'missing': sorted(k for k in spec if k not in ids), 'snaps': []}
    if not resolve:
        for t in at:
            time.sleep(max(0.0, t - time.time()))
            out['snaps'].append(snap(found, roles, dev, pidfile, app_threads))
    json.dump(out, sys.stdout)


if __name__ == '__main__':
    main()
