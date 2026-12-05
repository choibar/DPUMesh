#!/usr/bin/env python3
"""othercpu.py OUT [PERIOD_S] [OURS_NS]: what else uses this machine's CPU while a chain runs. Every PERIOD_S
(default 10 s) one JSON line:
  t          the sample's time (end of the window)
  busy       the machine's busy cores over the window (/proc/stat: everything but idle and iowait)
  groups     cores per group of processes, each >= 0.01 core, largest first:
               pod <ns>/<pod>             a Kubernetes pod (its containers' processes)
               <slice> <user> <comm>      any other process (slice: system.slice, user.slice, init.scope, ...)
  ours       cores of the measurement itself: pods of OURS_NS (default hotel) and of the mesh's node parts
             (istio-system, cilium/ztunnel pods in kube-system), and this host's load generator (wrk, k6)
  other      busy - ours: everything else (other pods, kubelet/containerd, login sessions, other users)
Pod names come from `kubectl get pods -A` (refreshed every 60 s; on a machine without kubectl access the pod UID).
A process that exits inside a window drops out of it (short-lived commands are undercounted; busy still has them).
Reading /proc for every process takes a few ms per sample."""
import json, os, re, subprocess, sys, time

OUT = sys.argv[1]
PERIOD = float(sys.argv[2]) if len(sys.argv) > 2 else 10.0
OURS_NS = sys.argv[3] if len(sys.argv) > 3 else 'hotel'
HZ = os.sysconf('SC_CLK_TCK')
MESH = ('istio-system/', 'kube-system/cilium', 'kube-system/ztunnel')
LOADGEN = ('wrk', 'k6')
pods, pods_t = {}, 0.0
users = {}


def refresh_pods():
    global pods, pods_t
    if time.time() - pods_t < 60:
        return
    pods_t = time.time()
    try:
        # a static pod's cgroup carries its manifest hash (kubernetes.io/config.hash), not the mirror pod's UID
        out = subprocess.run(['kubectl', 'get', 'pods', '-A', '-o', 'jsonpath={range .items[*]}{.metadata.uid} '
                              '{.metadata.namespace}/{.metadata.name} {.metadata.annotations.kubernetes\\.io/config\\.hash}'
                              '{"\\n"}{end}'], capture_output=True, text=True, timeout=20).stdout
        m = {}
        for l in out.splitlines():
            f = l.split()
            if len(f) >= 2:
                m[f[0]] = f[1]
                if len(f) == 3:
                    m[f[2]] = f[1]
        pods = m
    except Exception:
        pass


def user(uid):
    if uid not in users:
        try:
            import pwd
            users[uid] = pwd.getpwuid(uid).pw_name
        except KeyError:
            users[uid] = str(uid)
    return users[uid]


def procs():
    """pid -> (cpu ticks, group)"""
    out = {}
    for p in os.listdir('/proc'):
        if not p.isdigit():
            continue
        try:
            st = open(f'/proc/{p}/stat').read()
            comm = st[st.index('(') + 1:st.rindex(')')]
            f = st[st.rindex(')') + 2:].split()
            ticks = int(f[11]) + int(f[12])          # utime, stime (the process's threads, live)
            cg = open(f'/proc/{p}/cgroup').read().strip().split('::', 1)[-1]
            m = re.search(r'pod([0-9a-f_]{32,36})\.slice', cg)
            if m:
                uid = m.group(1).replace('_', '-')
                g = f'pod {pods.get(uid, uid)}'
            else:
                sl = cg.strip('/').split('/')[0] or '/'
                g = f'{sl} {user(os.stat(f"/proc/{p}").st_uid)} {comm}'
            out[int(p)] = (ticks, g)
        except (OSError, ValueError, IndexError):
            continue
    return out


def busy():
    f = [int(x) for x in open('/proc/stat').readline().split()[1:]]
    return sum(f) - f[3] - f[4], sum(f)


refresh_pods()
a, (b0, t0), ts = procs(), busy(), time.time()
with open(OUT, 'a') as fo:
    while True:
        time.sleep(PERIOD)
        refresh_pods()
        b, (b1, t1), te = procs(), busy(), time.time()
        dt = te - ts
        groups = {}
        for pid, (ticks, g) in b.items():
            d = ticks - a[pid][0] if pid in a else ticks      # a process started in the window: all its ticks
            if d > 0:
                groups[g] = groups.get(g, 0) + d / HZ / dt
        bz = (b1 - b0) / HZ / dt
        ours = sum(v for g, v in groups.items()
                   if g.startswith(f'pod {OURS_NS}/') or any(g.startswith(f'pod {m}') for m in MESH)
                   or (not g.startswith('pod ') and g.rsplit(' ', 1)[-1] in LOADGEN))
        top = {g: v for g, v in sorted(groups.items(), key=lambda x: -x[1]) if v >= 0.01}
        fo.write(json.dumps({'t': te, 'busy': bz, 'ours': ours, 'other': bz - ours, 'groups': top}) + '\n')
        fo.flush()
        a, b0, t0, ts = b, b1, t1, te
