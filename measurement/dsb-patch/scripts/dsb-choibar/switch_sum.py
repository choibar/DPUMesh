#!/usr/bin/env python3
"""switch_sum.py PERF_DATA [COMM_PREFIX]: where threads leave the CPU (perf sched:sched_switch with -g). Per thread
group (comm with digits stripped): switches per second, by prev_state (S sleep, D uninterruptible, R/R+ preempted while
runnable) and by the top user-space frame (the libc call it slept in: epoll_wait = waiting for work, sendmsg/write =
blocked sending, futex = a lock or condition variable), plus the top non-libc frame below it."""
import collections, re, subprocess, sys
data = sys.argv[1]; pre = sys.argv[2] if len(sys.argv) > 2 else ''
out = subprocess.run(['perf', 'script', '-i', data], capture_output=True, text=True).stdout
ev = re.compile(r'^(\S.*?)\s+(\d+)\s+\[\d+\]\s+([\d.]+): sched:sched_switch: .*?\[\d+\] (\S+) ==>')
cnt = collections.Counter(); st = collections.Counter(); top = collections.Counter(); t0 = t1 = None
cur = None; frames = []
def flush():
    if cur is None: return
    comm, state = cur
    g = re.sub(r'\d+', 'N', comm)
    user = [f for f in frames if not f.endswith('([kernel.kallsyms])')]
    libc = next((re.sub(r'\+0x[0-9a-f]+', '', f.split()[1]) for f in user if 'libc.so' in f), '-')
    cnt[g] += 1; st[(g, state)] += 1; top[(g, libc)] += 1
for line in out.splitlines():
    m = ev.match(line)
    if m:
        flush(); frames = []
        comm, tid, t, state = m.groups()
        t = float(t); t0 = t if t0 is None else t0; t1 = t
        cur = (comm, state) if comm.startswith(pre) else None
    elif line.strip():
        frames.append(line.strip())
flush()
dt = (t1 - t0) if t0 is not None and t1 > t0 else 1
print(f'{data}: {dt:.1f} s')
for g, n in cnt.most_common(8):
    s = ', '.join(f'{k[1]} {v / n:.0%}' for k, v in st.most_common() if k[0] == g)
    u = ', '.join([f'{k[1]} {v / n:.0%}' for k, v in top.most_common() if k[0] == g][:5])
    print(f'  {g}: {n / dt:,.0f} switches/s | state {s} | in {u}')
