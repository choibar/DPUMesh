#!/usr/bin/env python3
"""cpuidle_log.py OUT [PERIOD_S]: every PERIOD_S (default 1 s), one JSON line per sample: the time, and per online
CPU its cumulative idle-state residency (us) and entry count (/sys/devices/system/cpu/cpuN/cpuidle/stateK/{time,usage})
and its /proc/stat jiffies (user nice system idle iowait irq softirq steal). Differences between two samples give, per
CPU and window, the fraction of time in each state and the entries per second."""
import json, os, sys, time
out, period = sys.argv[1], float(sys.argv[2]) if len(sys.argv) > 2 else 1.0
C = '/sys/devices/system/cpu'
def online():
    s = open(f'{C}/online').read().strip(); cpus = []
    for part in s.split(','):
        a, _, b = part.partition('-'); cpus += list(range(int(a), int(b or a) + 1))
    return cpus
names = None
with open(out, 'a') as f:
    while True:
        t = time.time(); cpus = online()
        if names is None:
            names = [open(f'{C}/cpu0/cpuidle/state{k}/name').read().strip() for k in range(len(os.listdir(f'{C}/cpu0/cpuidle')))
                     if os.path.exists(f'{C}/cpu0/cpuidle/state{k}/name')]
            f.write(json.dumps({'states': names}) + '\n')
        idle = {}
        for c in cpus:
            idle[c] = [[int(open(f'{C}/cpu{c}/cpuidle/state{k}/time').read()), int(open(f'{C}/cpu{c}/cpuidle/state{k}/usage').read()),
                        int(open(f'{C}/cpu{c}/cpuidle/state{k}/disable').read())] for k in range(len(names))]
        stat = {int(l.split()[0][3:]): [int(x) for x in l.split()[1:9]] for l in open('/proc/stat') if l.startswith('cpu') and l[3].isdigit()}
        f.write(json.dumps({'t': t, 'idle': idle, 'stat': {c: stat[c] for c in cpus if c in stat}}) + '\n'); f.flush()
        time.sleep(max(0.0, period - (time.time() - t)))
