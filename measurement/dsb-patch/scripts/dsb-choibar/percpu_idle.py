#!/usr/bin/env python3
"""percpu_idle.py CPUIDLE POINTDIR...: per CPU idle fraction (/proc/stat idle+iowait jiffies) and idle-state entries per
second over each point's CPU window (snap.json a.t .. b.t), from cpuidle_log.py's 1 s samples."""
import json, os, sys
HZ = os.sysconf('SC_CLK_TCK')
rows = [r for r in (json.loads(l) for l in open(sys.argv[1])) if 't' in r]
for d in sys.argv[2:]:
    s = json.load(open(f'{d}/snap.json'))
    a, b = s['a']['t'], s['b']['t']
    ra = min(rows, key=lambda r: abs(r['t'] - a)); rb = min(rows, key=lambda r: abs(r['t'] - b))
    dt = rb['t'] - ra['t']
    idle, ent = [], []
    for c in sorted(ra['stat'], key=int):
        x, y = ra['stat'][c], rb['stat'][c]
        idle.append(((y[3] - x[3]) + (y[4] - x[4])) / HZ / dt)
        ent.append(sum(sb[1] - sa[1] for sa, sb in zip(ra['idle'][c], rb['idle'][c])) / dt)
    print(f"{'/'.join(d.split('/')[-5:])}: idle {sum(idle):.2f} cores; per CPU " + ' '.join(f'{v:.2f}' for v in idle)
          + f"; idle entries/s per CPU {sum(ent) / len(ent):.0f}")
