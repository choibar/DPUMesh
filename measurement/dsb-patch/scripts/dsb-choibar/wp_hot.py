#!/usr/bin/env python3
"""wp_hot.py RES LIMIT: exit 0 when the next waypoint setting is needed, else 1: a point of A2-l7 under RES
(RES/A2-l7/rep1/r<rate>/summary.json) had its busiest waypoint thread at LIMIT core or more, or the A2-l7 curve's last
point left more than IDLE_MAX (0.3) core of jet2 idle (16 CPUs - host_busy, everything included): the curve did not end
with the host's cores full (user 2026-11-13: every curve must end host-bound; at 30 pods the 2x4 waypoint's threads
stopped at 0.73-0.79 core with 0.44 core idle). The load curve's waypoint rule (overhead/load_points.py) takes the second
waypoint setting at a load only then, so the second setting is measured only then."""
import glob, json, sys

IDLE_MAX, NCPU = 0.3, 16
res, limit = sys.argv[1], float(sys.argv[2])
hot, pts = [], []
for f in sorted(glob.glob(f'{res}/A2-l7/rep1/r*/summary.json')):
    s = json.load(open(f))
    pts.append(s)
    t = (s.get('proxy_max_thread') or {}).get('waypoint')
    if t and t[0] >= limit:
        hot.append(f"{s['rate']} req/s {t[0]:.2f} {t[1]}")
last = max(pts, key=lambda s: s['rate']) if pts else None
idle = NCPU - last['host_busy'] if last else 0
print('waypoint threads at or above', limit, 'core:', '; '.join(hot) or 'none',
      f"| last point {last['rate'] if last else '-'} req/s: {idle:.2f} core idle (limit {IDLE_MAX})")
sys.exit(0 if hot or idle > IDLE_MAX else 1)
