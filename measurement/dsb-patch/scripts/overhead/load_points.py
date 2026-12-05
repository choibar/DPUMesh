"""load_points.py: which measured point the load figures take at each load (plot_load.py, plot_added.py).

Input: a measurement set's raw/points.csv (mesh-bench/results/policy-20261108-smtoff/ana/export_points.py).
SET:
  on    jet2 C-states default;
  off   jet2 C6/C6P off.
Ambient's waypoint per load:
  - 1 x 2 at 100-250 req/s;
  - 1 x 8 at 500;
  - 3 x 4 at 1,500;
  - 2 x 4 at 1,000 and from 2,000.
Latency points must have been measured without perf running (perf_in_latency = no).
Points that dropped or failed requests are left out."""
import csv

# per panel and load range, the source directories in order (a list of several = their mean);
#   cpu (host and proxy CPU): the first load after a deployment carries the app's warm-up (+0.3 core of app CPU at
#                             1,000 req/s when a run starts there), so 1,000 req/s comes from a run that went through
#                             lower loads first; CPU is measured before perf runs, so perf does not matter here
#   lat (latency):            only points measured without perf in the latency window
# p26 above 1,000 req/s: the 250 req/s curve, its redo (the points that had the login sessions at 0.3 core or more, measured
# again, chain-p26r.sh) and two more runs of each curve's knee (chain-p26k.sh, stopped after two repetitions at the
# user's request); a load's value is the mean of its runs
P26_HIGH = ['p26-20261111-noc6/load', 'p26-20261111-noc6-redo', 'p26-20261111-noc6-knee/r1', 'p26-20261111-noc6-knee/r2']
_DSB = 'dsb-hotel-20261112-noc6'
_DSBP = 'dsb-choibar-l30-20261113-noc6'
SOURCES = {
    'on': {'cpu': {'low': ['lowload-20261109-c6on-noperf'], 'k': ['policy-20261108-smtoff', 'policy-20261108-smtoff-rep2'],
                   'high': ['load-20261109-c6on']},
           'lat': {'low': ['lowload-20261109-c6on-noperf'], 'k': ['load-20261109-c6on'], 'high': ['load-20261109-c6on']}},
    'off': {'cpu': {'low': ['lowload-20261109-noc6-noperf'], 'mid': ['policy-20261109-noc6'], 'k': ['policy-20261109-noc6'],
                    'high': ['policy-20261109-noc6/load']},
            'lat': {'low': ['lowload-20261109-noc6-noperf'], 'mid': ['policy-20261109-noc6'], 'k': ['policy-20261109-noc6'],
                    'high': ['policy-20261109-noc6/load']}},
    'p26': {'cpu': {'low': ['p26-20261111-noc6-lowload-noperf'], 'mid': ['p26-20261111-noc6'], 'k': ['p26-20261111-noc6'],
                    'high': P26_HIGH},
            'lat': {'low': ['p26-20261111-noc6-lowload-noperf'], 'mid': ['p26-20261111-noc6'], 'k': ['p26-20261111-noc6'],
                    'high': P26_HIGH}},
    # DeathStarBench hotelReservation, 25 pods (dsb-hotel-20261112-noc6): low load in lowload/, 500 req/s the policy run (k6);
    # from 1,000 req/s the load curve with DeathStarBench's wrk2 (dsb-hotel-20261112-noc6-wrk2/load; at 1,000 req/s k6 gives
    # the meshes 0.2-0.5 core more than wrk2, whose exponential arrivals let the proxies batch, so the curve keeps one load
    # generator from 1,000 req/s on)
    'dsb': {p: {'low': [f'{_DSB}/lowload'], 'mid': [_DSB], 'k': [f'{_DSB}-wrk2/load'], 'high': [f'{_DSB}-wrk2/load']} for p in ('cpu', 'lat')},
    # dsbp: hotelReservation as the choibar fork deploys it, 30 pods, every load wrk2: 100-250 req/s lowload/, 500 and
    # 1,000 the policy run (1,000 after 250 and 500 there, so without the deployment's warm-up), above the load curve
    'dsbp': {p: {'low': [f'{_DSBP}/lowload'], 'mid': [_DSBP], 'k': [_DSBP], 'high': [f'{_DSBP}/load']} for p in ('cpu', 'lat')},
}
# a later run of the same configurations that replaces an earlier one for these configurations and loads
# (C_on: ambient at 2 x 4 again, because the first run's points had the login sessions at 0.3-1.1 core)
# (CPU at 1,000 req/s still comes from the run that passed lower loads first: see SOURCES)
PREFER = {'on': [('load-20261109-c6on-amb2', ('A2-l7', 'A2all-all'), 1000)], 'off': [],
          # p26: the figure points whose CPU window had the login sessions at 0.3 core or more, measured again on a fresh
          # deployment of their configuration (chain-p26r.sh); filled in once the campaign is done (P26_REDO below)
          'p26': [], 'dsb': [], 'dsbp': []}
# per configuration, sources that replace SOURCES at every load (same panels and bands):
# C_off: Linkerd's control plane was on jet2 during the 11-09 runs; on 11-10 it moved to jet1 and every Linkerd
# measurement ran again (policy-20261110-noc6-l5dcp). No mesh stays from SOURCES (the baseline of every mesh).
_L5DCP = 'policy-20261110-noc6-l5dcp'
_L5DCP_SRC = {'low': [f'{_L5DCP}/lowload'], 'mid': [_L5DCP], 'k': [_L5DCP], 'high': [f'{_L5DCP}/load']}
CFG_SOURCES = {'on': {}, 'off': {c: {'cpu': _L5DCP_SRC, 'lat': _L5DCP_SRC} for c in ('L1-opaque', 'L2-l7', 'L2all-all')}, 'p26': {},
               'dsbp': {}}
# dsb: the configurations whose 500 / 1,000 req/s points ran again on fresh deployments (dsb/layout/redo1.txt; the dsb copy of
# policy_cost.py says why): I2-l7 and I2all-all in istio-redo (250, 500, 1,000), L2all-all in l5d-redo (250, 500)
CFG_SOURCES['dsb'] = {
    'I2-l7': {p: {'low': [f'{_DSB}/lowload'], 'mid': [f'{_DSB}/istio-redo'], 'k': [f'{_DSB}-wrk2/load'], 'high': [f'{_DSB}-wrk2/load']} for p in ('cpu', 'lat')},
    'I2all-all': {p: {'low': [f'{_DSB}/lowload'], 'mid': [f'{_DSB}/istio-redo'], 'k': [f'{_DSB}-wrk2/load'], 'high': [f'{_DSB}-wrk2/load']} for p in ('cpu', 'lat')},
    'L2all-all': {p: {'low': [f'{_DSB}/lowload'], 'mid': [f'{_DSB}/l5d-redo'], 'k': [f'{_DSB}-wrk2/load'], 'high': [f'{_DSB}-wrk2/load']} for p in ('cpu', 'lat')},
    # Linkerd L7: its wrk2 curve plus the 50 req/s steps between 4,500 and 4,750 (l5d-knee; a load in both is their mean)
    'L2-l7': {p: {'low': [f'{_DSB}/lowload'], 'mid': [_DSB], 'k': [f'{_DSB}-wrk2/load', f'{_DSB}-wrk2/l5d-knee'],
                  'high': [f'{_DSB}-wrk2/load', f'{_DSB}-wrk2/l5d-knee']} for p in ('cpu', 'lat')}}
RATES = [100, 250, 500, 1000, 1500, 2000, 2500, 3000, 3500, 4000, 5000, 6000]
# p26 and p26c: a point whose CPU window had the login sessions at this many cores or more is left out of the means
P26_QUIET = 0.3
# p26c: the 26-pod points taken exactly as C_off takes its own: C_off's loads (RATES) and waypoint table (WP)
SOURCES['p26c'], PREFER['p26c'], CFG_SOURCES['p26c'] = SOURCES['p26'], PREFER['p26'], {}
# label, L7 base config, every-policy config, colour
LINES = [('No mesh', 'N0-nosidecar', None, '#52514e'), ('Linkerd', 'L2-l7', 'L2all-all', '#2a78d6'),
         ('Istio sidecar', 'I2-l7', 'I2all-all', '#eb6834'), ('Istio ambient', 'A2-l7', 'A2all-all', '#1baf7a'),
         ('Cilium', 'C2-l7', 'C2all-all', '#eda100')]


def WP(rate):
    return '1x2' if rate <= 250 else '1x8' if rate == 500 else '3x4' if rate == 1500 else '2x4'


def bad(r):
    return int(r['dropped']) or float(r['fail_rate'])


class Points:
    def __init__(self, csv_path, set_):
        self.rows = [r for r in csv.DictReader(open(csv_path)) if r['rate'] != 'latency1']
        self.sources = SOURCES[set_]
        self.prefer = PREFER[set_]
        self.cfg_sources = CFG_SOURCES[set_]
        self.quiet = P26_QUIET if set_ in ('p26', 'p26c', 'dsb', 'dsbp') else None
        self.set_ = set_
        # C_off and C_on: the fixed loads and waypoint table above. Other sets (p26: the load curve at 250 req/s steps):
        # every measured load, and the waypoint chosen per load by the selection rule (_wp_rule)
        self.rates = RATES if set_ in ('on', 'off', 'p26c') else sorted({int(r['rate']) for r in self.rows})
        self.wp = WP if set_ in ('on', 'off', 'p26c') else self._wp_rule()

    LADDER = ('2x4', '4x4', '6x4')      # dsbp's load-curve waypoint settings, cheapest first

    def _wp_rule(self):
        """ambient's waypoint per load: 1 x 2 up to 250, 1 x 8 at 500, 2 x 4 at 1,000 (the policy run has only that);
        above 1,000 the cheaper 2 x 4 unless its A2-l7 point has a thread at 0.8 core or more while 3 x 4 has none."""
        thr = {}
        for r in self.rows:
            if r['config'] == 'A2-l7' and r['waypoint'] in ('2x4', '3x4') and r['max_thread_core']:
                thr.setdefault((int(r['rate']), r['waypoint']), []).append(float(r['max_thread_core']))

        if self.set_ == 'dsbp':
            # above 1,000: one setting for the whole curve, the cheapest ladder setting whose A2-l7 load curve keeps its
            # busiest thread below 0.8 core at every load AND ends with the host full (at most IDLE_MAX core of jet2 idle
            # at its last load: 16 CPUs - host_raw). User 2026-11-13: every curve must end host-bound; at 30 pods 2 x 4's
            # waypoint threads stopped at 0.73-0.79 core with 0.46 core idle at its end, 4 x 4 ended with 0.11-0.21
            IDLE_MAX, NCPU = 0.3, 16
            above = None
            for w in self.LADDER:
                pts = sorted((int(r['rate']), r) for r in self.rows
                             if r['config'] == 'A2-l7' and r['waypoint'] == w and int(r['rate']) > 1000)
                if not pts:
                    continue
                above = w                  # the last measured setting if none qualifies
                if (all(float(r['max_thread_core'] or 0) < 0.8 for _, r in pts)
                        and NCPU - float(pts[-1][1]['host_raw']) <= IDLE_MAX):
                    break
            self.wp_above = above or '2x4'

            def wp_ladder(rate):
                if rate <= 250:
                    return '1x2'
                if rate == 500:
                    return '1x8'
                if rate <= 1000:
                    return '2x4'
                return self.wp_above
            return wp_ladder

        def wp(rate):
            if rate <= 250:
                return '1x2'
            if rate == 500:
                return '1x8'
            a, b = thr.get((rate, '2x4')), thr.get((rate, '3x4'))
            return '3x4' if rate > 1000 and a and max(a) >= 0.8 and b and max(b) < 0.8 else '2x4'
        return wp

    def band(self, rate, panel, cfg=None):
        srcs = self.cfg_sources[cfg][panel] if cfg in self.cfg_sources else self.sources[panel]
        if rate == 1000:
            return srcs['k']
        if rate == 500 and 'mid' in srcs:
            return srcs['mid']
        if rate <= 500:
            return srcs['low']
        return srcs['high']

    def pick(self, cfg, rate, panel):
        """the matching rows of this panel's sources at this load (several sources = several rows); perf-free for lat."""
        out = []
        srcs = self.band(rate, panel, cfg)
        for src, cfgs, lo in self.prefer:
            # lo: from this load up, or a set of loads (p26: only the points measured again)
            hit = rate in lo if isinstance(lo, (set, frozenset, tuple)) else rate >= lo
            if cfg in cfgs and hit and not (panel == 'cpu' and rate == 1000) and any(
                    r['set'] == src and r['config'] == cfg and int(r['rate']) == rate and (not r['waypoint'] or r['waypoint'] == self.wp(rate))
                    for r in self.rows):
                srcs = [src]
        for src in srcs:
            for r in self.rows:
                if r['set'] == src and r['config'] == cfg and int(r['rate']) == rate and (not r['waypoint'] or r['waypoint'] == self.wp(rate)):
                    if panel == 'lat' and r['perf_in_latency'] != 'no':
                        continue
                    if self.quiet is not None and r['user_slice'] and float(r['user_slice']) >= self.quiet:
                        continue
                    out.append(r)
        return out

    def series(self, cfg, panel):
        """clean points (rate, host, proxy ms per request, p50 ms, p99 ms; means over the sources), the overload onset (the first
        load from which every measured load dropped or failed), and the single bad points below it."""
        got = [(rate, self.pick(cfg, rate, panel)) for rate in self.rates]
        got = [(rate, rs) for rate, rs in got if rs]
        badr = [rate for rate, rs in got if any(bad(r) for r in rs)]
        onset = next((rate for rate, _ in got if all(x in badr for x, _ in got if x >= rate)), None) if badr else None
        pts = []
        for rate, rs in got:
            if rate in badr:
                continue
            m = lambda f: sum(f(r) for r in rs) / len(rs)
            pts.append((rate, m(lambda r: float(r['host'])), m(lambda r: 1000 * float(r['proxy']) / float(r['rps'])),
                        m(lambda r: float(r['p50_ms'])), m(lambda r: float(r['p99_ms']))))
        stray = [f"{rate:,} ({100 * max(float(r['fail_rate']) for r in rs):.2f}% failed)" for rate, rs in got
                 if rate in badr and (onset is None or rate < onset)]
        return pts, onset, stray

    def series_all(self, cfg, panel):
        """every measured load, the points with drops or failures included: (rate, values) where values holds the means
        over the sources of host, proxy_ms, p50, p99, completed_rps (k6's completed requests per second, failed ones
        included), achieved_rps (the successful ones: completed x (1 - fail_rate)), dropped (requests k6 could not send),
        fail_rate, and status: 'failed' (5% or more of the requests failed: the latency is mostly that of error
        responses), 'dropped' (k6 dropped requests, or under 5% failed), 'low_rps' (neither, but achieved < 95% of
        offered) or 'clean'."""
        out = []
        for rate in self.rates:
            rs = self.pick(cfg, rate, panel)
            if not rs:
                continue
            m = lambda f: sum(f(r) for r in rs) / len(rs)
            v = {'host': m(lambda r: float(r['host'])) if all(r['host'] for r in rs) else None,
                 'proxy_ms': m(lambda r: 1000 * float(r['proxy']) / float(r['rps'])) if all(r['proxy'] and float(r['rps']) for r in rs) else None,
                 'p50': m(lambda r: float(r['p50_ms'])), 'p99': m(lambda r: float(r['p99_ms'])),
                 'completed_rps': m(lambda r: float(r['rps'])),
                 'achieved_rps': m(lambda r: float(r['rps']) * (1 - float(r['fail_rate']))),
                 'dropped': m(lambda r: int(r['dropped'])), 'fail_rate': m(lambda r: float(r['fail_rate']))}
            v['status'] = ('failed' if v['fail_rate'] >= 0.05 else 'dropped' if v['dropped'] or v['fail_rate'] else
                           'low_rps' if v['achieved_rps'] < 0.95 * rate else 'clean')
            out.append((rate, v))
        return out
