#!/usr/bin/env python3
"""run_mi.py RESULTS_DIR: the overhead ladder measured the MeshInsight way.

Per configuration, once each, as short as possible:
  latency1  one request outstanding (1 k6 VU, closed loop), 2 s warm + 13 s
  max       the configuration's maximum throughput on this setup, by a step
            search (maxrate): +10% per 10 s step until a step sheds or fails
  r<rate>   25/50/75/100% of that maximum. k6 open loop, 20 s: 2 s warm, cgroup CPU and /proc
            context switches over 2.5-10 s, perf 10-14.5 s, bpftrace 15-19 s.
Everything else (deployments, in-place steps, collection) is run.py's."""
import json, os, sys, time
import run as R

START = {'nosidecar': 4500, 'l5d': 2000, 'istio': 2000}
STEP = 1.10
# maximum load per configuration, given by the user (2026-10-15 14:05):
# no-sidecar 6,000, Linkerd 3,000, Istio 3,000 HTTP req/s
MAXRPS = {'N0-nosidecar': 6000, 'N0t-nosidecar-trace': 6000,
          'L1-opaque': 3000, 'L2-l7': 3000, 'L3-authz': 3000, 'L4-traffic': 3000, 'L5-telemetry': 3000,
          'I1-l4': 3000, 'I2n-l7-notls': 3000, 'I2-l7': 3000, 'I3-authz': 3000, 'I4-traffic': 3000, 'I5-telemetry': 3000}
FRACS = (0.25, 0.50, 0.75, 1.00)
# MI_RATES=100,500,...: these offered loads for every configuration instead of FRACS
# of its maximum; MI_CFGS=cfg,...: only these configurations (deployments without
# one are skipped)
RATES = [int(x) for x in os.environ['MI_RATES'].split(',')] if os.environ.get('MI_RATES') else None
ONLY = set(os.environ['MI_CFGS'].split(',')) if os.environ.get('MI_CFGS') else None
# MI_FRESH=1: every configuration on its own deployment, its in-place steps applied
# before warmup, so an overloaded point cannot carry over into the next configuration
FRESH = bool(os.environ.get('MI_FRESH'))
# MI_STOP_P50_MS and MI_STOP_P99_MS (a load curve): a configuration's rates stop once its p50 and its p99 have each reached
# these at some load (the figure's curves end there), or at a load where 5% or more of the requests failed
STOP_P50, STOP_P99 = (float(os.environ[k]) if os.environ.get(k) else None for k in ('MI_STOP_P50_MS', 'MI_STOP_P99_MS'))
# 20 s per point (user, 2026-10-15): 2 s warm, cgroup CPU and /proc context switches
# over 2.5-10 s, perf 10-14.5 s, bpftrace (syscalls, switches) 15-19 s
R.WARM_S, R.MEASURE_S, R.PROF_S = 2, 13, 5
R.A0, R.A1, R.B0, R.B_S, R.C0, R.C_S = 2.5, 10, 10, 4.5, 15, 4


def maxrate(cfg, mesh, d):
    """Maximum throughput by a step search: 10 s k6 runs (2 s warm, 8 s measured)
    from START up by STEP; a step passes when it sheds nothing, fails nothing and
    achieves >= 97% of the offered rate. The maximum is the achieved rate of the
    last passing step (if the first step fails, the search walks down)."""
    os.makedirs(d, exist_ok=True)
    rate, steps, best = START.get(mesh or 'nosidecar', 2000), [], None
    direction = 0
    for _ in range(25):
        R.wait_quiet(CTRS)
        tag = f'max-{cfg}-{rate}-{int(time.time())}'
        R.k6_start(tag, rate, 2, 8, 0)
        res = R.k6_wait(tag, timeout=120)
        ach = res['reqs']['count'] / 8
        drop = (res.get('dropped') or {}).get('count', 0)
        ok = drop == 0 and res['failed']['rate'] == 0 and ach >= 0.97 * rate
        steps.append({'offered': rate, 'achieved': ach, 'drop': drop, 'fail': res['failed']['rate'],
                      'p50': res['dur']['p(50)'], 'p99': res['dur']['p(99)'], 'pass': ok})
        R.log(f"  {cfg} max-step {rate}: {ach:.0f} req/s p99 {res['dur']['p(99)']:.0f} ms drop {drop} "
              f"fail {res['failed']['rate']:.4f} {'pass' if ok else 'FAIL'}")
        if ok:
            best = ach
            if direction < 0:
                break
            direction = 1
            rate = round(rate * STEP)
        else:
            if direction > 0:
                break
            direction = -1
            rate = round(rate / STEP)
    mx = best if best else steps[-1]['achieved']
    json.dump({'cfg': cfg, 'max_rps': mx, 'steps': steps}, open(f'{d}/max.json', 'w'), indent=1)
    R.log(f"  {cfg} max: {mx:.0f} req/s")
    return mx


def fresh(plan):
    """PLAN with one configuration per deployment; earlier in-place steps move to pre."""
    out = []
    for dep, group, pre, cfgs in plan:
        acc = list(pre)
        for cfg, steps in cfgs:
            acc += steps
            out.append((f'{dep}+{cfg}' if len(cfgs) > 1 else dep, group, list(acc), [(cfg, [])]))
    return out


def restarts():
    """Restart count per boutique container that has restarted (sidecars are init containers)."""
    pods = json.loads(R.kubectl('-n', R.NS, 'get', 'pods', '-o', 'json'))['items']
    return {f"{p['metadata']['name']}/{c['name']}": c['restartCount'] for p in pods
            for c in p['status'].get('initContainerStatuses', []) + p['status'].get('containerStatuses', [])
            if c.get('restartCount')}


def latency1(cfg, d):
    os.makedirs(d, exist_ok=True)
    R.wait_quiet(CTRS)
    tag = f'lat1-{cfg}-{int(time.time())}'
    R.j1(f"cd {R.K6}; rm -f out-{tag}.json; nohup taskset -c 4-15 ./k6 run -q --no-color -e TARGET={R.FRONTENDS[0]} "
         f"-e WARM_S=2 -e MEASURE_S=13 -e OUT={R.K6}/out-{tag}.json {R.K6_SCRIPT1} > k6-{tag}.log 2>&1 < /dev/null & echo $! > {R.K6}/pid-{tag}")
    res = R.k6_wait(tag, timeout=120)
    json.dump(res, open(f'{d}/k6.json', 'w'), indent=1)
    dur = res['dur']
    R.log(f"  {cfg} latency1: {res['reqs']['count'] / 13:.0f} req/s  avg {dur['avg']:.2f} p50 {dur['p(50)']:.2f} "
          f"p90 {dur['p(90)']:.2f} p99 {dur['p(99)']:.2f} ms  fail {res['failed']['rate']:.4f}")


def main():
    global CTRS
    res = sys.argv[1]
    os.makedirs(res, exist_ok=True)
    R.LOG = f'{res}/run.log'
    R.log('start MeshInsight-style', json.dumps({'start': START, 'step': STEP, 'fracs': FRACS, 'rates': RATES, 'profile': R.PROFILE,
                                                 'only': sorted(ONLY) if ONLY else None, 'fresh': FRESH}), 'cpu:',
          R.sh('cat /sys/devices/system/cpu/smt/control /sys/devices/system/cpu/intel_pstate/no_turbo '
               '/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor').split(),
          'uncore min:', R.sh('cat /sys/devices/system/cpu/intel_uncore_frequency/uncore0*/min_freq_khz', check=False).split())
    for dep, group, pre, cfgs in (fresh(R.PLAN) if FRESH else R.PLAN):
        cfgs = [c for c in cfgs if not ONLY or c[0] in ONLY]
        if not cfgs:
            continue
        mesh = R.mesh_of(group)
        while R.others_running():   # another user's experiment: wait for it before deploying
            R.log('  WAIT another user is running:', R.others_running().splitlines()[0][:100]); time.sleep(60)
        try:
            R.log(f'== deploy {dep} ({group}, pre {pre})')
            R.deploy(group, mesh)
            R.apply_steps(group, pre)
            if pre:
                time.sleep(15)
            bad = R.smoke()
            if bad:
                raise RuntimeError(f'smoke failed: {bad[:4]}')
            CTRS = R.containers()
            R.check_containers(CTRS, group, pre)
            R.light_load(30)
            # the policies are in effect (each mesh's own view of its configuration)
            ev, bad = R.evidence(group, pre, cfgs[0][0])
            os.makedirs(f'{res}/{cfgs[0][0]}', exist_ok=True)
            json.dump({'pre': pre, 'evidence': ev, 'failed': bad}, open(f'{res}/{cfgs[0][0]}/evidence.json', 'w'), indent=1)
            if ev:
                R.log(f'  {cfgs[0][0]} evidence: ' + '; '.join(f'{k}={v}' for k, v in ev.items())[:600])
            if bad:
                raise RuntimeError(f'policy not in effect: {bad}')
            for cfg, steps in cfgs:
                if steps:
                    R.apply_steps(group, steps)
                    R.light_load(25 if mesh == 'l5d' else 50)
                    bad = R.smoke()
                    if bad:
                        raise RuntimeError(f'smoke failed after {steps}: {bad[:4]}')
                mx = MAXRPS.get(cfg, 3000)
                meta = {'cfg': cfg, 'deployment': dep, 'group': group, 'pre': pre, 'steps': steps, 'rep': '1',
                        'containers': CTRS, 'mesh': mesh, 'max_rps': mx, 'c_s': R.C_S, 'b_s': R.B_S}
                latency1(cfg, f'{res}/{cfg}/latency1')
                hit50 = hit99 = False
                for rate in RATES or [round(mx * f) for f in FRACS]:
                    frac = rate / mx
                    d = f'{res}/{cfg}/rep1/r{rate}'
                    os.makedirs(d, exist_ok=True)
                    # a container its probe restarted has a new cgroup: count the running ones
                    CTRS = R.containers()
                    r0 = restarts()
                    json.dump(dict(meta, frac=frac, containers=CTRS), open(f'{d}/meta.json', 'w'), indent=1)
                    R.measure(cfg, rate, d, CTRS)
                    r1 = restarts()
                    json.dump({'before': r0, 'after': r1}, open(f'{d}/restarts.json', 'w'), indent=1)
                    if r1 != r0:
                        R.log(f'  {cfg} r{rate}: containers restarted during the point:',
                              json.dumps({k: v - r0.get(k, 0) for k, v in r1.items() if v != r0.get(k, 0)}))
                    if STOP_P50 is not None and STOP_P99 is not None and os.path.exists(f'{d}/summary.json'):
                        s = json.load(open(f'{d}/summary.json'))
                        hit50 |= s['p50_ms'] >= STOP_P50
                        hit99 |= (s['p99_ms'] or 0) >= STOP_P99
                        if (s.get('fail_rate') or 0) >= 0.05 or (hit50 and hit99):
                            R.log(f'  {cfg}: load curve stops at {rate} req/s (p50 {s["p50_ms"]:.0f} ms, p99 {s["p99_ms"] or 0:.0f} ms, '
                                  f'failed {100 * (s.get("fail_rate") or 0):.1f}%)')
                            break
        except Exception as e:
            R.log(f'!! {dep}: {e}')
    R.kubectl('delete', 'ns', R.NS, '--ignore-not-found', '--wait=false', check=False)
    R.log('done')


CTRS = {}
if __name__ == '__main__':
    main()
