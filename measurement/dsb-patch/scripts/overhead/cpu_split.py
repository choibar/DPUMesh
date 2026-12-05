#!/usr/bin/env python3
"""cpu_split.py [off|on]: where each mesh's added host CPU goes, from the per-container cgroup cpu.stat (user / system).

host diff = proxy (user + system) + app containers' change (user + system) + change of the CPU outside the pods.
Host CPU and 'outside' exclude the login sessions (user.slice), as everywhere else.
Also (measurement REPORT 3.4, Fig. D): the proxy containers' CPU by proxy kind and the CPU of one pass (components:
the kind's CPU / the calls and frontend requests that pass it, CALLS_IN and PASSES below), and a sidecar mesh's
sidecars by service (services).
  off  measurement/C_off: policy-20261109-noc6 (Linkerd from policy-20261110-noc6-l5dcp, control plane on jet1)
  on   measurement/C_on: policy-20261108-smtoff; a configuration also in -rep2 is the mean of the two runs
       (the same points policy_cost.py uses)"""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import hostdp
R = '/home/jukebox/microservices-demo/mesh-bench/results'
SET = sys.argv[1] if len(sys.argv) > 1 else 'off'
CFGS = ('L2-l7', 'I2-l7', 'I2n-l7-notls', 'A2-l7', 'C2-l7', 'L1-opaque', 'I1-l4', 'A1-l4', 'C0-base')


def dirs(cfg, rate):
    if SET == 'off':
        base = 'policy-20261110-noc6-l5dcp' if cfg[0] == 'L' else 'policy-20261109-noc6'
        d = f'{R}/{base}/{cfg}/rep1/r{rate}'
        if cfg == 'A2-l7' and rate == 1000:
            d = f'{R}/policy-20261109-noc6/amb-wp-hi/A2-l7/rep1/r1000'
        return [d]
    if SET == 'dsb':                # DeathStarBench hotelReservation, 25 pods; I2-l7 from its redo (the dsb policy_cost.py)
        d = f'{R}/dsb-hotel-20261112-noc6/{cfg}/rep1/r{rate}'
        if cfg == 'A2-l7' and rate == 1000:
            d = f'{R}/dsb-hotel-20261112-noc6/amb-wp-hi/A2-l7/rep1/r1000'
        if cfg in ('I2-l7', 'I1-l4', 'I2n-l7-notls', 'I1n-l4-notls'):
            d = f'{R}/dsb-hotel-20261112-noc6/istio-redo/{cfg}/rep1/r{rate}'
        return [d]
    if SET == 'dsbp':               # hotelReservation as the choibar fork deploys it, 30 pods (dsb-choibar/chain-dsb.sh)
        d = f'{R}/dsb-choibar-l30-20261113-noc6/{cfg}/rep1/r{rate}'
        if cfg == 'A2-l7' and rate == 1000:
            d = f'{R}/dsb-choibar-l30-20261113-noc6/amb-wp-hi/A2-l7/rep1/r1000'
        return [d]
    if SET in ('p26', 'p26c'):      # 26 pods (chain-p26.sh); Linkerd in the same run (its control plane already on jet1)
        d = f'{R}/p26-20261111-noc6/{cfg}/rep1/r{rate}'
        if cfg == 'A2-l7' and rate == 1000:
            d = f'{R}/p26-20261111-noc6/amb-wp-hi/A2-l7/rep1/r1000'
        return [d]
    return [d for d in (f'{R}/policy-20261108-smtoff/{cfg}/rep1/r{rate}', f'{R}/policy-20261108-smtoff-rep2/{cfg}/rep1/r{rate}')
            if os.path.exists(d + '/snap.json')]


def one(d):
    sn = json.load(open(d + '/snap.json')); meta = json.load(open(d + '/meta.json')); s = json.load(open(d + '/summary.json'))
    a, b = sn['a'], sn['b']; dt = b['t'] - a['t']
    dp = hostdp.split(sn, s)
    out = {'host': dp['host_all'], 'rps': s['rps'], 'outside': dp['kernel_nocg'] + dp['mgmt'],
           'proxy_user': 0, 'proxy_system': 0, 'app_user': 0, 'app_system': 0}
    for c in meta['containers'].values():
        k = os.path.basename(c['cgroup'])[len('cri-containerd-'):-len('.scope')]
        if k not in a['cg'] or k not in b['cg'] or 'usage_usec' not in a['cg'][k] or 'usage_usec' not in b['cg'][k]:
            continue
        role = 'proxy' if c['role'] == 'sidecar' else 'app'
        for f in ('user_usec', 'system_usec'):
            out[f"{role}_{f.split('_')[0]}"] += (b['cg'][k][f] - a['cg'][k][f]) / 1e6 / dt
    return out


def split(cfg, rate):
    runs = [one(d) for d in dirs(cfg, rate)]
    return {k: sum(r[k] for r in runs) / len(runs) for k in runs[0]}, len(runs)


# Calls between services per 23 frontend requests (k6's task mix: / 1, /setCurrency 2, /product 13, POST /cart 3,
# GET /cart 3, checkout 1), by the service that receives them: 226, 9.8 per frontend request.
#   per URL: the DPU proxy's counts (dpumesh-urlprobe-20261103/url_probe.json: / 13, /product 12, POST /cart 2,
#   GET /cart 13 with one item); GET /cart with an empty cart (a k6 iteration starts a new session) is 11 and the
#   checkout page with one item 18, from the OB source.
#   checks: k6 sent this mix (dpumesh-lat-20261103 k6.csv: 13.0 / 3.0 / 3.0 / 1.9 / 1.0 / 1.0 per 23), and under load
#   the DPU proxy's per-service counts have this distribution (each 0.84 of these values, one common factor).
CALLS_IN = {'productcatalogservice': 120, 'currencyservice': 45, 'adservice': 14, 'cartservice': 22,
            'recommendationservice': 17, 'shippingservice': 5, 'checkoutservice': 1, 'paymentservice': 1,
            'emailservice': 1}
CALLS_OUT = {'recommendationservice': 17, 'checkoutservice': 10}
CALLS = sum(CALLS_IN.values())
CALLS_OUT['frontend'] = CALLS - sum(CALLS_OUT.values())
REQS = 23
# passes of a proxy per second = PASSES[component](calls/s, frontend requests/s):
#   a call passes the caller's sidecar and the callee's; the frontend's sidecar also receives the request from k6;
#   ambient: the ztunnel on the caller's side, the waypoint, the ztunnel on the callee's side (one ztunnel process on
#   this one node), and k6's request enters through ztunnel only; Cilium: the L7 rules are on every backend port and on
#   the frontends' 8080 (mk.py cil-l7), so cilium-envoy is passed once per call and once per frontend request.
PASSES = {'sidecar': lambda c, r: 2 * c + r, 'ztunnel': lambda c, r: 2 * c + r, 'waypoint': lambda c, r: c,
          'cilium-envoy': lambda c, r: c + r}


def proxy_cpu(d):
    """{(kind, service or pod): [user cores, kernel cores]} of the proxy containers of one point, and its req/s"""
    sn = json.load(open(d + '/snap.json')); meta = json.load(open(d + '/meta.json')); s = json.load(open(d + '/summary.json'))
    a, b = sn['a'], sn['b']; dt = b['t'] - a['t']
    cpu = {}
    for c in meta['containers'].values():
        k = os.path.basename(c['cgroup'])[len('cri-containerd-'):-len('.scope')]
        if c['role'] != 'sidecar' or k not in a['cg'] or k not in b['cg'] or 'usage_usec' not in a['cg'][k] or 'usage_usec' not in b['cg'][k]:
            continue
        svc = c['pod'].rsplit('-', 1)[0] if c['pod'].rsplit('-', 1)[-1].isdigit() else c['pod']
        v = cpu.setdefault((c['kind'], svc), [0.0, 0.0])
        for i, f in enumerate(('user_usec', 'system_usec')):
            v[i] += (b['cg'][k][f] - a['cg'][k][f]) / 1e6 / dt
    return cpu, s['rps']


def components(cfg, rate):
    """{proxy kind (sidecar | ztunnel, waypoint | cilium-envoy): {'user', 'kernel' (cores), 'passes' (per second)}}:
    the proxy containers' cgroup CPU by kind, and how often a call or a frontend request passes that kind (PASSES);
    the mean over the runs."""
    out = {}
    runs = dirs(cfg, rate)
    for d in runs:
        cpu, rps = proxy_cpu(d)
        for kind in ('sidecar', 'ztunnel', 'waypoint', 'cilium-envoy'):
            vs = [v for (k, _), v in cpu.items() if k == kind]
            if vs:
                o = out.setdefault(kind, {'user': 0, 'kernel': 0, 'passes': 0})
                o['user'] += sum(v[0] for v in vs) / len(runs); o['kernel'] += sum(v[1] for v in vs) / len(runs)
                o['passes'] += PASSES[kind](CALLS * rps / REQS, rps) / len(runs)
    return out


def services(cfg, rate):
    """a sidecar mesh's sidecars by service: [(service, pods, passes per pod per second, share of the passes that are
    on the client side, ms per pass)], the first run"""
    d = dirs(cfg, rate)[0]
    cpu, rps = proxy_cpu(d)
    meta = json.load(open(d + '/meta.json'))
    pods = {}
    for c in meta['containers'].values():
        if c['role'] == 'sidecar':
            svc = c['pod'].rsplit('-', 1)[0] if c['pod'].rsplit('-', 1)[-1].isdigit() else c['pod']
            pods[svc] = pods.get(svc, 0) + 1
    rows = []
    for (kind, svc), v in cpu.items():
        cin = (CALLS_IN.get(svc, 0) + (REQS if svc == 'frontend' else 0)) * rps / REQS
        cout = CALLS_OUT.get(svc, 0) * rps / REQS
        if kind == 'sidecar' and cin + cout:
            rows.append((svc, pods[svc], (cin + cout) / pods[svc], cout / (cin + cout), 1000 * sum(v) / (cin + cout)))
    return sorted(rows, key=lambda r: -r[2])


if __name__ == '__main__':
    print(f'== {SET} 500 req/s, proxy containers by kind: cores (user, kernel); passes/s; ms per pass (user, kernel)')
    for cfg in ('I2-l7', 'L2-l7', 'A2-l7', 'C2-l7', 'I1-l4', 'L1-opaque', 'A1-l4'):
        for name, v in components(cfg, 500).items():
            print(f'   {cfg:9s} {name:13s} {v["user"] + v["kernel"]:.2f} ({v["user"]:.2f} {v["kernel"]:.2f})   {v["passes"]:6.0f}   '
                  f'{1000 * (v["user"] + v["kernel"]) / v["passes"]:.3f} ({1000 * v["user"] / v["passes"]:.3f} {1000 * v["kernel"] / v["passes"]:.3f})')
    for cfg in ('I2-l7', 'L2-l7'):
        print(f'== {SET} 500 req/s, {cfg} sidecars by service: pods, passes per pod per second, client-side share, ms per pass')
        for svc, n, per, client, ms in services(cfg, 500):
            print(f'   {svc:24s} {n:2d} {per:6.0f} {100 * client:4.0f}%  {ms:.3f}')
    for rate in (500, 1000):
        n0, nn = split('N0-nosidecar', rate)
        print(f'== {SET} {rate} req/s, cores (no mesh host {n0["host"]:.2f}, runs {nn}: app user {n0["app_user"]:.2f} sys {n0["app_system"]:.2f}, outside {n0["outside"]:.2f})')
        print('   config         host+   proxy(user  sys)   d_app(user  sys)   d_outside | proxy sys share | ms/req: proxy user, kernel | runs')
        for cfg in CFGS:
            try:
                x, n = split(cfg, rate)
            except Exception as e:
                print('  ', cfg, 'ERR', e); continue
            pu, ps = x['proxy_user'], x['proxy_system']
            du, ds = x['app_user'] - n0['app_user'], x['app_system'] - n0['app_system']
            do, dh = x['outside'] - n0['outside'], x['host'] - n0['host']
            kern = ps + ds + do
            print(f'   {cfg:14s} {dh:+.2f}   {pu + ps:.2f} ({pu:.2f} {ps:.2f})   {du + ds:+.2f} ({du:+.2f} {ds:+.2f})   {do:+.2f}     |'
                  f' {100 * ps / (pu + ps) if pu + ps else 0:4.0f}%          | {1000 * pu / x["rps"]:.2f}, {1000 * kern / x["rps"]:.2f} | {n}'
                  f'   kernel {kern:.2f}')
