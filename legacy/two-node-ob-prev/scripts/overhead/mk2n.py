#!/usr/bin/env python3
"""mk2n.py LAYOUT GROUP [STEP ...] > manifest.yaml      mk.py's manifest with the pods placed on two nodes (APP=ob)
   mk2n.py place LAYOUT < manifest > manifest           the same placement on a manifest of mk.py (either APP)
   mk2n.py table                                        which pod each layout puts on which node

APP=ob (default): Online Boutique, ./mk.py (OB_N_CAT, OB_N_CUR, OB_N_REC; the one-node set has 3, 2, 8: 26 pods).
APP=dsb: DeathStarBench hotelReservation, ../dsb/mk.py (HR_LAYOUT; the one-node set has 25 pods).
Same pods, Services and policy objects as the application's mk.py; only each pod's node changes. NODE_A (default
jet2) and NODE_B (default jet1) are the two measured nodes. Every pod's node is fixed with a nodeSelector: the
scheduler chooses nothing, so every configuration's fresh deployment has the same placement.

  one      every pod on NODE_A: the one-node baseline (DPUMesh/measurement/<app>), kept as the harness check
  split    the frontends on NODE_B, every other pod on NODE_A: every call a frontend makes crosses nodes, the
           calls between backends stay on NODE_A (ob: 6 + 20 pods)
  spread   every service's replicas evenly over both nodes: replica r of a service with more than one replica on
           NODE_A when r is odd, on NODE_B when even; a service with one pod on NODE_A when it is in SINGLE_A,
           else on NODE_B. The frontends round-robin over all replicas, so about half of their calls cross nodes

SINGLE_A keeps a single-pod service on the node of what only it talks to, and gives both nodes about the same
application CPU (per-pod CPU of the one-node sets at 4,000 req/s, no mesh):
  ob    cart with its Redis on NODE_A; checkout with payment, email and shipping, and ad, on NODE_B
        (6.99 and 6.84 cores; 12 and 14 pods with the 26-pod layout). Recommendation r calls catalog
        ((r - 1) mod OB_N_CAT) + 1: with 3 catalogs, recommendation 4, 5 and 6 call a catalog on the other node.
  dsb   rate with its MongoDB and memcached, user with its MongoDB, and profile's MongoDB and memcached on NODE_A;
        geo and recommendation with their MongoDB, and reservation's MongoDB and memcached, on NODE_B (6.39 and
        5.87 cores; 13 and 12 pods with the 25-pod layout). Search r calls the one geo and the one rate pod, and
        each profile and reservation replica its one MongoDB and memcached: one replica of each crosses nodes."""
import json, os, sys

HERE = os.path.dirname(os.path.abspath(__file__))
DSB = os.path.join(os.path.dirname(HERE), 'dsb')
APP = os.environ.get('APP', 'ob')
NODE_A = os.environ.get('NODE_A', 'jet2')
NODE_B = os.environ.get('NODE_B', 'jet1')
LAYOUTS = ('one', 'split', 'spread')
SINGLE_A = {'ob': ('cartservice', 'redis-cart'),
            'dsb': ('rate', 'mongodb-rate', 'memcached-rate', 'user', 'mongodb-user', 'mongodb-profile', 'memcached-profile'),
            'dsbp': ()}     # dsbp: ../dsb-choibar/mk.py places its Deployments itself (HR_NODES); no pod list here
assert APP in SINGLE_A, f'APP={APP} (ob or dsb)'
PODS = []


def app_mk():
    """the application's mk.py (both are modules named mk: the directory of APP's goes first)"""
    d = DSB if APP == 'dsb' else os.path.join(os.path.dirname(HERE), 'dsb-choibar') if APP == 'dsbp' else HERE
    if 'mk' not in sys.modules:
        sys.path.insert(0, d)
    import mk
    assert os.path.dirname(os.path.abspath(mk.__file__)) == d, f'mk is {mk.__file__}, not {d}/mk.py'
    return mk


def pod_names():
    if not PODS and APP != 'dsbp':
        PODS.extend(sorted(d['metadata']['name'] for d in app_mk().manifest('nosidecar') if d['kind'] == 'Pod'))
    return PODS


def kind_of(pod):
    """(service, replica number or None)"""
    k, _, r = pod.rpartition('-')
    return (k, int(r)) if k and r.isdigit() else (pod, None)


def node_of(pod, layout):
    if layout == 'one':
        return NODE_A
    if layout == 'split':
        return NODE_B if pod.startswith('frontend') else NODE_A
    if layout == 'spread':
        k, r = kind_of(pod)
        if r is not None and sum(1 for p in pod_names() if kind_of(p)[0] == k) > 1:
            return NODE_A if r % 2 else NODE_B
        return NODE_A if k in SINGLE_A[APP] else NODE_B
    raise SystemExit(f'unknown layout {layout} (one of {LAYOUTS})')


def place(docs, layout):
    for d in docs:
        if d['kind'] == 'Pod':
            d['spec']['nodeSelector'] = {'kubernetes.io/hostname': node_of(d['metadata']['name'], layout)}
    return docs


def place_text(text, layout):
    """a manifest as mk.py prints it (JSON documents between --- lines), placed"""
    docs = [json.loads(x) for x in text.split('\n---\n') if x.strip()]
    return '\n---\n'.join(json.dumps(d) for d in place(docs, layout))


if __name__ == '__main__':
    if sys.argv[1] == 'table':
        pods = pod_names()
        for layout in LAYOUTS:
            for node in (NODE_A, NODE_B):
                on = [p for p in pods if node_of(p, layout) == node]
                print(f'{layout:7s} {node:5s} {len(on):2d}  {" ".join(on)}')
        sys.exit(0)
    if sys.argv[1] == 'place':
        assert sys.argv[2] in LAYOUTS, sys.argv[2]
        print(place_text(sys.stdin.read(), sys.argv[2]))
        sys.exit(0)
    assert APP == 'ob', 'APP=dsb: ../dsb/mk.py GROUP | mk2n.py place LAYOUT (its deployment runs in phases, run_dsb.py)'
    mk = app_mk()
    layout, group, steps = sys.argv[1], sys.argv[2], sys.argv[3:]
    assert layout in LAYOUTS and group in mk.GROUPS, (layout, group)
    docs = mk.manifest(group)
    if steps:   # only the step objects: no pod among them
        pods = mk.backend_pods(docs)
        docs = [x for s in steps for x in mk.step_objects(s, pods)]
    else:
        docs = place(docs, layout)
    print('\n---\n'.join(json.dumps(d) for d in docs))
