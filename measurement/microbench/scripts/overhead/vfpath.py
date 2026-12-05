"""vfpath.py: the strawman's dedicated-VF path and Linkerd as is per pod (user goal 2026-11-20, items 2 and 3), shared by
run_rpc1.py (microbench), run_dpucp.py (Online Boutique) and ../dsb-choibar/run_dsb_dpu.py (hotelReservation).

STRAWMAN_VF=1: every meshed pod of a TCP strawman configuration gets its own SR-IOV VF of jet2's BlueField PF1 instead of
jet2's kernel forwarding (veth, cni0, netfilter, policy routing, PF1). The pod's connections to the backend ClusterIPs leave
through that VF into the NIC's switch, where hardware rules on the DPU join it to the DPU proxy's SF:
  ../dpumesh/dpu-jet2-strawman/host-vf.sh   (jet2) create the VFs, move one into each pod's network namespace, routes
  <DPU dir>/net.sh vf add                   (DPU)  the VF <-> SF switch rules, the pod's /32 route and neighbour
Each pod carries an init container (INIT) that waits for its VF's ready mark, so the app opens no connection before its
routes and the DPU's rules exist. jet2's capture rules (host-net.sh) stay as a trap: a connection that does not take the VF
would show up there, and the evidence requires 0 such connections.

STRAWMAN_PERPOD=1 (with the stock binary's DPU dir, ob-bench-l5dnode): Linkerd as is per pod: one unmodified proxy per meshed
pod on the DPU (<DPU dir>/pods.sh), identities from pod-identity.sh; the pods are labelled as meshed and keep no
skip-inbound-ports, so discovery gives the proxies each other's identities (mTLS between them, Linkerd's default)."""
import json, os, subprocess, time

import run as R
import run_dpumesh as D
from vfinit import INIT, add_init, add_proxy_stub  # noqa: F401 (the harnesses call V.add_init / V.add_proxy_stub)

HERE = R.HERE      # the harness folder (overhead/), also when a chain runs a copy of this file from its results folder
HOST_VF = os.path.join(HERE, '..', 'dpumesh', 'dpu-jet2-strawman', 'host-vf.sh')
POD_ID = os.path.join(HERE, '..', 'dpumesh', 'dpu-jet2-l5dnode', 'pod-identity.sh')
VF = os.environ.get('STRAWMAN_VF') == '1'
PERPOD = os.environ.get('STRAWMAN_PERPOD') == '1'
# per-pod proxies: runtime workers each (a sidecar's 1) and the DPU CPUs they may use
PERPOD_CORES = os.environ.get('STRAWMAN_PERPOD_CORES', '1')
PERPOD_CPUS = os.environ.get('STRAWMAN_PERPOD_CPUS', '0-15')
NETNS = 'strawman'
STATE = {'vfs': [], 'pods': [], 'perpod': False, 'ob': None, 'port': None, 'sa': {}}


def sh_root(*args):
    return R.sh([R.SUDO, *args])


def wait_sandboxes(ns, pods, timeout=300):
    """every named pod has its IP (its sandbox and network namespace exist; its init container waits)"""
    t0 = time.time()
    while True:
        items = json.loads(R.kubectl('-n', ns, 'get', 'pods', '-o', 'json'))['items']
        ips = {p['metadata']['name']: p['status'].get('podIP') for p in items}
        if all(ips.get(p) for p in pods):
            STATE['sa'] = {p['metadata']['name']: p['spec'].get('serviceAccountName') or 'default' for p in items}
            return ips
        if time.time() - t0 > timeout:
            raise RuntimeError(f'pods without an IP after {timeout} s: {[p for p in pods if not ips.get(p)]}')
        time.sleep(1)


def setup(ns, pods, svcs_file, ob, port, cp_env='', svc_net='', tag='', log_dir=None):
    """VFs for the pods (sorted names), the DPU's rules, (STRAWMAN_PERPOD) a stock proxy per pod; then the pods' ready marks.
    Returns rows (pod, ip, vf netdev, vf mac, vfnum)."""
    pods = sorted(pods)
    wait_sandboxes(ns, pods)
    out = sh_root('bash', HOST_VF, 'create', str(len(pods)))
    vfs = [l.split() for l in out.splitlines() if len(l.split()) == 3]
    if len(vfs) < len(pods):
        raise RuntimeError(f'{len(vfs)} VFs for {len(pods)} pods: {out[-300:]}')
    sfmac = D.dpu_sudo(f'ip netns exec {NETNS} cat /sys/class/net/{port}/address').strip().splitlines()[-1]
    STATE.update(vfs=vfs, pods=pods, ob=ob, port=port, perpod=PERPOD)
    rows = []
    for pod, (idx, nd, _) in zip(pods, vfs):
        a = sh_root('env', f'SF_MAC={sfmac}', 'bash', HOST_VF, 'attach', ns, pod, nd, svcs_file).split()
        pip, mac = a[0], a[1]
        r = D.dpu_sudo(f'env PORT={port} bash {ob}/net.sh vf add {pip} {mac} {idx}')
        rows.append({'pod': pod, 'ip': pip, 'vf': nd, 'mac': mac, 'vfnum': int(idx), 'routes': int(a[3]), 'dpu': r.strip()[-120:]})
    R.log(f'  vf path: {len(rows)} pods on their own VF (SF {port} {sfmac}): ' +
          ' '.join(f"{r['pod']}={r['vf']}/{r['ip']}" for r in rows)[:600])
    started = ''
    if PERPOD:
        pf = f'{log_dir}/pods.txt' if log_dir else '/tmp/vfpath-pods.txt'
        lines = ''.join(f"{r['pod']} {r['ip']} {ns} {STATE['sa'].get(r['pod'], 'default')} {i}\n" for i, r in enumerate(rows))
        open(pf, 'w').write(lines)
        R.log('  per-pod identities:', R.sh(['bash', POD_ID, pf]).strip().splitlines()[-1])
        subprocess.run(['ssh', '-o', 'BatchMode=yes', D.DPU, f'mkdir -p {ob}/run && cat > {ob}/run/pods.txt'],
                       input=lines, text=True, check=True)
        env = f'{cp_env} CORES={PERPOD_CORES} PROXY_CPUS={PERPOD_CPUS} PORT={port}' + (f" SVC_NET='{svc_net}'" if svc_net else '')
        started = D.dpu(f'cd {ob} && {env} ./pods.sh start {ob}/run/pods.txt {tag}', sudo_pw=True)
        R.log('  per-pod proxies:', started.strip().splitlines()[-1] if started.strip() else '(no output)')
        if f'{len(rows)} of {len(rows)} ready' not in started:
            raise RuntimeError(f'per-pod proxies not all ready: {started[-300:]}')
    for r in rows:
        sh_root('bash', HOST_VF, 'ready', ns, r['pod'], r['vf'])
    return rows, started


def counters(ns):
    """per pod and interface: tx/rx packets on the VF and on eth0 (host-vf.sh counters); DPU rule counters (net.sh status)"""
    host = sh_root('bash', HOST_VF, 'counters', ns)
    per = {}
    for l in host.splitlines():
        f = l.split()
        if len(f) >= 6:
            per.setdefault(f[0], {})[f[1]] = {'tx_pkts': int(f[2]), 'rx_pkts': int(f[3]), 'tx_bytes': int(f[4]), 'rx_bytes': int(f[5]),
                                             'alias': f[6].rstrip('\\') if len(f) > 6 else ''}   # `ip -o` ends fields with a backslash
    vf_tx = sum(i['tx_pkts'] for p in per.values() for n, i in p.items() if i['alias'] == 'dmesh-ready')
    vf_rx = sum(i['rx_pkts'] for p in per.values() for n, i in p.items() if i['alias'] == 'dmesh-ready')
    return {'pods_with_vf': sum(1 for p in per.values() if any(i['alias'] == 'dmesh-ready' for i in p.values())),
            'vf_tx_pkts': vf_tx, 'vf_rx_pkts': vf_rx, 'per_pod': per}


def perpod_status():
    if not STATE['perpod']:
        return ''
    return D.dpu(f"cd {STATE['ob']} && CP_ID_ADDR=- CP_DST_ADDR=- CP_POL_ADDR=- ./pods.sh status", sudo_pw=True, check=False)


def perpod_metrics(pat):
    """every per-pod proxy's admin metrics matching pat, concatenated (read from jet2 over the PF1 network)"""
    out = []
    for i in range(len(STATE['pods'])):
        out.append(R.sh(f"curl -s -m 5 http://10.201.0.2:{45000 + i}/metrics | grep -E '{pat}'", check=False))
    return '\n'.join(x for x in out if x)


def fetch_logs(tag, dest):
    """the per-pod proxies' logs (proxy-<tag>-<pod>.log) into dest"""
    if STATE['perpod'] and STATE['ob']:
        subprocess.run(['bash', '-c', f"scp -q '{D.DPU}:{STATE['ob'].removeprefix('~/')}/run/proxy-{tag}-*.log' '{dest}/'"], check=False)


def teardown():
    """per-pod proxies stopped, the DPU's VF rules flushed; the VFs removed once the pods' namespaces are gone (call after
    the application namespace is deleted)"""
    ob, port = STATE['ob'], STATE['port']
    msgs = []
    if ob:
        if STATE['perpod']:
            msgs.append(D.dpu(f'cd {ob} && CP_ID_ADDR=- CP_DST_ADDR=- CP_POL_ADDR=- ./pods.sh stop', sudo_pw=True, check=False).strip())
        msgs.append(D.dpu_sudo(f'env PORT={port} bash {ob}/net.sh vf flush', check=False).strip())
    if STATE['vfs']:
        msgs.append(R.sh([R.SUDO, 'bash', HOST_VF, 'remove'], check=False).strip())
    STATE.update(vfs=[], pods=[], perpod=False, ob=None, port=None)
    return ' | '.join(m for m in msgs if m)
