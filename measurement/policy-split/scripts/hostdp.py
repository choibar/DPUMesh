"""hostdp.py: a point's host CPU without the management processes (measurement/C_on and C_off, from 2026-11-10).

host (/proc/stat busy cores minus the login sessions) = app containers + proxies + kernel work charged to no cgroup
                                                        + management
  management = system.slice (containerd and its shims, kubelet, other services)
             + the pods that are neither app nor proxy (Kubernetes control plane, coredns, kube-proxy, flannel,
               mesh agents such as cilium-agent and istio-cni)
  host_dp    = host - management: what the figures and tables call host CPU
  logwork    = containerd + mesh agents: the management processes that also handle per-request logs and events
               (container stdout -> containerd and its shims; Envoy access log and Hubble events -> cilium-agent).
               A policy row shows its change against the mesh's base separately ('log handling').
  kernel_nocg = host_dp - app - proxies: kernel work charged to no cgroup (network softirq on idle CPUs, ksoftirqd)
"""


def split(snap, summary):
    """snap.json and summary.json of one point -> cores: host_all, mgmt, host_dp, logwork, kernel_nocg, user_slice"""
    a, b = snap['a'], snap['b']
    dt = b['t'] - a['t']
    g = lambda k: (b[k]['usage_usec'] - a[k]['usage_usec']) / 1e6 / dt
    user = g('user')
    # a container that restarted during the window has no usage in one snapshot (overload points only): skipped,
    # so its CPU lands in management for that point
    measured = sum(b['cg'][k]['usage_usec'] - a['cg'][k]['usage_usec'] for k in a['cg']
                   if k in b['cg'] and 'usage_usec' in a['cg'][k] and 'usage_usec' in b['cg'][k]) / 1e6 / dt
    other_pods = g('kubepods') - measured
    mgmt = g('system') + other_pods
    host = summary['host_busy'] - user
    outside = summary['outside'] - user
    agents = sum(summary.get('meshctl_cores', {}).values())
    return {'host_all': host, 'mgmt': mgmt, 'host_dp': host - mgmt, 'logwork': g('containerd') + agents,
            'kernel_nocg': outside - mgmt, 'user_slice': user}
