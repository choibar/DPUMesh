from types import SimpleNamespace
def cpus_online(text):
 return sum(int(b or a)-int(a)+1 for a,sep,b in (x.partition('-') for x in text.split(',')))
def busy_cores(a,b):
 dt=b['t']-a['t'];host=cpus_online(b['online'])-(b['cpu'][3]+b['cpu'][4]-a['cpu'][3]-a['cpu'][4])/100/dt
 pods=sum(b['cg'][k].get('usage_usec',0)-a['cg'].get(k,{}).get('usage_usec',0) for k in b['cg'])/1e6/dt
 return host,host-pods
R=SimpleNamespace(busy_cores=busy_cores,cpus_online=cpus_online)
def node_summary(out, ctrs):
    """One node's cores between its two snapshots, in run.py measure()'s keys plus the two-node ones."""
    a, b = out['snaps']
    dt, hz = b['t'] - a['t'], out['hz']
    host, outside = R.busy_cores(a, b)

    def used(group, k):
        if k not in a.get(group, {}) or k not in b.get(group, {}):
            return 0.0      # a container that restarted during the window
        return (b[group][k].get('usage_usec', 0) - a[group][k].get('usage_usec', 0)) / 1e6 / dt
    app = side = other = 0.0
    by_kind, ctl, cp, top, others = {}, {}, {}, {}, {}
    for k, v in ctrs.items():
        if v['role'] == 'sidecar':
            c = used('cg', k)
            side += c
            by_kind[v['kind']] = by_kind.get(v['kind'], 0) + c
            ta = a['thr'].get(k, {})
            for tid, (comm, ticks) in b['thr'].get(k, {}).items():
                c = (ticks - ta[tid][1]) / hz / dt if tid in ta else 0
                if c > top.get(v['kind'], [0])[0]:
                    top[v['kind']] = [c, f"{v['pod']}/{comm}"]
        elif v['role'] in ('app', 'redis'):
            app += used('cg', k)
        elif v['role'] == 'meshctl':
            ctl[v['kind']] = ctl.get(v['kind'], 0) + used('meshctl', k)
        elif v['role'] == 'meshcp':
            cp[v['kind']] = cp.get(v['kind'], 0) + used('meshcp', k)
        elif v['role'] == 'other':
            c = used('other', k)
            other += c
            others[v['kind']] = others.get(v['kind'], 0) + c
    user = (b['user'].get('usage_usec', 0) - a['user'].get('usage_usec', 0)) / 1e6 / dt
    nic = rx = tx = None
    if a.get('nic') and b.get('nic'):
        nic = sum(b['nic'][k] - a['nic'][k] for k in ('rx_packets', 'tx_packets')) / dt
        rx, tx = ((b['nic'][k] - a['nic'][k]) * 8 / 1e6 / dt for k in ('rx_bytes', 'tx_bytes'))
    c6 = sum(b['cpuidle'][s][0] - a['cpuidle'].get(s, [0])[0] for s in b['cpuidle'] if s.startswith('C6'))
    k6 = k6_user = None
    if a.get('proc') and b.get('proc') and a['proc']['pid'] == b['proc']['pid']:
        k6 = (b['proc']['ticks'] - a['proc']['ticks']) / hz / dt
        k6_user = 'user.slice' in b['proc']['cgroup']
    return {'window_s': dt, 'host_busy': host, 'user_slice': user, 'host': host - user, 'outside': outside,
            'app_cores': app, 'sidecar_cores': side, 'proxy_cores_by_kind': by_kind, 'meshctl_cores': ctl,
            'meshcp_cores': cp, 'proxy_max_thread': top, 'nic_pkts_per_s': nic, 'nic_rx_mbps': rx, 'nic_tx_mbps': tx,
            'c6_entries': c6, 'other_pods_cores': other, 'other_pods': others,
            'k6_cores': k6, 'k6_in_user_slice': k6_user, 'online_cpus': R.cpus_online(b['online'])}
