#!/usr/bin/env python3
"""cap_cs2n.py DIR...: one line per point of run_cs2n.py results under DIR (summary.json): the rate held, latency,
errors, each node's host CPU, the proxies' CPU per kind and node, and the busiest proxy and application threads with
where they ran (what phase 0b and 0c decide on: every thread below 0.8 core, ActualQPS >= 99%)."""
import glob, json, os, sys


def main():
    for root in sys.argv[1:]:
        for f in sorted(glob.glob(f'{root}/**/summary.json', recursive=True)):
            if '.busy' in f:
                continue
            s = json.load(open(f))
            nodes = s['nodes']
            pt = max(((v[0], v[1], n) for n in nodes for v in nodes[n]['proxy_max_thread'].values()), default=(0, '-', '-'))
            at = max(((nodes[n]['app_thread_max'][0], nodes[n]['app_thread_max'][1], n) for n in nodes
                      if nodes[n].get('app_thread_max') and nodes[n]['app_thread_max'][1]), default=(0, '-', '-'))
            kinds = ' '.join(f'{k} {v:.2f}' for k, v in sorted(s['proxy_cores_by_kind_node'].items()))
            rr = f"{100 * s['rps_ratio']:.1f}%" if s.get('rps_ratio') else '-'
            print(f"{os.path.relpath(os.path.dirname(f), root):42s} {s['rps']:7.0f}/s {rr:>6s} p50 {s['p50_ms'] or 0:6.3f} "
                  f"p99 {s['p99_ms'] or 0:7.3f} err {s['errors']} | " +
                  ' '.join(f"{n} {nodes[n]['host']:.2f}" for n in sorted(nodes)) + f" sum {s['host']:.2f} | {kinds} | "
                  f"proxy thr {pt[0]:.2f} {pt[1]}@{pt[2]} | app thr {at[0]:.2f} {at[1]}@{at[2]} | "
                  f"busy {max(nodes[n]['user_slice'] + nodes[n].get('other_pods_cores', 0) for n in nodes):.2f}")


if __name__ == '__main__':
    main()
