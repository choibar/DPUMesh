#!/usr/bin/env python3
"""tables_cs2n.py RAW_DIR: the report's tables (DPUMesh/measurement/two_node/rpc/report/REPORT.md) from the raw CSVs, as
markdown; values rounded only here, for reading."""
import csv, sys

RAW = sys.argv[1]
MESHES = ['Linkerd', 'Istio sidecar', 'Istio ambient', 'Cilium']
CFG = {'Linkerd': ('L2-l7', 'L2all-all'), 'Istio sidecar': ('I2-l7', 'I2all-all'), 'Istio ambient': ('A2-l7', 'A2all-all'),
       'Cilium': ('C2-l7', 'C2all-all')}
SIZE = {'64': '64 B', '1024': '1 KiB', '16384': '16 KiB'}
rd = lambda f: list(csv.DictReader(open(f'{RAW}/{f}')))
f = lambda x, d=2: '' if x in ('', None) else f'{float(x):.{d}f}'
sg = lambda x, d=2: '' if x in ('', None) else f'{float(x):+.{d}f}'


def table_a():
    rows = rd('host_policy_all_r5000.csv')
    print('\n**Fig. A의 값** (5,000 calls/s, no mesh보다 더한 host CPU, core; 괄호는 jet1 / jet2)\n')
    print('| 크기 | no mesh host | ' + ' | '.join(f'{m} L7 | {m} 정책 모두' for m in MESHES) + ' |')
    print('|---' * (2 + 2 * len(MESHES)) + '|')
    for s in ('64', '1024', '16384'):
        rs = {r['mesh']: r for r in rows if r['size_bytes'] == s}
        if not rs:
            continue
        n0 = float(next(iter(rs.values()))['no_mesh_host_both'])
        cells = []
        for m in MESHES:
            r = rs.get(m)
            for k in ('l7', 'all'):
                if not r or r[f'{k}_host_both'] == '':
                    cells.append('-')
                    continue
                tot = float(r[f'{k}_host_both']) - n0
                cells.append(f"{tot:+.2f} ({100 * tot / n0:+.0f}%; {sg(r[f'{k}_added_jet1'])} / {sg(r[f'{k}_added_jet2'])})")
        print(f'| {SIZE[s]} | {n0:.2f} | ' + ' | '.join(cells) + ' |')


def table_e():
    rows = rd('host_added_by_node_r5000.csv')
    print('\n**Fig. E의 값** (5,000 calls/s, L7 경로가 더한 core: 앱 / proxy / 노드 agent·control plane / 그 밖 = 합)\n')
    print('| 크기 | 서버 | ' + ' | '.join(MESHES) + ' |')
    print('|---|---|' + '---|' * len(MESHES))
    for s in ('64', '1024', '16384'):
        for n in ('jet1', 'jet2'):
            rs = {r['mesh']: r for r in rows if r['size_bytes'] == s and r['node'] == n}
            if not rs:
                continue
            cells = [(f"{sg(r['added_app'])} / {sg(r['added_proxy'])} / {sg(r['added_agents_control_plane'])} / {sg(r['added_rest'])} = "
                      f"**{sg(r['added_host'])}**") if (r := rs.get(m)) else '-' for m in MESHES]
            print(f'| {SIZE[s]} | {n} | ' + ' | '.join(cells) + ' |')


def table_l():
    rows = rd('load_curve.csv')
    print('\n**Fig. L의 값** (no mesh보다 더한 host CPU, core, 두 서버 합; L7 / 정책 모두)\n')
    rates = ['1000', '2500', '5000', '10000']
    print('| 크기 | mesh | ' + ' | '.join(f'{int(r):,}' for r in rates) + ' |')
    print('|---|---|' + '---|' * len(rates))
    by = {(r['config'], r['size_bytes'], r['rate_cps']): r for r in rows}
    for s in ('64', '1024', '16384'):
        n0 = [by.get(('N0-nosidecar', s, r)) for r in rates]
        if not any(n0):
            continue
        print(f'| {SIZE[s]} | no mesh host | ' + ' | '.join(f(x['host_both']) if x else '-' for x in n0) + ' |')
        for m in MESHES:
            cells = []
            for r in rates:
                a, b = by.get((CFG[m][0], s, r)), by.get((CFG[m][1], s, r))
                cells.append(f"{sg(a['added_both']) if a and a['added_both'] else '-'} / {sg(b['added_both']) if b and b['added_both'] else '-'}")
            print(f'| {SIZE[s]} | {m} | ' + ' | '.join(cells) + ' |')


def table_one():
    rows = rd('load_curve.csv')
    print('\n**호출 하나씩** (client pod 하나, 연결 하나; calls/s, p50 ms, 호출당 host CPU µs)\n')
    print('| 크기 | no mesh | ' + ' | '.join(f'{m} L7 | {m} 정책 모두' for m in MESHES) + ' |')
    print('|---' * (2 + 2 * len(MESHES)) + '|')
    by = {(r['config'], r['size_bytes']): r for r in rows if r['rate_cps'] == 'one'}
    for s in ('64', '1024', '16384'):
        cfgs = ['N0-nosidecar'] + [c for m in MESHES for c in CFG[m]]
        cells = []
        for c in cfgs:
            r = by.get((c, s))
            cells.append(f"{float(r['achieved_cps']):,.0f}, {f(r['p50_ms'], 3)}, {f(r['host_us_per_call'], 0)}" if r else '-')
        print(f'| {SIZE[s]} | ' + ' | '.join(cells) + ' |')


def table_lat():
    rows = rd('load_curve.csv')
    print('\n**지연** (5,000 calls/s, p50 / p99 ms)\n')
    print('| 크기 | no mesh | ' + ' | '.join(f'{m} L7 | {m} 정책 모두' for m in MESHES) + ' |')
    print('|---' * (2 + 2 * len(MESHES)) + '|')
    by = {(r['config'], r['size_bytes']): r for r in rows if r['rate_cps'] == '5000'}
    for s in ('64', '1024', '16384'):
        cfgs = ['N0-nosidecar'] + [c for m in MESHES for c in CFG[m]]
        print(f'| {SIZE[s]} | ' + ' | '.join(f"{f(by[(c, s)]['p50_ms'], 3)} / {f(by[(c, s)]['p99_ms'], 3)}" if (c, s) in by else '-'
                                              for c in cfgs) + ' |')


if __name__ == '__main__':
    table_a()
    table_e()
    table_l()
    table_one()
    table_lat()
