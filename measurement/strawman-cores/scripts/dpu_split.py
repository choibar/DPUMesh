#!/usr/bin/env python3
"""dpu_split.py OUT_CSV POINT_DIR... : where the DPU's CPU goes (user goal 2026-11-20 item 5), from a point's DPU perf
(run_dpucp.py / run_dsb_dpu.py DPU_PERF=1: perf record -a -F 999 over 4.5 s, leaf samples; dpu_perf.txt.gz) and the DPU's
/proc/stat over the point's CPU window (summary dpu_cpu / dpu.json). Every sample is 1/999 s of one CPU, so
cores = samples / 999 / window. Categories (the host figure's where they apply):
  kernel   networking (TCP/IP, NIC driver, netfilter, softirq), scheduling + wakeups, syscalls + epoll, memory + copies,
           other kernel - of the proxy threads and of interrupts/softirqs taken while a CPU idled
  proxy    L7 protocol parsing (h2, hyper, http), policy enforcement (Linkerd's routing, balancing, retries, authz, rate limit),
           telemetry (metrics, I/O sensors, tracing exporters), mTLS (rustls, aws-lc, ring), DMA transport (DPUMesh's C datapath and DOCA libraries), proxy runtime
           (tokio, the Linkerd stack, allocator, memcpy, libc), unknown (no symbols: the released Linkerd binary is stripped)
  other    other processes (kubelet, OVS, sshd, the samplers)
The leaf symbol decides (no call graphs on the DPU), with overhead/classify.py's Linkerd rules for proxy frames.
Cores come from /proc/stat, not from perf: the DPU samples with cpu-clock (no hardware PMU), which also lands on the idle
task's exits and on perf's own work, so perf alone over-counts busy time (L2-l7 250 req/s: CPUs 0-3 perf 2.7, stat 2.3).
Each category = (its share of the non-idle samples on the mesh's CPUs 0..DPU_NCPU-1) x (those CPUs' /proc/stat busy cores over
the point's CPU window, dpu.json); the other CPUs (kubelet, OVS, ...) are one value, other_cpus.
Writes one row per point (cores per category, the raw perf shares, the windows)."""
import collections, csv, gzip, json, os, re, sys

sys.path.insert(0, '/home/jukebox/microservices-demo/mesh-bench/overhead')
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))     # the copy of overhead/classify.py next to this file wins
import classify as C  # noqa: E402

LINE = re.compile(r'^\s*(?P<comm>.+?)\s+(?P<pid>-?\d+)/(?P<tid>-?\d+)\s+\[(?P<cpu>\d+)\]\s+(?P<time>[\d.]+):\s+(?P<period>\d+)\s+'
                  r'(?P<ip>[0-9a-f]+)\s+(?P<sym>.*?)\s+\((?P<dso>[^()]*)\)\s*$')
KGROUPS = [
    ('k_net', ('tcp', 'ip_', 'ipv4', 'inet', 'skb', 'sock', 'napi', 'netif', 'net_rx', 'net_tx', 'softirq', 'nf_', 'conntrack',
               'iptable', 'ipt_', 'mlx5', 'gro', 'rps', 'neigh', 'qdisc', 'xmit', 'csum', 'dev_queue', 'backlog', 'page_pool',
               'eth_', 'udp', 'fib', 'dst_', 'rt_', 'tso', 'raw_v4', 'loopback', 'veth')),
    ('k_sched', ('sched', 'futex', 'wake', 'switch', 'enqueue', 'dequeue', 'pick_next', 'update_curr', 'ttwu', 'select_task',
                 'task_tick', 'hrtimer', 'tick_', 'psi_', 'cpuacct', 'account', 'vtime', 'load_avg', 'idle_cpu', 'nohz', 'ipi',
                 'irqrestore', 'unlock_irq', 'local_irq')),
    ('k_syscall', ('sys_', 'el0', 'syscall', 'ep_', 'epoll', 'fget', 'fdget', 'vfs_', 'writev', 'readv', 'rw_verify', 'ret_to_user',
                   'fpsimd', 'aa_', 'apparmor', 'security_')),
    ('k_mem', ('kmem', 'kmalloc', 'kfree', 'slab', 'memcg', 'page', 'memset', 'memcpy', 'copy', 'alloc', 'free')),
]
TRANSPORT = re.compile(r'^(dmesh|doca_|_doca|priv_doca|mlx5dv|mlx5_|ibv_|dpa_|comch|shim_|ring_|dmesh_doca)|doca', re.I)
COLS = ['k_net', 'k_sched', 'k_syscall', 'k_mem', 'k_other', 'p_parsing', 'p_policy', 'p_telemetry', 'p_mtls', 'p_transport', 'p_runtime',
        'p_unknown', 'other_procs']


def kgroup(sym):
    s = sym.lower()
    for name, keys in KGROUPS:
        if any(k in s for k in keys):
            return name
    return 'k_other'


# Linkerd as is over DMA (linkerd2-proxy.dmaasis, 2026-11-22): built as Linkerd builds releases (fat LTO), its DMA driver loop
# (dmesh_doca::driver::Driver::run, spawned in main) is inlined into main's closure: that function calls dmesh_doca_ctrl_arm /
# _drain, dmesh_doca_data_drain_only, dmesh_doca_conn_update_dpu_rx_consumed_pos, Driver::advance (objdump), so it is DMA transport.
# (DPUMesh's own binary, thin LTO, keeps the driver as dmesh_doca::driver functions.)
DMAASIS_DRIVER = 'linkerd2_proxy::main::_$u7b$$u7b$closure$u7d$$u7d$::_$u7b$$u7b$closure$u7d$$u7d$'


def ugroup(sym, dso):
    if dso.endswith('linkerd2-proxy.dmaasis') and sym.startswith(DMAASIS_DRIVER):
        return 'p_transport'
    if sym in ('[unknown]', '') or sym.startswith('0x'):
        return 'p_transport' if 'doca' in dso or 'mlx5' in dso or 'ibverbs' in dso else 'p_unknown'
    if 'doca' in dso or 'libmlx5' in dso or 'ibverbs' in dso or TRANSPORT.search(sym):
        return 'p_transport'
    h = C.strip(sym)
    for name, pat in C.OVERRIDE:
        if re.match(pat, h):
            return 'p_telemetry'
    if re.match(C.TRACING, h):
        return 'p_runtime'
    for name, pat in C.LINKERD:
        if re.match(pat, h):
            return {'mtls': 'p_mtls', 'telemetry': 'p_telemetry', 'l7_policy': 'p_policy', 'l7_parsing': 'p_parsing'}.get(name, 'p_runtime')
    return 'p_runtime'      # allocator, memcpy, libc, std/core and anything unnamed: the proxy's plumbing


def is_proxy(comm):
    return comm.startswith(('dmesh-', 'proxy', 'linkerd2-proxy', 'admin', 'tokio-runtime', 'identity', 'main'))


NCPU = int(os.environ.get('DPU_NCPU', '4'))

# L5D_DBG=<linkerd2-proxy.dbg>: the released Linkerd proxy (edge-26.8.4 = proxy v2.366.0, arm64) is stripped, so perf prints
# its frames as [unknown]. Linkerd's release package carries the same build's debug file (linkerd2-proxy.dbg, build id
# 954b5197..., the binary byte-identical to the one measured). With the mmap events in the perf text (perf script
# --show-mmap-events), an address of that binary is its file offset (ip - map start + map offset) = its address in the
# file (the text segment starts at offset 0, address 0), looked up in the debug file's symbol table.
L5D_DBG = os.environ.get('L5D_DBG')
STOCK_PATHS = re.compile(r'(linkerd2-proxy\.edge-26\.8\.4|/tmp/l5dpods/linkerd2-proxy)$')
MMAP = re.compile(r'PERF_RECORD_MMAP2? (\d+)/\d+: \[0x([0-9a-f]+)\(0x([0-9a-f]+)\) @ (0x[0-9a-f]+|\d+)[^\]]*\]: (\S+) (\S+)\s*$')
_SYMS = None


def stock_syms():
    global _SYMS
    if _SYMS is None:
        from elftools.elf.elffile import ELFFile
        import bisect  # noqa: F401
        f = ELFFile(open(L5D_DBG, 'rb'))
        fs = sorted((x['st_value'], x['st_size'], x.name) for x in f.get_section_by_name('.symtab').iter_symbols()
                    if x['st_info']['type'] == 'STT_FUNC' and x['st_size'] > 0)
        # demangled as perf prints a symbolized binary's frames (c++filt; the Rust hash suffix dropped), so the
        # classify.py rules see "<A as B>::f" and not the mangled form
        import subprocess
        dm = subprocess.run(['c++filt'], input='\n'.join(n for _, _, n in fs), capture_output=True, text=True).stdout.split('\n')
        fs = [(a, z, re.sub(r'::h[0-9a-f]{16}$', '', dm[i]) if i < len(dm) and dm[i] else n) for i, (a, z, n) in enumerate(fs)]
        _SYMS = ([a for a, _, _ in fs], fs)
    return _SYMS


def stock_lookup(off):
    import bisect
    starts, fs = stock_syms()
    i = bisect.bisect_right(starts, off) - 1
    if i >= 0 and off < fs[i][0] + fs[i][1]:
        return fs[i][2]
    return None


def stock_maps(path):
    """pid -> [(start, end, pgoff)] of the stock proxy binary's executable mappings"""
    maps = collections.defaultdict(list)
    for l in gzip.open(path, 'rt', errors='replace'):
        if 'PERF_RECORD_MMAP' not in l:
            continue
        m = MMAP.search(l)
        if m and 'x' in m.group(5) and STOCK_PATHS.search(m.group(6)):
            st, ln = int(m.group(2), 16), int(m.group(3), 16)
            maps[int(m.group(1))].append((st, st + ln, int(m.group(4), 0)))
    return maps


def stat_busy(d):
    """/proc/stat busy cores over the point's CPU window: (CPUs 0..NCPU-1, the other CPUs)"""
    if not os.path.exists(f'{d}/dpu.json'):       # run_dsb_dpu.py keeps the per-CPU busy shares in summary.json
        cpu = json.load(open(f'{d}/summary.json')).get('dpu_cpu') or []
        return sum(cpu[:NCPU]), sum(cpu[NCPU:])
    j = json.load(open(f'{d}/dpu.json'))
    a, b = j['a']['cpu'], j['b']['cpu']
    share = lambda k: (b[k][0] - a[k][0]) / (b[k][1] - a[k][1]) if b[k][1] > a[k][1] else 0
    cpus = [k for k in a if k != 'all']
    return (sum(share(k) for k in cpus if int(k) < NCPU), sum(share(k) for k in cpus if int(k) >= NCPU))


def split(d):
    c = collections.Counter()
    maps = stock_maps(f'{d}/dpu_perf.txt.gz') if L5D_DBG else {}
    named = collections.Counter()
    t0 = t1 = None
    per_cpu = collections.Counter()
    for l in gzip.open(f'{d}/dpu_perf.txt.gz', 'rt', errors='replace'):
        m = LINE.match(l)
        if not m:
            continue
        if int(m['cpu']) >= NCPU:          # the other CPUs: /proc/stat only
            continue
        t = float(m['time'])
        t0 = t if t0 is None else min(t0, t)
        t1 = t if t1 is None else max(t1, t)
        comm, sym, dso = m['comm'], m['sym'], m['dso']
        kernel = 'kernel' in dso or dso.startswith('[k')
        if comm.startswith('swapper'):
            low = sym.lower()
            if any(low.startswith(p) for p in ('cpu_do_idle', 'do_idle', 'arch_cpu_idle', 'default_idle', 'cpuidle', 'psci')):
                c['idle'] += 1
                continue
            g = kgroup(sym)
        elif is_proxy(comm):
            if not kernel and sym == '[unknown]' and maps and STOCK_PATHS.search(dso):
                ip, pid = int(m['ip'], 16), int(m['pid'])
                for st, en, pg in maps.get(pid, ()):
                    if st <= ip < en:
                        nm = stock_lookup(ip - st + pg)
                        if nm:
                            sym = nm
                            named['named'] += 1
                        break
                named['stock_unknown'] += 1
            g = kgroup(sym) if kernel else ugroup(sym, dso)
        else:
            g = 'other_procs'
        c[g] += 1
        per_cpu[int(m['cpu'])] += 1
    w = (t1 - t0) if t0 is not None else 0
    c['_named'], c['_stock'] = named['named'], named['stock_unknown']
    return c, w, per_cpu


def main():
    out, dirs = sys.argv[1], sys.argv[2:]
    rows = []
    for d in dirs:
        if not os.path.exists(f'{d}/dpu_perf.txt.gz'):
            continue
        c, w, per_cpu = split(d)
        if not w:
            continue
        s = json.load(open(f'{d}/summary.json'))
        mesh, others = stat_busy(d)
        nm, sk = c.pop('_named', 0), c.pop('_stock', 0)
        nb = sum(v for k, v in c.items() if k != 'idle')
        r = {'dir': d, 'app': 'dsb' if '/dsb' in d else 'ob', 'cfg': s.get('cfg') or os.path.basename(os.path.dirname(os.path.dirname(d))),
             'rate': s.get('rate') or os.path.basename(d)[1:], 'achieved_rps': s.get('rps'), 'p50_ms': s.get('p50_ms'),
             'stat_mesh_cpus': mesh, 'other_cpus': others, 'stat_busy_cores': s.get('dpu_busy'),
             'perf_window_s': w, 'perf_mesh_cpus_busy': nb / 999 / w, 'perf_samples_busy': nb,
             'stock_frames_named': f'{nm}/{sk}' if sk else ''}
        r.update({k: mesh * c.get(k, 0) / nb if nb else 0 for k in COLS})
        r.update({f'share_{k}': c.get(k, 0) / nb if nb else 0 for k in COLS})
        r['busy_cpus_ge_0.05'] = ' '.join(f'{k}:{v / 999 / w:.2f}' for k, v in sorted(per_cpu.items()) if v / 999 / w >= 0.05)
        rows.append(r)
        print(f"{r['cfg']:<8} r{r['rate']}: CPUs 0-{NCPU - 1} stat {mesh:.2f} (perf {r['perf_mesh_cpus_busy']:.2f}), other CPUs {others:.2f} | " +
              ' '.join(f'{k} {r[k]:.2f}' for k in COLS))
    if rows:
        with open(out, 'w', newline='') as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)


if __name__ == '__main__':
    main()
