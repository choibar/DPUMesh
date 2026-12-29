#!/usr/bin/env python3
"""run_rpc1_nodpa.py RESULTS_DIR CFG (nodpa-20261206): run_rpc1_ns.py unchanged (D3-l7 in the TCP strawman's network
namespace, the certificate check at the namespace's control plane address), with the pods' DPUMesh environment extended
by RPC1_POD_ENV ('K=V K=V'; design B sets DPUMESH_HOST_FWD=1, so the pods' library copies its posts to the DPU itself).
Everything on the DPU comes in DPU_PROXY_ENV as before (DMESH_ARM_DMA, DMESH_HOST_FWD, DMESH_BUSY_POLL, W).
DPU_INST=1 adds the instruction count of the DPU worker core after each point (below)."""
import os, re

import run_cap as C

m = re.search(r'CP_ID_ADDR=(\S+)', os.environ.get('DPU_PROXY_ENV', ''))
if m:
    _metrics = C.metrics
    C.metrics = lambda pat: _metrics(pat.replace('addr="127.0.0.1:28080"', f'addr="{m.group(1)}"'))

import run_rpc1 as Q      # noqa: E402 (uses the patched run_cap)

EXTRA = dict(kv.split('=', 1) for kv in os.environ.get('RPC1_POD_ENV', '').split())
if EXTRA:
    _app_env = Q.app_env

    def app_env(kind, server):
        e = _app_env(kind, server)
        if kind == 'l5d':
            e.update(EXTRA)
        return e
    Q.app_env = app_env

# DPU_INST=1 (the instruction pass): the DPU core's work at a load, where its busy share is already full (REPORT 4.1 of
# measurement/microbench). As run_rpc1's DPU_PERF, after each measured point a second client runs at the same rate
# (RPC1_WARM s + 8 s); inside its load, perf stat counts (no sampling) the retired instructions and cycles of each worker CPU
# (RPC1_INST_CPUS, default the worker CPU) for 5 s starting 1.5 s after its warm-up. The measured window is untouched.
# <point>/dpu_inst.json: the counts, the counting window and the second client's result.
if os.environ.get('DPU_INST') == '1':
    import json, threading, time
    INST_CPUS = os.environ.get('RPC1_INST_CPUS', Q.WORKER_CPU)
    INST_S = 5.0

    def dpu_inst(kind, rate, d):
        out = {}
        th = threading.Thread(target=lambda: out.update(r=Q.client(kind, rate, Q.WARM, 8)), daemon=True)
        t0 = time.time()
        th.start()
        time.sleep(max(0, t0 + Q.WARM + 1.5 - time.time()))
        txt = Q.D.dpu_sudo(f'perf stat -x, -A -C {INST_CPUS} -e instructions,cycles -- sleep {INST_S} 2>&1', check=False)
        th.join(timeout=Q.WARM + 8 + 300)
        counts = {}
        for line in txt.splitlines():
            f = line.split(',')
            if len(f) > 3 and f[0].startswith('CPU') and f[1].isdigit():
                counts.setdefault(f[0][3:], {})[f[3].split(':')[0]] = int(f[1])
        res = (out.get('r') or (None,))[0] or {}
        json.dump({'rate': rate, 'warm_s': Q.WARM, 'dur_s': 8, 'count_start_after_s': Q.WARM + 1.5, 'count_s': INST_S,
                   'cpus': counts, 'perf_stat': txt[-2000:], 'rps': res.get('rps'), 'errors': res.get('errors'),
                   'p50_ms': (res.get('p50_us') or 0) / 1e3, 'p99_ms': (res.get('p99_us') or 0) / 1e3},
                  open(f'{d}/dpu_inst.json', 'w'), indent=1)
        return res
    Q.DPU_PERF = True
    Q.dpu_perf = dpu_inst


# DPU_PROF2=1 (wake-20261207, the stage profile): after each measured point a second client at the same rate (RPC1_WARM s +
# 17 s); inside its load, on the worker CPU only and one after the other: perf record -e instructions -F 999 for 4.5 s, perf
# record -e cycles -F 999 for 4.5 s (leaf samples; each sample's period is its instructions or cycles), then perf stat of
# cycles, instructions, L1I/L1D/L2D refills and front-end/back-end stall cycles for 4 s. The measured window is untouched.
# <point>/dpu_prof_instructions.txt.gz, dpu_prof_cycles.txt.gz (perf script), dpu_prof.json (the counts, the windows and
# the second client's result).
if os.environ.get('DPU_PROF2') == '1':
    import json, subprocess, threading, time
    PROF_EVENTS = 'cycles,instructions,l1i_cache_refill,l1d_cache_refill,l2d_cache_refill,stall_frontend,stall_backend'

    def dpu_prof2(kind, rate, d):
        out = {}
        th = threading.Thread(target=lambda: out.update(r=Q.client(kind, rate, Q.WARM, 17)), daemon=True)
        t0 = time.time()
        th.start()
        time.sleep(max(0, t0 + Q.WARM + 1.5 - time.time()))
        cpu = Q.WORKER_CPU
        for ev in ('instructions', 'cycles'):
            Q.D.dpu_sudo(f'perf record -q -C {cpu} -e {ev} -F 999 -o /tmp/rpc1-prof-{ev}.data -- sleep 4.5', check=False)
        txt = Q.D.dpu_sudo(f'perf stat -x, -C {cpu} -e {PROF_EVENTS} -- sleep 4 2>&1', check=False)
        th.join(timeout=Q.WARM + 17 + 300)
        for ev in ('instructions', 'cycles'):
            f = f'/tmp/rpc1-prof-{ev}.data'
            Q.D.dpu_sudo(f"sh -c 'perf script -i {f} --no-inline -F comm,pid,tid,cpu,time,period,ip,sym,dso 2>/dev/null "
                         f"| gzip -1 > {f}.txt.gz; chmod 644 {f}.txt.gz; rm -f {f}'", check=False)
            subprocess.run(['scp', '-q', f'{Q.D.DPU}:{f}.txt.gz', f'{d}/dpu_prof_{ev}.txt.gz'], check=False)
            Q.D.dpu_sudo(f'rm -f {f}.txt.gz', check=False)
        counts = {}
        for line in txt.splitlines():
            x = line.split(',')
            if len(x) > 2 and x[0].strip().isdigit():
                counts[x[2].split(':')[0]] = int(x[0])
        res = (out.get('r') or (None,))[0] or {}
        json.dump({'rate': rate, 'warm_s': Q.WARM, 'dur_s': 17, 'record_start_after_s': Q.WARM + 1.5, 'record_s': [4.5, 4.5],
                   'stat_s': 4, 'cpu': cpu, 'counts': counts, 'perf_stat': txt[-2000:], 'rps': res.get('rps'),
                   'errors': res.get('errors'), 'p50_ms': (res.get('p50_us') or 0) / 1e3},
                  open(f'{d}/dpu_prof.json', 'w'), indent=1)
        return res
    Q.DPU_PERF = True
    Q.dpu_perf = dpu_prof2

if __name__ == '__main__':
    Q.main()
