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

if __name__ == '__main__':
    Q.main()
