#!/usr/bin/env python3
"""run_rpc1_ns.py RESULTS_DIR CFG: run_rpc1.py unchanged, for D3-l7 in the TCP strawman's network namespace (DPU ob-bench-cpns
with DPU_NETNS=strawman and CP_ID_ADDR=<linkerd-identity ClusterIP>:8080 in DPU_PROXY_ENV; user 2026-11-23). run_rpc1 uses
run_cap.evidence, which checks a DPUMesh proxy's certificate at the forwarded port 127.0.0.1:28080; this proxy asks
linkerd-identity at CP_ID_ADDR, so the check reads that address instead (as run_cap_ns.py). Nothing else changes."""
import os, re

import run_cap as C

m = re.search(r'CP_ID_ADDR=(\S+)', os.environ.get('DPU_PROXY_ENV', ''))
if m:
    _metrics = C.metrics
    C.metrics = lambda pat: _metrics(pat.replace('addr="127.0.0.1:28080"', f'addr="{m.group(1)}"'))

import run_rpc1 as Q      # noqa: E402 (uses the patched run_cap)

if __name__ == '__main__':
    Q.main()
