# phase 1, Cilium's L7 base again: its first deployment (p1b-amb-cil.sh, 16:58) stopped at the evidence step, which read
# `cilium-dbg status` from whichever node's agent `kubectl exec ds/cilium` took (jet1's: 0 redirects; the L7 policy is on
# the server pods of jet2). run_cs2n.py now reads the server node's agent. Same configuration and points as p1-main.sh.
SV=3
cil p1c-cil main C2-l7 nolog CS_SERVERS=$SV
