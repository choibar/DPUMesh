#!/bin/bash
# One unmodified Linkerd proxy on the DPU for the node; each request passes it once.
VIA=tcp
source "$(dirname "$0")/case.sh"
start_proxy CPUS=0-15 LINKERD=node BIN=$LINKERD_BIN
measure arm
