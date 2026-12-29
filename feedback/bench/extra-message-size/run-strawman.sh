#!/bin/bash
# One unmodified Linkerd proxy for the node on one Arm core, over TCP.
VIA=tcp
source "$(dirname "$0")/case.sh"
start_proxy LINKERD=node BIN=$LINKERD_BIN
measure_sizes
