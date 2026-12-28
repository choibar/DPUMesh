#!/bin/bash
# One unmodified Linkerd proxy for the node, reached over TCP.
VIA=tcp
source "$(dirname "$0")/case.sh"
start_proxy CPUS=0-15 $QUEUES LINKERD=node BIN=$LINKERD_BIN
measure_pairs
