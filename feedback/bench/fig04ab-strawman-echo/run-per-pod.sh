#!/bin/bash
# An unmodified Linkerd proxy on the DPU for each Pod: two proxies and mTLS between them.
VIA=tcp
source "$(dirname "$0")/case.sh"
start_proxy CPUS=0-15 LINKERD=pod BIN=$LINKERD_BIN
measure arm
