#!/bin/bash
# An unmodified Linkerd proxy between a gRPC client and server, over loopback.
source "$(dirname "$0")/case.sh"
measure_both l7-proxy
