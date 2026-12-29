#!/bin/bash
# An HTTP/2 client and server of hyper, joined in memory.
source "$(dirname "$0")/case.sh"
measure_both http2
