#!/bin/bash
# On the DPU: what the benchmarks run there, which is the transport and the proxy
# as deployed, and the mock Linkerd control plane.
source "$(dirname "$0")/../deploy/build-proxy.sh"
cargo +1.90.0 build --locked --release -j "$jobs" -p linkerd-app-integration \
    --bin mock-identity --bin mock-destination --bin mock-policy
