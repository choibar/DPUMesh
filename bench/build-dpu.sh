#!/bin/bash
# On the DPU: what the benchmarks run there, which is the transport and the proxy
# as deployed, and the mock Linkerd control plane.
source "$(dirname "$0")/../deploy/scripts/build-proxy.sh"
# The mock servers need no speed
CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 cargo build --locked --release -j "$jobs" -p linkerd-app-integration \
    --bin mock-identity --bin mock-destination --bin mock-policy
