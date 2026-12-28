#!/bin/bash
# Envoy over the TCP path. get-envoy.sh brings the binary to the DPU.
VIA=tcp
source "$(dirname "$0")/case.sh"
rsync -a "$(dirname "$0")/envoy.yaml" "$DPU:$DPU_DIR/envoy/"
start_proxy BIN=envoy/envoy ENVOY=$(ssh "$DPU" pwd)/$DPU_DIR/envoy/envoy.yaml
measure_fractions
