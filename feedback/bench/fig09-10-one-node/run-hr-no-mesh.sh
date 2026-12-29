#!/bin/bash
source "$(dirname "$0")/../common/cluster.sh"
deploy hr no-mesh
for rate in ${RATES:-4000}; do load hr "$rate"; done
