#!/bin/bash
source "$(dirname "$0")/../common/cluster.sh"
deploy ob linkerd
for rate in ${RATES:-1000}; do load ob "$rate"; done
