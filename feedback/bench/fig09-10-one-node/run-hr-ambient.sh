#!/bin/bash
source "$(dirname "$0")/../common/cluster.sh"
WAYPOINTS=${WAYPOINTS:-4} # of 4 threads: enough from 1,500 RPS to the end of the curve
deploy hr ambient
for rate in ${RATES:-4000}; do load hr "$rate"; done
