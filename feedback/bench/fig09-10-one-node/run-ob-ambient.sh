#!/bin/bash
source "$(dirname "$0")/../common/cluster.sh"
WAYPOINTS=${WAYPOINTS:-2} # of 4 threads: enough from 1,000 RPS to the end of the curve
deploy ob ambient
for rate in ${RATES:-1000}; do load ob "$rate"; done
