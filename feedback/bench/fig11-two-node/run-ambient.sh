#!/bin/bash
source "$(dirname "$0")/case.sh"
WAYPOINTS=${WAYPOINTS:-2} # of 4 threads
measure ambient
