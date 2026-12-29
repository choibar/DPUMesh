#!/bin/bash
# One proxy whose multi-threaded runtime moves tasks between 16 cores.
source "$(dirname "$0")/case.sh"
deploy_hr_on_strawman 1 LINKERD=node CPUS=0-15
measure_balance
