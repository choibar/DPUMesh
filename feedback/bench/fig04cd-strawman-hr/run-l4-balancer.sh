#!/bin/bash
# 16 proxies of one worker; the kernel gives each new connection to the next.
source "$(dirname "$0")/case.sh"
deploy_hr_on_strawman 16 LINKERD=l4 CPUS=0-15
measure_balance
