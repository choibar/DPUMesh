#!/bin/bash
# The host of this test, in the background: the controller and the DRA driver of
# deploy/, with the values of jet2.
set -euo pipefail
deploy=$(cd "$(dirname "$0")/../../deploy/scripts" && pwd)
export KIT=${KIT:-$HOME/sf-identity-kit}
export NODE=${NODE:-jet2} PARENT=${PARENT:-0000:0b:00.1} DPU=${DPU:-192.168.100.2:4795}
LOG=${LOG:-$KIT/logs}
mkdir -p "$LOG"

"$deploy/run-controller.sh" >"$LOG/controller.log" 2>&1 &
echo "controller pid $!"
"$deploy/run-dra-driver.sh" >"$LOG/dra.log" 2>&1 &
echo "DRA driver started (log $LOG/dra.log)"
