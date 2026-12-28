#!/bin/bash
# On the host: puts the load generators into LOAD_DIR on LOAD_HOST (rig.sh): k6, which drives Online Boutique, and
# wrk2, built there from HR_ROOT, which drives Hotel Reservation. That machine needs gcc, make, unzip, libssl-dev,
# zlib1g-dev and lua-socket.
set -euo pipefail
source "$(dirname "$0")/../common/rig.sh"
k6=v2.3.0
load() { ssh -o BatchMode=yes "$LOAD_HOST" "$*"; }

load "mkdir -p $LOAD_DIR/k6 $LOAD_DIR/wrk2"
curl -fsSL "https://github.com/grafana/k6/releases/download/$k6/k6-$k6-linux-amd64.tar.gz" | load "tar -xz --strip-components=1 -C $LOAD_DIR/k6"
rsync -a "$ROOT/measurement/ob/scripts/overhead/boutique.js" "$LOAD_HOST:$LOAD_DIR/k6/"

git -C "$HR_ROOT" submodule update -q --init wrk2/deps/luajit
rsync -a --delete --exclude=.git "$HR_ROOT/wrk2/" "$LOAD_HOST:$LOAD_DIR/wrk2-source/"
load "cd $LOAD_DIR && make -s -j -C wrk2-source >wrk2.log 2>&1 || { tail wrk2.log; exit 1; }; cp wrk2-source/wrk wrk2/"
rsync -a "$ROOT/measurement/dsb-patch/scripts/wrk2/mixed-workload_type_1.lua" "$LOAD_HOST:$LOAD_DIR/wrk2/"
load "$LOAD_DIR/k6/k6 version; ls -l $LOAD_DIR/wrk2/wrk"
