#!/bin/bash
# chain-2n-ob.sh PHASES: the two-node OB campaign (the user, 2026-11-13): the one-node set's configuration
# (DPUMesh/measurement/ob, 26 pods) with the frontends on jet1, every other pod on jet2 (mk2n.py split) and k6 on
# rapids4 (a third machine; core clock fixed at 2.2 GHz, turbo off; it has one thread per core). run_2n.sh runs from
# a copy made here (a running chain's file is never edited); its Python modules stay in overhead/.
S=/tmp/claude-1002/-home-jukebox-DPUMesh/90dccf59-71da-4799-b505-6f31519e337a/scratchpad
OV=/home/jukebox/microservices-demo/mesh-bench/overhead
COPY=$S/run_2n-$(date +%H%M%S).sh
cp -a $OV/run_2n.sh $COPY
exec env HELPERS=$S/helpers APP=ob OV2N_DIR=$OV \
    RES=/home/jukebox/microservices-demo/mesh-bench/results/twonode-ob-20261113-noc6 \
    CHART=/home/jukebox/microservices-demo/mesh-bench/dsb/cilium-1.20.4.tgz \
    GO_BIN=/home/jukebox/microservices-demo/dpumesh/.build-cw/bin \
    LG=$S/helpers/r4 LG_CPUS=0-35 LG_NIC=eno1 LG_VIA=147.46.78.187 LG_FREQ=2200000 \
    PHASES="$*" bash $COPY
