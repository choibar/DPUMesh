#!/bin/bash
# start2n-dsbp.sh PHASES: the two-node DeathStarBench hotelReservation (choibar fork) runs (the user, 2026-11-13): the
# one-node set's configuration (DPUMesh/measurement/dsb-patch) with the frontend Deployment on jet1, every other pod on
# jet2 and wrk2 on rapids4 (core clock fixed at 2.2 GHz, turbo off; one thread per core). run_2n.sh runs from a copy;
# its Python modules stay in overhead/. Extra environment (NAME, HR, WPL, ...) reaches the plan files.
S=/tmp/claude-1002/-home-jukebox-DPUMesh/90dccf59-71da-4799-b505-6f31519e337a/scratchpad
OV=/home/jukebox/microservices-demo/mesh-bench/overhead
COPY=$S/run_2n-$(date +%H%M%S).sh
cp -a $OV/run_2n.sh $COPY
exec env HELPERS=$S/helpers APP=dsbp OV2N_DIR=$OV \
    RES=${RES_DIR:-/home/jukebox/microservices-demo/mesh-bench/results/twonode-dsbp-20261114-noc6} \
    CHART=/home/jukebox/microservices-demo/mesh-bench/dsb-choibar/cilium-1.20.4.tgz \
    LG=$S/helpers/r4 LG_CPUS=4-15 LG_NIC=eno1 LG_VIA=147.46.78.187 LG_NET=10.97.0.0/24 LG_FREQ=2200000 \
    PHASES="$*" bash $COPY
