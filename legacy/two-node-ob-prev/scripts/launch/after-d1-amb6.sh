#!/bin/bash
# after the DSB candidate d1: OB ambient with a 6 x 4 waypoint from 3,500 req/s, three runs (ob-amb6x4.sh)
S=/tmp/claude-1002/-home-jukebox-DPUMesh/90dccf59-71da-4799-b505-6f31519e337a/scratchpad
W=/home/jukebox/microservices-demo/mesh-bench/results/twonode-dsbp-20261114-noc6
n0=$(grep -c 'password file removed' $W/chain.log)
until [ "$(grep -c 'password file removed' $W/chain.log)" -gt "$n0" ] && ! pgrep -u jukebox -f 'run_2n-[0-9]+\.sh' > /dev/null; do sleep 15; done
sleep 20
umask 077; printf '%s' "${SUDO_PW:?the sudo password, given when started}" > $S/helpers/.pw; chmod 600 $S/helpers/.pw
cd $S && L=split PODS="OB_N_FE=10 OB_N_CAT=4 OB_N_CUR=3 OB_N_REC=8" TOP=10000 \
    exec bash $S/start2n-ob.sh plan=/home/jukebox/microservices-demo/mesh-bench/overhead/run_2n-plans/ob-amb6x4.sh
