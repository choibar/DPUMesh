#!/bin/bash
# start the OB two-node campaign (ob-main.sh: part 1, load curves, knee repetitions) on the chosen layout (the layout
# search's end, k5 = S2: frontend 10, productcatalog 4, currency 3, recommendation 8) once the k4 run has ended
S=/tmp/claude-1002/-home-jukebox-DPUMesh/90dccf59-71da-4799-b505-6f31519e337a/scratchpad
R=/home/jukebox/microservices-demo/mesh-bench/results/twonode-ob-20261113-noc6
n0=$(grep -c 'password file removed' $R/chain.log)
until [ "$(grep -c 'password file removed' $R/chain.log)" -gt "$n0" ] && ! pgrep -u jukebox -f 'run_2n-[0-9]+\.sh' > /dev/null; do sleep 10; done
sleep 20
umask 077; printf '%s' "${SUDO_PW:?the sudo password, given when started}" > $S/helpers/.pw; chmod 600 $S/helpers/.pw
cd $S && L=split PODS="OB_N_FE=10 OB_N_CAT=4 OB_N_CUR=3 OB_N_REC=8" TOP=10000 N0_TOP=12000 WP_ABOVE=4x4 \
    exec bash $S/start2n-ob.sh plan=/home/jukebox/microservices-demo/mesh-bench/overhead/run_2n-plans/ob-main.sh
