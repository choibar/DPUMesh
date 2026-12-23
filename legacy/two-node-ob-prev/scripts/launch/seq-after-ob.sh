#!/bin/bash
# after the OB campaign: ambient's all-policies curve and its knees again (ob-redo-amball.sh), then the first DSB-patch
# layout candidate d1 (dsb-patch's k4: frontend 4, search 2, profile 2, reservation 1)
S=/tmp/claude-1002/-home-jukebox-DPUMesh/90dccf59-71da-4799-b505-6f31519e337a/scratchpad
R=/home/jukebox/microservices-demo/mesh-bench/results/twonode-ob-20261113-noc6
pw() { umask 077; printf '%s' "${SUDO_PW:?the sudo password, given when started}" > $S/helpers/.pw; chmod 600 $S/helpers/.pw; }
n0=$(grep -c 'password file removed' $R/chain.log)
until [ "$(grep -c 'password file removed' $R/chain.log)" -gt "$n0" ] && ! pgrep -u jukebox -f 'run_2n-[0-9]+\.sh' > /dev/null; do sleep 15; done
sleep 20
cd $S
pw; L=split PODS="OB_N_FE=10 OB_N_CAT=4 OB_N_CUR=3 OB_N_REC=8" TOP=10000 WP_ABOVE=4x4 \
    bash $S/start2n-ob.sh plan=/home/jukebox/microservices-demo/mesh-bench/overhead/run_2n-plans/ob-redo-amball.sh > $S/start2n-ob-redo.out 2>&1 < /dev/null
sleep 20
pw; NAME=d1 HR="$(cat $S/NEXT_HR.d1)" WPL=ab WPR=4 \
    bash $S/start2n-dsbp.sh plan=/home/jukebox/microservices-demo/mesh-bench/overhead/run_2n-plans/dsbp-layout.sh > $S/start2n-dsbp-d1.out 2>&1 < /dev/null
