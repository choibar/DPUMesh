#!/bin/bash
# after-layout.sh NAME "PODS": start the next OB layout candidate once the running run_2n.sh has ended (its restore removes
# the password file); the candidate's replica counts are read again from NEXT_PODS.<NAME> right before the start, so they
# can still change while the previous candidate runs
S=/tmp/claude-1002/-home-jukebox-DPUMesh/90dccf59-71da-4799-b505-6f31519e337a/scratchpad
R=/home/jukebox/microservices-demo/mesh-bench/results/twonode-ob-20261113-noc6
NAME=$1
n0=$(grep -c 'password file removed' $R/chain.log)
until [ "$(grep -c 'password file removed' $R/chain.log)" -gt "$n0" ] && ! pgrep -u jukebox -f 'run_2n-[0-9]+\.sh' > /dev/null; do sleep 10; done
sleep 20
PODS=$(cat $S/NEXT_PODS.$NAME)
umask 077; printf '%s' "${SUDO_PW:?the sudo password, given when started}" > $S/helpers/.pw; chmod 600 $S/helpers/.pw
cd $S && NAME=$NAME PODS="$PODS" WPLS="ab" exec bash $S/start2n-ob.sh plan=/home/jukebox/microservices-demo/mesh-bench/overhead/run_2n-plans/ob-layout.sh
