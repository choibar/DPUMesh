#!/bin/bash
# the DSB-patch path check again (one-node layout, no mesh, 500 req/s, wrk2 from rapids4), then the OB layout search's
# first candidate k1 (frontend 4, productcatalog 2, currency 1, recommendation 4, the rest 1: 18 pods)
S=/tmp/claude-1002/-home-jukebox-DPUMesh/90dccf59-71da-4799-b505-6f31519e337a/scratchpad
pw() { umask 077; printf '%s' "${SUDO_PW:?the sudo password, given when started}" > $S/helpers/.pw; chmod 600 $S/helpers/.pw; }
cd $S
pw; bash $S/start2n-dsbp.sh check > $S/start2n-dsbp-check2.out 2>&1 < /dev/null
sleep 10
pw; NAME=k1 PODS="OB_N_FE=4 OB_N_CAT=2 OB_N_CUR=1 OB_N_REC=4" WPLS="ab" \
    bash $S/start2n-ob.sh plan=/home/jukebox/microservices-demo/mesh-bench/overhead/run_2n-plans/ob-layout.sh > $S/start2n-ob-k1.out 2>&1 < /dev/null
