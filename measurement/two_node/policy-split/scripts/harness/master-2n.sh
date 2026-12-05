#!/bin/bash
# master-2n.sh [ob] [dsb]: the two-node policy split (the user's goal 2026-11-23), OB then DSB-patch, each one run_2n.sh
# (from a copy; a running chain's file is never edited) with plan pcost-2n.sh and the settings of the two-node campaigns
# (measurement/two_node/{ob,dsb-patch}/scripts: start2n-ob.sh, start2n-dsbp.sh, ob-main.sh, dsbp-main.sh env).
# run_2n.sh removes HELPERS/.pw on exit, so it is put back from PWKEEP (mode 600) before each; PWKEEP is removed at the end.
G=/home/jukebox/microservices-demo/mesh-bench/goal-20261123
OV=/home/jukebox/microservices-demo/mesh-bench/overhead
RS=/home/jukebox/microservices-demo/mesh-bench/results/twonode-pcost-20261123-noc6
H=$G/helpers
PWKEEP=${PWKEEP:?the password file to copy into HELPERS/.pw}
PARTS=${*:-ob dsb}
mkdir -p "$RS"
ML=$RS/master.log
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$ML"; }
pw() { (umask 077; cp "$PWKEEP" "$H/.pw"); }
trap 'rm -f "$H/.pw" "$PWKEEP"; log "master-2n exit (password files removed)"' EXIT
trap 'exit 143' TERM INT HUP
log "master-2n start: $PARTS -> $RS"
for part in $PARTS; do
    COPY=$G/run/run_2n-$part-$(date +%H%M%S).sh
    mkdir -p "$G/run"
    cp -a "$OV/run_2n.sh" "$COPY"
    pw
    case $part in
    ob)
        log "ob start"
        env HELPERS=$H APP=ob OV2N_DIR=$OV RES=$RS/ob \
            CHART=/home/jukebox/microservices-demo/mesh-bench/dsb/cilium-1.20.4.tgz \
            GO_BIN=/home/jukebox/microservices-demo/dpumesh/.build-cw/bin \
            LG=$H/r4 LG_CPUS=0-35 LG_NIC=eno1 LG_VIA=147.46.78.187 LG_FREQ=2200000 \
            LG_TW=keep L=split PODS="OB_N_FE=10 OB_N_CAT=4 OB_N_CUR=3 OB_N_REC=8" WPL1=b \
            PHASES="plan=$G/pcost-2n.sh" bash "$COPY" < /dev/null
        log "ob rc=$?" ;;
    dsb)
        log "dsb start"
        env HELPERS=$H APP=dsbp OV2N_DIR=$OV RES=$RS/dsb \
            CHART=/home/jukebox/microservices-demo/mesh-bench/dsb-choibar/cilium-1.20.4.tgz \
            LG=$H/r4 LG_CPUS=4-15 LG_NIC=eno1 LG_VIA=147.46.78.187 LG_NET=10.97.0.0/24 LG_FREQ=2200000 \
            L=split PODS="HR_LAYOUT=frontend=10,search=4,profile=3,reservation=2,rate=2" WPL1=a \
            PHASES="plan=$G/pcost-2n.sh" bash "$COPY" < /dev/null
        log "dsb rc=$?" ;;
    *) log "unknown part $part" ;;
    esac
done
log "master-2n done"
