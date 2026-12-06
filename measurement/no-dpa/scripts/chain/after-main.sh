#!/bin/bash
# after-main.sh (nodpa-20261206): once the main chain (results/nodpa-20261206-noc6) has ended, (1) M2 run 2 again (its first
# try stopped at 2,000 calls/s when the load generator rpc-size panicked: sync.WaitGroup reused, a race in stopping the load
# after the measured window), into the same results dir as m2-2b; (2) the instruction pass (DPU_INST=1: after each point the
# DPU worker core's retired instructions and cycles under a second client at the same rate) for M, B, A, Mbp at fixed rates,
# into results/nodpa-inst-20261206-noc6. Each from its own copy of chain-nodpa.sh. Before each: nobody else on the DPU.
N=/home/jukebox/microservices-demo/mesh-bench/nodpa-20261206   # this set (the runner itself runs from a copy)
R=/home/jukebox/microservices-demo/mesh-bench/results
M=$R/nodpa-20261206-noc6
log() { echo "[$(date +%H:%M:%S)] $*"; }
until grep -q "chain-cap end" $M/chain.out 2>/dev/null; do sleep 30; done
free() {   # the DPU: no other user's login or process, no proxy left running
    while :; do
        o=$(timeout 30 ssh -o BatchMode=yes jukebox@192.168.100.2 'who | awk "{print \$1}" | grep -v jukebox | sort -u | tr "\n" " "; ps -eo user --no-headers | grep -v -E "^(root|jukebox|systemd|message|syslog|_|daemon|ntp|chrony|avahi|polkit|rtkit|colord|dmsuser|dnsmasq|65535|statd|nobody|uuidd|tss|usbmux|kernoops|whoopsie|sshd|lxd|_rpc|tcpdump)" | sort -u | tr "\n" " "; pgrep -f "[l]inkerd2-proxy|[d]pumesh_dpu|[d]mesh-router" | head -1')
        [ -z "$(echo $o | tr -d ' ')" ] && return
        log "DPU in use ($o), waiting"; sleep 120
    done
}
free
log "M2 run 2 again -> $M/m2-2b"
cp $N/chain-nodpa.sh $M/chain-nodpa.run2.sh
( cd $M && P_OUT=$M RUNS="m2-2b:M2" bash $M/chain-nodpa.run2.sh > $M/chain2.out 2>&1 )
log "M2 again: $(tail -1 $M/chain2.out)"
free
I=$R/nodpa-inst-20261206-noc6; mkdir -p $I
log "instruction pass -> $I"
cp $N/chain-nodpa.sh $I/chain-nodpa.run.sh
( cd $I && DPU_INST=1 NODPA_RATES=500,1000,2000,4000,8000,12000 P_OUT=$I RUNS="m-i:M b-i:B a-i:A mbp-i:Mbp" \
    bash $I/chain-nodpa.run.sh > $I/chain.out 2>&1 )
log "instruction pass: $(tail -1 $I/chain.out)"
log "after-main end"
