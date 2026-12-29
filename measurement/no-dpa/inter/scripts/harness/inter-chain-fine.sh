#!/bin/bash
# inter-chain.sh (nodpainter-20261208): measurement/no-dpa's microbench across two nodes (client jet1, server jet2, one
# DPU core per DPU). RUNS="<dir>:<mode> ..." in order (modes M, B, As: run_rpc1_inter.py); P_OUT the results dir.
# Before the runs, read back after setting: both hosts' knobs as intra's chain (SMT off, cores 2.3 GHz, turbo off, uncore
# fixed, C6/C6P off; irqbalance as is, the DPU interrupt pinning stops the DPUs'), set_emu_param stopped on both DPUs, the
# DPUMesh control plane (controller on rapids4, dpumeshd on both hosts, feed receivers), each DPU proxy's Linkerd identity,
# the crypto owners (PF0), the host side of each DPU's control plane path (host-net.sh), the DPUs' interrupts on CPU 1.
# After the runs everything is put back as it was read before.
set -u
N=$(cd "$(dirname "$0")" && pwd)
ON=$N/on OV=/home/jukebox/microservices-demo/mesh-bench/overhead
P=${P_OUT:?results dir}; mkdir -p "$P"; CL=$P/chain.log
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$CL"; }
knob() {    # knob <host> <set|restore|show>
    local h=$1 d; [ "$h" = jet2 ] && d=$OV || d=/home/jukebox/nodpainter/knobs
    case $2 in
    set) "$ON" -s $h "echo off > /sys/devices/system/cpu/smt/control; bash $d/cpu.sh fix > /dev/null; bash $d/uncore.sh pin > /dev/null;
            for c in /sys/devices/system/cpu/cpu[0-9]*; do [ -e \$c/cpuidle/state3/disable ] || continue; echo 1 > \$c/cpuidle/state3/disable; echo 1 > \$c/cpuidle/state4/disable; done" < /dev/null ;;
    restore) "$ON" -s $h "bash $d/uncore.sh restore > /dev/null 2>&1; bash $d/cpu.sh restore > /dev/null 2>&1;
            [ -s /tmp/nodpainter-uncore-before ] && { while read x lo hi; do echo \$hi > \$x/max_freq_khz; echo \$lo > \$x/min_freq_khz; done < /tmp/nodpainter-uncore-before; rm -f /tmp/nodpainter-uncore-before; };
            [ -s /tmp/nodpainter-knobs-before ] && { read smt c6 < /tmp/nodpainter-knobs-before; echo \$smt > /sys/devices/system/cpu/smt/control;
            for c in /sys/devices/system/cpu/cpu[0-9]*; do [ -e \$c/cpuidle/state3/disable ] || continue; echo \$c6 > \$c/cpuidle/state3/disable; echo \$c6 > \$c/cpuidle/state4/disable; done; rm -f /tmp/nodpainter-knobs-before; }" < /dev/null ;;
    save) "$ON" -s $h "[ -s /tmp/nodpainter-knobs-before ] || echo \"\$(cat /sys/devices/system/cpu/smt/control) \$(cat /sys/devices/system/cpu/cpu0/cpuidle/state3/disable)\" > /tmp/nodpainter-knobs-before;
            [ -s /tmp/nodpainter-uncore-before ] || for x in /sys/devices/system/cpu/intel_uncore_frequency/uncore0*; do echo \"\$x \$(cat \$x/min_freq_khz) \$(cat \$x/max_freq_khz)\"; done > /tmp/nodpainter-uncore-before" < /dev/null ;;
    show) "$ON" $h 'C=/sys/devices/system/cpu; echo "smt $(cat $C/smt/control) online $(cat $C/online) no_turbo $(cat $C/intel_pstate/no_turbo) gov $(cat $C/cpu0/cpufreq/scaling_governor) $(cat $C/cpu0/cpufreq/scaling_min_freq)-$(cat $C/cpu15/cpufreq/scaling_max_freq) uncore $(for d in $C/intel_uncore_frequency/uncore0*; do echo -n "$(cat $d/min_freq_khz)-$(cat $d/max_freq_khz) "; done)idle $(for s in $C/cpu0/cpuidle/state*; do echo -n "$(cat $s/name)=$(cat $s/disable) "; done)THP $(cat /sys/kernel/mm/transparent_hugepage/enabled) kernel $(uname -r)"' < /dev/null ;;
    esac
}
knobs_ok() { local h; for h in jet1 jet2; do knob $h show | grep -q 'smt off .*no_turbo 1 gov performance 2300000-2300000 .*C6=1 C6P=1' || return 1; done; }
dpu() { "$ON" $1dpu "read -r SUDO_PW; export SUDO_PW; cd ~/nodpainter && NODE=$1 CP_ID_ADDR=- CP_DST_ADDR=- CP_POL_ADDR=- CP_POLICY_WORKLOAD=- CP_DESTINATION_CONTEXT=- bash start-inter.sh $2" < "$N/helpers/.pw"; }
others() {   # other users' processes over 5% CPU on the four machines, other namespaces' pods on jet1 and jet2
    for m in jet1 jet2 jet1dpu jet2dpu; do
        echo "$m: $("$ON" $m 'ps -eo user,pcpu,comm --no-headers | awk "\$1!=\"jukebox\" && \$1!=\"root\" && \$2>5" | head -3 | paste -sd,' < /dev/null)"
    done
}
fin() {
    log "ending"
    for n in jet1 jet2; do
        log "  $n dpu: $(dpu $n 'irq restore' 2>&1 | tail -1); $(dpu $n 'crypto down' 2>&1 | tail -1); $(dpu $n 'feeds down' 2>&1 | tail -1)"
        log "  $n host net: $("$ON" -s $n "bash /home/jukebox/$([ $n = jet2 ] && echo microservices-demo/mesh-bench/nodpainter-20261208/host-net.sh || echo nodpainter/host-net-202.sh) down" < /dev/null 2>&1 | tail -1)"
        log "  $n dpumeshd: $(bash "$N/dpumeshd.sh" down $n 2>&1 | tail -1)"
        "$ON" -s ${n}dpu "systemctl start set_emu_param" < /dev/null; log "  $n dpu set_emu_param: $("$ON" ${n}dpu 'systemctl is-active set_emu_param' < /dev/null)"
        knob $n restore; log "  $n restored: $(knob $n show)"
    done
    log "  jet1 dpu SF: $("$ON" -s jet1dpu 'bash /home/jukebox/nodpainter/net-root-sf1.sh down' < /dev/null 2>&1 | tail -1)"
    log "  jet2 dpu path: $("$ON" -s jet2dpu 'bash /home/jukebox/nodpainter/net-root.sh down' < /dev/null 2>&1 | tail -1)"
    log "  controller: $(bash "$N/controller.sh" down 2>&1 | tail -1)"
    log "chain end"
}
log "inter chain start -> $P (runs ${RUNS:?})"
log "others: $(others | paste -sd' ')"
trap fin EXIT
trap 'exit 143' TERM INT HUP
for h in jet1 jet2; do log "$h before: $(knob $h show)"; knob $h save; knob $h set; log "$h set: $(knob $h show)"; done
knobs_ok || { log "knobs not as required, stop"; exit 1; }
for n in jet1 jet2; do
    "$ON" -s ${n}dpu "systemctl stop set_emu_param" < /dev/null; log "$n dpu set_emu_param: $("$ON" ${n}dpu 'systemctl is-active set_emu_param' < /dev/null) (stopped for the chain)"
done
log "cluster: $(kubectl get nodes --no-headers | awk '{print $1}' | paste -sd' '); Linkerd $(kubectl -n linkerd get pods -o wide --no-headers | awk '{print $1"@"$7}' | paste -sd' ')"
log "controller: $(bash "$N/controller.sh" status 2>&1 | head -1)"
bash "$N/controller.sh" status 2>&1 | grep -q 'controller up' || log "controller: $(bash "$N/controller.sh" up 2>&1 | tail -1)"
for n in jet1 jet2; do
    log "$n feeds: $(dpu $n 'feeds up' 2>&1 | tail -1)"
    bash "$N/dpumeshd.sh" status $n 2>&1 | grep -q 'dpumeshd up' || log "$n dpumeshd: $(bash "$N/dpumeshd.sh" up $n 2>&1 | head -1)"
    log "$n identity: $(bash "$N/cp-identity.sh" $n 2>&1 | tail -1)"
    log "$n crypto: $(dpu $n 'crypto up' 2>&1 | tail -1)"
    log "$n irq: $(dpu $n 'irq pin' 2>&1 | tail -1)"
    : > "$P/no-services.txt"
    log "$n host net: $("$ON" -s $n "bash /home/jukebox/$([ $n = jet2 ] && echo microservices-demo/mesh-bench/nodpainter-20261208/host-net.sh || echo nodpainter/host-net-202.sh) up /dev/null" < /dev/null 2>&1 | head -1)"
done
log "tree: $(git -C /home/jukebox/DPUMesh-nodpainter log --oneline -1) | proxy $(git -C /home/jukebox/DPUMesh-nodpainter/linkerd2-proxy log --oneline -1)"
for n in jet1 jet2; do log "$n dpu proxy binary: $("$ON" ${n}dpu "b=~/nodpainter/${DPU_PROXY_BIN:-linkerd2-proxy.nodpainter-fat}; md5sum \$b | cut -c1-12; echo \$b" < /dev/null 2>/dev/null | paste -sd' ')"; done
RATES0=${RPC1_RATES:?}
# inter-chain-fine.sh: inter-chain.sh with the rates per run (RUNS="<dir>:<mode>:<r1,r2,...>"; no third field: RPC1_RATES)
for rc in $RUNS; do
    IFS=: read -r d m r <<< "$rc"
    R0=${r:-$RATES0}
    base=${d%-*} run=${d##*-} dir=$d rates=$R0
    for k in 0 1 2 3; do    # a point left without a result (a crash): new proxies, on from that point, at most 3 times
        knobs_ok || { log "knobs changed, stop"; exit 1; }
        log "$dir ($m) start, rates from ${rates%%,*}"
        ( cd "$N" && RPC1_RATES=$rates python3 run_rpc1_inter.py "$P/$dir" "$m" ) >> "$P/$dir.out" 2>&1
        log "$dir rc=$?: $(grep -E 'prime|r[0-9]+:|!!|ends|dpu proxy' "$P/$dir/run.log" 2>/dev/null | tail -40 | cut -c1-300 | sed 's/^/    /')"
        last=$(grep -oE 'r[0-9]+: no result|died during or after r[0-9]+' "$P/$dir/run.log" 2>/dev/null | tail -1 | grep -oE '[0-9]+' | tail -1)
        [ -n "$last" ] || break
        [ $k = 3 ] && { log "$base-$run: no result at $last after 3 new starts, run ends"; break; }
        # a point that has its result (the proxy died after it) is not measured again
        op='>='; [ -s "$P/$dir/r$last/summary.json" ] && op='>'
        rates=$(echo "$R0" | tr , '\n' | awk -v r="$last" "\$1 $op r" | paste -sd,)
        [ -n "$rates" ] || break
        dir=${base}x$((k + 1))-$run
        log "$d: no result at $last, again from it in $dir"
    done
done
log "runs done"
