#!/bin/bash
# uncore.sh pin|restore|show|sample SECONDS: jet2's uncore (LLC, mesh, memory and IO
# die) clock, which cpu.sh leaves to the hardware (0.8 GHz up to 2.2/2.5 GHz).
# pin holds every domain at its maximum (min = max); restore puts back the boot
# values (initial_*). sample prints "time domain kHz ..." every 0.5 s. Needs root.
set -euo pipefail
U=/sys/devices/system/cpu/intel_uncore_frequency
DOMS=$(ls -d $U/uncore0*)
case ${1:-show} in
pin)
    for d in $DOMS; do cat $d/max_freq_khz > $d/min_freq_khz; done ;;
restore)
    for d in $DOMS; do
        cat $d/initial_min_freq_khz > $d/min_freq_khz; cat $d/initial_max_freq_khz > $d/max_freq_khz
    done ;;
sample)
    for _ in $(seq $((${2:-30} * 2))); do
        echo "$(date +%s.%N)$(for d in $DOMS; do echo -n " $(basename $d) $(cat $d/current_freq_khz)"; done)"
        sleep 0.5
    done
    exit 0 ;;
show) ;;
esac
for d in $DOMS; do
    echo "$(basename $d) min=$(cat $d/min_freq_khz) max=$(cat $d/max_freq_khz) cur=$(cat $d/current_freq_khz)"
done
