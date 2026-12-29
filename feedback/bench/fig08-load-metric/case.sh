# One Arm core: first a closed loop that saturates it, then fixed fractions of that rate (open loop).
# At each, what the proxy uses: Arm cores and instructions per second.
source "$(dirname "$0")/../common/lib.sh"
use_during() { # <percent> <arguments of rpc-size...>: the client's load, and the proxy's use after its first 4 s
    local percent=$1
    shift
    client "$percent" 1 -sizes 64 -conns 4 "$@" &
    sleep 4
    dpu counters 4 | sed "s/^/percent=$percent /" >"$logs/arm-$percent.txt"
    wait $!
}
measure_fractions() {
    local saturation percent
    start_server 1
    use_during 100 -phases max -m 64 -warm 2s -dur 7s
    saturation=$(python3 -c 'import json, sys; print(int(json.load(open(sys.argv[1]))["rps"]))' "$logs/100.json")
    echo "saturation: $saturation RPS"
    for percent in ${PERCENTS:-5 10 20 40 60 80}; do
        use_during "$percent" -phases rate -rate $((saturation * percent / 100)) -warm 2s -dur 7s
    done
    cat $(ls -v "$logs"/arm-*.txt) >"$logs/arm.txt"
    awk '{ for (i = 1; i <= NF; i++) { split($i, f, "="); v[NR, f[1]] = f[2] } }
        END { for (r = 1; r <= NR; r++) printf "%3d%% of the rate: CPU utilization %3.0f%%, instructions/s %3.0f%%\n", v[r, "percent"],
            100 * v[r, "arm_cores"] / v[NR, "arm_cores"], 100 * v[r, "instructions_per_s"] / v[NR, "instructions_per_s"] }' "$logs/arm.txt" | tee "$logs/result.txt"
}
