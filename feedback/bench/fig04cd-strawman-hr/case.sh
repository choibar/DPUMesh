# Hotel Reservation on the per-node strawman at one rate, all 16 Arm cores.
source "$(dirname "$0")/../common/cluster.sh"
measure_balance() { # needs the application deployed
    local rate=${RATE:-8000}
    load hr "$rate" &
    sleep 22
    dpu balance 20 | tee "$logs/balance.txt"
    wait $!
}
