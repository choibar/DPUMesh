# One echo client and one server, 64 B, at a fixed rate over one connection (open loop).
# The paper gives no rate; RATE is ours.
source "$(dirname "$0")/../common/lib.sh"
measure() {
    start_server 1
    client echo 1 -phases rate -sizes 64 -rate "${RATE:-2000}" -conns 1 -warm 5s -dur "${SECONDS_MEASURED:-10}s" &
    local client=$!
    if [ -n "${1:-}" ]; then # what the proxies use, and where: samples for the breakdown
        sleep 7
        dpu counters 3 | tee "$logs/arm.txt"
        dpu profile 3 "logs/$bench/$case/perf.txt"
        ssh "$DPU" "python3 -" "$DPU_DIR/logs/$bench/$case/perf.txt" <"$(dirname "$0")/breakdown.py" | tee "$logs/breakdown.txt"
    fi
    wait "$client"
    report "$logs/echo.json"
}
