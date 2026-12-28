# Two workers, three connections, 26K calls/s in all (open loop): one connection carries
# half, two carry a quarter each. The first and the third start on the same worker (75:25).
source "$(dirname "$0")/../common/lib.sh"
start_proxy CPUS=1-2 DMESH_NUM_WORKERS=2 "$@"
start_server 60
for part in "one 1" "two 2"; do
    set -- $part
    CLIENT_NET=$((1 + $2)) client "$1-connection" 60 -scheme dmesh -sizes 64 -phases rate -rate "${RATE:-13000}" \
        -conns "$2" -warm 12s -dur "${SECONDS_MEASURED:-8}s" &
    clients+=($!)
    sleep 1
done
for pid in "${clients[@]}"; do wait "$pid"; done
report "$logs/one-connection.json" "$logs/two-connection.json"
