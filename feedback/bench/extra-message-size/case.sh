# gRPC echo of 64 B to 256 KiB: one call at a time, then as many as 4 connections of 64 calls carry.
source "$(dirname "$0")/../common/lib.sh"
measure_sizes() {
    local size
    start_server 1
    for size in ${SIZES:-64 1024 8192 65536 262144}; do
        client "$size" 1 -sizes "$size" -phases latency,max -conns 4 -m 64 -warm 2s -dur "${SECONDS_MEASURED:-5}s"
        report "$logs/$size.json"
    done
}
