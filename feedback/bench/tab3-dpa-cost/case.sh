# One DPA thread does one operation again and again; the host side of the probe names the operation.
source "$(dirname "$0")/../common/lib.sh"
measure_scripts() { # <scripts of the probe...>
    local script
    for script in "$@"; do
        dpu dma "logs/$bench/$case/$script.log" CPUS=15 BIN=tab3/run-dpu
        timeout 120 taskset -c 15 "$ROOT/build/tab3/rp_host" -p "$HOST_PCI" -c 4 -r 256 -t 4 -s "$script" >"$logs/$script.txt" 2>&1 || true
        dpu stop
        grep -hE "${SHOW:-COST|cost|cycles|Mop|Gbit}" "$logs/$script.txt" | cut -c1-220 | tee -a "$logs/result.txt"
    done
}
