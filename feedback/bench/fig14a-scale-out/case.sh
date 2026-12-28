# One client, one connection, 256 calls outstanding (closed loop), four workers.
source "$(dirname "$0")/../common/lib.sh"
start_proxy CPUS=1-4 DMESH_NUM_WORKERS=4 DMESH_BUSY_POLL=0 "$@"
start_server 60
client echo 60 -scheme dmesh -sizes 64 -phases max -conns 1 -m 256 -warm 6s -dur "${SECONDS_MEASURED:-8}s"
report "$logs/echo.json"
