# One proxy worker, one client with 4 connections of 64 calls (closed loop: the most it carries).
# Each script gives the header fields to add, one line per point: <label> <arguments of header-load>
source "$(dirname "$0")/../common/lib.sh"
measure_points() { # [DMESH_SELECTIVE_H2=1]; points on stdin
    local label arguments
    start_proxy "$@"
    start_server 60
    while read -r label arguments; do
        CLIENT=header-load client "$label" 60 -conns 4 -m 64 -warm 2s -dur "${SECONDS_MEASURED:-5}s" $arguments
        echo "$label: $(report "$logs/$label.json")"
    done
}
points_count() {
    local n
    for n in 1 2 4 8 16 32; do
        echo "indexed-$n -fields $n -value 16"
        echo "not-indexed-$n -fields $n -value 16 -index=false"
    done
}
points_size() {
    local bytes
    for bytes in 16 64 128 256 512 1024 2048; do echo "value-$bytes -fields 1 -value $bytes -index=false"; done
}
points_real() { # a JWT of 687 B behind "Bearer "
    local request=x-request-id:36 w3c=traceparent:55 jaeger=uber-trace-id:56 jwt=authorization:694
    local b3=x-b3-traceid:32,x-b3-spanid:16,x-b3-parentspanid:16,x-b3-sampled:1
    echo "request-id -index=false -headers $request"
    echo "w3c -index=false -headers $w3c"
    echo "jaeger -index=false -headers $jaeger"
    echo "b3 -index=false -headers $b3"
    echo "jwt -index=false -headers $jwt"
    echo "mixed -index=false -headers $request,$w3c,$jwt"
}
