#!/bin/bash
# Copies what an image or a Pod needs of this machine into a directory. The RDMA user
# libraries are the machine's own: DOCA needs the version it came with, and no
# distribution's image has it.
#
#   gather.sh pod <directory>    them, for the directory the Pods see as /opt/dpumesh
#   gather.sh host <directory>   laid out as in the image: them and what `make lib examples`
#                                built (on a host)
#   gather.sh dpu <directory>    the same with what build-proxy.sh built (on a DPU)
set -euo pipefail
root=$(cd "$(dirname "$0")/../../.." && pwd)
to=$2
libraries=usr/lib/$(uname -m)-linux-gnu

copy_rdma_libraries() { # <directory>
    local library
    for library in libibverbs.so.1 libmlx5.so.1 libnl-3.so.200 libnl-route-3.so.200; do
        cp -L --remove-destination "/$libraries/$library" "$1/"
    done
}

# For any image: the libraries are found by LD_LIBRARY_PATH, and libibverbs finds the card's by
# the file in libibverbs.d, which the Pods see as /etc/libibverbs.d.
pod() { # <directory>
    local provider
    install -d "$1/lib" "$1/libibverbs.d"
    copy_rdma_libraries "$1/lib"
    provider=$(basename "/$libraries"/libibverbs/libmlx5-rdmav*.so)
    ln -sf libmlx5.so.1 "$1/lib/$provider"
    echo "driver /opt/dpumesh/lib/libmlx5" >"$1/libibverbs.d/mlx5.driver"
}

rdma() {
    install -d "$to/$libraries/libibverbs" "$to/etc/libibverbs.d"
    copy_rdma_libraries "$to/$libraries"
    cp -L "/$libraries"/libibverbs/libmlx5-rdmav*.so "$to/$libraries/libibverbs/"
    cp /etc/libibverbs.d/mlx5.driver "$to/etc/libibverbs.d/"
}

case $1 in
pod) pod "$to" ;;
host)
    rdma
    install -D -t "$to/usr/local/bin" "$root/build/bin/dpumesh-functions"
    # What the Pods find in /opt/dpumesh.
    install -D -t "$to/opt/dpumesh/pod/bin" "$root"/build/bin/hello_dpumesh{,_server}
    pod "$to/opt/dpumesh/pod"
    cp -P "$root"/build/lib/libdpumesh*.so* "$to/opt/dpumesh/pod/lib/" ;;
dpu)
    rdma
    proxy=linkerd2-proxy/target/release/linkerd2-proxy # where run-proxy.sh looks for it
    owner=src/transport/build/peer/dpumesh_crypto_owner
    install -D "$root/deploy/scripts/run-proxy.sh" "$to/opt/dpumesh/deploy/scripts/run-proxy.sh"
    install -D "$root/deploy/scripts/images/dpu.sh" "$to/opt/dpumesh/dpu.sh"
    install -D -s "$root/$proxy" "$to/opt/dpumesh/$proxy"
    install -D "$root/$owner" "$to/opt/dpumesh/bin/dpumesh_crypto_owner"
    # The other libraries they load, except the C library and those of /opt/mellanox.
    install -d "$to/usr/local/lib/dpu"
    ldd "$root/$proxy" "$root/$owner" >"$to/libraries"
    ! grep "not found" "$to/libraries" >&2
    awk '$2 == "=>" { print $3 }' "$to/libraries" | sort -u |
        grep -vE '^/opt/mellanox/|/(libc|libm|libdl|librt|libpthread)\.so\.' | xargs cp -L -t "$to/usr/local/lib/dpu"
    rm "$to/libraries" ;;
*) echo "usage: gather.sh pod|host|dpu <directory>" >&2; exit 2 ;;
esac
