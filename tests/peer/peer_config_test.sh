#!/bin/sh
# peer_config_test.sh <cc> <peer_config.h>: the header accepts its own settings
# and refuses cluster sizes the peer transport has no room for.
cc=$1
header=$2
"$cc" -x c -fsyntax-only "$header" || exit 1
for setting in PEER_RDMA_CLUSTER_NODES=1u PEER_RDMA_CLUSTER_NODES=130u \
    PEER_RDMA_MAX_WORKERS=0u PEER_RDMA_MAX_WORKERS=17u; do
    if "$cc" "-D$setting" -x c -fsyntax-only "$header" 2>/dev/null; then
        echo "accepted: $setting" >&2
        exit 1
    fi
done
