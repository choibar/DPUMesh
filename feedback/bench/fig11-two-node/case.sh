# Online Boutique split over two nodes: 4 frontends, checkout and 6 recommendation services on the peer, the other
# services here; 20 Pods. Load from a third machine.
TWO_NODES=1
source "$(dirname "$0")/../common/cluster.sh"
measure() { # <mesh>
    local rate
    deploy ob "$1"
    for rate in ${RATES:-1000}; do load ob "$rate"; done
}
