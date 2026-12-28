# The machines and accounts of the benchmarks, in one place. Every script here reads it; what is
# set in the environment wins. To be sourced, by Bash.
#
# Accounts: ssh logs in with the name of whoever runs the script (or what ~/.ssh/config says), and
# programs run as that user. Paths on another machine are relative to the home directory there.
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd) # this checkout
BENCH=$ROOT/feedback/bench

# This host and its BlueField, function PF1
HOST_PCI=${HOST_PCI:-0b:00.1}       # the function, as the host sees it
DPU=${DPU:-192.168.100.2}           # the DPU's address on tmfifo
DPU_DEV=${DPU_DEV:-03:00.1}         # the same function, as the DPU sees it
DPU_REP=${DPU_REP:-0b:00.1}         # its host-side representor
DPU_SF=${DPU_SF:-enp3s0f1s0}        # the DPU's own SF on that function, for the TCP path
DPU_DIR=${DPU_DIR:-dpumesh-bench}   # the DPU's copy of this checkout, under its home

# The second node, for the benchmarks between nodes: the same PCI addresses, and a DPU that is
# reached from its own host
PEER=${PEER:-jet1.snu.ac.kr}
PEER_NODE=${PEER_NODE:-jet1}        # its name in the cluster
PEER_DIR=${PEER_DIR:-dpumesh-bench} # our files on it and on its DPU, under the home there
RDMA_PCI=${RDMA_PCI:-0000:03:00.0}  # the DPUs' function towards each other (PF0),
RDMA_SF=${RDMA_SF:-enp3s0f0s0}      # its SF with an address on each DPU,
RDMA_SF_REP=${RDMA_SF_REP:-en3f0pf0sf0} # and that SF's representor

# The cluster
NODE=${NODE:-$(hostname)}           # this host's name in it
NS=${NS:-$(id -un | cut -c1-7)-b}   # our namespace; at most 9 characters, since a flow carries 63 bytes of its Pod's identity
LOAD_HOST=${LOAD_HOST:-rapids4.snu.ac.kr} # drives the applications; reaches the cluster's Services
LOAD_DIR=${LOAD_DIR:-dpumesh-bench} # k6 and wrk2 there, under the home (build/build-load.sh)

# The applications' sources on every host that runs them
OB_ROOT=${OB_ROOT:-$HOME/microservices-demo}   # Online Boutique, github.com/jukebox03/microservices-demo, branch dpumesh
OB_NODE=${OB_NODE:-$(dirname "$(readlink -f "$(command -v node || echo /none)")")} # the directory of Node.js 22, for two of its services
HR_ROOT=${HR_ROOT:-$HOME/DeathStarBench-choibar} # Hotel Reservation, github.com/choibar/DeathStarBench at 0c51ca2
export HR_IMAGE=${HR_IMAGE:-docker.io/library/hotel-reservation:choibar-0c51ca2-geo} # what build-apps.sh hr makes

# The proxy that build-dpu.sh linkerd built, from $DPU_DIR
LINKERD_BIN=${LINKERD_BIN:-../dpumesh-linkerd/linkerd2-proxy/target/release/linkerd2-proxy}

# The password of sudo on the hosts and the DPUs: a file of mode 600, never in the repository.
RIG_PW=${RIG_PW:-$HOME/.config/dpumesh-bench/pw}

# Where logs and results go. Git ignores it.
OUT=${OUT:-$ROOT/bench-results/feedback}

# Commands on the four machines. Standard input goes along; as_root puts the password before it.
on() { # <host|dpu|peer|peer-dpu> <command...>
    local machine=$1
    shift
    case $machine in
    host) bash -c "$*" ;;
    dpu) ssh -o BatchMode=yes "$DPU" "$*" ;;
    peer) ssh -o BatchMode=yes "$PEER" "$*" ;;
    peer-dpu) ssh -o BatchMode=yes "$PEER" "ssh -o BatchMode=yes $DPU $(printf %q "$*")" ;;
    esac
}
as_root() { # <machine> <command...>
    local machine=$1
    shift
    cat "$RIG_PW" - | on "$machine" "sudo -k -S -p '' bash -c $(printf %q "$*")"
}

# require_free <dpu|peer-dpu>...: ends the script when a proxy runs there. Ours end with their scripts, so it is
# somebody else's, and two measurements at once spoil each other.
require_free() {
    local machine theirs
    for machine in "$@"; do
        theirs=$(on "$machine" "pgrep -x -a linkerd2-proxy" </dev/null) || [ $? = 1 ] || { echo "cannot reach $machine" >&2; exit 1; }
        [ -z "$theirs" ] || { printf 'in use, a proxy runs on %s: %s\n' "$machine" "$theirs" >&2; exit 1; }
    done
}
