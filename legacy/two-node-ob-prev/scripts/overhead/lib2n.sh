# lib2n.sh: sourced by run_2n.sh, mesh2n.sh and prep2n.sh. The two measured nodes and how to reach them.
#   NODE_A   the node these scripts run on (jet2): root through HELPERS/sudo2, as in every earlier run
#   NODE_B   the other node (jet1): NB CMD runs CMD there (HELPERS/j1); nb_root runs the shell script on its
#            stdin there as root, the way the one-node chains do (dsb/node.sh jet1_root): the sudo password
#            is the first line sent, from HELPERS/.pw (a file of the session, mode 600, removed when the chain
#            ends). NB_ROOT=program replaces that (a program that runs its stdin as root on NODE_B).
NODE_A=${NODE_A:-jet2}
NODE_B=${NODE_B:-jet1}
NIC_A=${NIC_A:-ens4f0np0}
NIC_B=${NIC_B:-ens4f0np0}
SUDO=${HELPERS:?}/sudo2
NB=${NB:-$HELPERS/j1}
NB_ROOT=${NB_ROOT:-}
nb_root() {
    if [ -n "$NB_ROOT" ]; then "$NB_ROOT"; return; fi
    [ -s "$HELPERS/.pw" ] || { echo "no $HELPERS/.pw" >&2; return 1; }
    { cat "$HELPERS/.pw"; echo; cat; } | "$NB" 'read -r PW; S=$(cat); echo "$PW" | sudo -S -p "" bash -c "$S"'
}
OV2N=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
export NODE_A NODE_B NIC_A NIC_B NB

dev_of() { if [ "$1" = "$NODE_A" ]; then echo "$NIC_A"; else echo "$NIC_B"; fi; }

on_node() {     # on_node NODE CMD [ARGS]: node2n.sh CMD ARGS as root on NODE
    local n=$1; shift
    if [ "$n" = "$NODE_A" ]; then
        "$SUDO" bash "$OV2N/node2n.sh" "$@"
    else
        { printf 'set -- %s\n' "$(printf '%q ' "$@")"; cat "$OV2N/node2n.sh"; } | nb_root
    fi
}
