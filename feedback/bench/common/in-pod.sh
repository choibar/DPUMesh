#!/bin/sh
# In a container that sees the node at /host: runs a program of the node as an ordinary user, with this Pod's channel.
#   in-pod.sh <path for the channel's socket on the node> <uid:gid> <program> [arguments]
socket=$1 user=$2
shift 2
if ! grep -q " /host$socket " /proc/mounts; then
    mkdir -p "$(dirname "/host$socket")" && touch "/host$socket" && mount --bind /run/dpumesh/channel.sock "/host$socket" || exit 1
fi
ulimit -l unlimited
exec chroot /host env DPUMESH_REGISTRATION_SOCKET="$socket" setpriv --reuid "${user%:*}" --regid "${user#*:}" --init-groups "$@"
