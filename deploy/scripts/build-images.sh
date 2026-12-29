#!/bin/bash
# Builds the images of the controller, the DRA driver and the DPU's programs, and writes
# their names to build/images/names.yaml, as the chart takes them. Run on a host, with
# docker and DOCA. The proxy is compiled on a DPU, in ~/dpumesh-build there: that takes
# about half an hour the first time.
#
#   build-images.sh <ssh address of a DPU>
#
# An image is named after its content, so a build that changes nothing restarts nothing.
set -euo pipefail
dpu=${1:?the ssh address of a DPU}
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
context=build/images
rm -rf "$context"
mkdir -p "$context/dpu"

make -s lib examples
deploy/scripts/images/gather.sh host "$context/host"
git ls-files --cached --others --exclude-standard control | tar -cT - | tar -xC "$context"

git ls-files --recurse-submodules src deploy control linkerd2-proxy | tar -cT - |
    ssh -o BatchMode=yes "$dpu" 'mkdir -p dpumesh-build && tar -xC dpumesh-build'
ssh -o BatchMode=yes -o ServerAliveInterval=30 "$dpu" 'cd dpumesh-build && BUILD_JOBS=$(nproc) nice deploy/scripts/build-proxy.sh' >&2
ssh -o BatchMode=yes "$dpu" 'cd dpumesh-build && tree=$(mktemp -d) && trap "rm -rf $tree" EXIT &&
    deploy/scripts/images/gather.sh dpu "$tree" && tar -cC "$tree" .' | tar -xC "$context/dpu"

build() { # <image> <platform>
    docker build --quiet --provenance=false --platform "$2" --target "$1" -t "dpumesh-$1" \
        -f deploy/scripts/images/Dockerfile "$context" >/dev/null
    local id
    id=$(docker image inspect -f '{{.Id}}' "dpumesh-$1")
    id=${id#sha256:}
    docker tag "dpumesh-$1" "dpumesh-$1:${id:0:12}"
    echo "  $1: dpumesh-$1:${id:0:12}"
}
{
    echo "images:"
    build controller linux/amd64
    build host linux/amd64
    build dpu linux/arm64
} >"$context/names.yaml"
cat "$context/names.yaml"
