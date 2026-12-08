"""Build the experiment frontend against the controller's Go integration."""
from io import BytesIO
import shlex
import tarfile


BUILD = r'''
set -euo pipefail
app_home=$1
ob=$2
host_build=$3

go_bin=$(command -v go || true)
if [[ -z "$go_bin" ]]; then
    go_bin="$app_home/opt/go-go1.27.4/go/bin/go"
fi
if [[ ! -x "$go_bin" ]]; then
    echo 'Go toolchain unavailable on the OB frontend build host' >&2
    exit 1
fi

work=$(mktemp -d -t dpumesh-ob-frontend.XXXXXXXX)
trap 'rm -rf -- "$work"' EXIT
tar -xf - -C "$work"
mkdir -p "$work/build/lib"
ln -s "$host_build/lib/libdpumesh.so.6" "$work/build/lib/libdpumesh.so"

# Reuse cached dependency archives from the original OB builder when present.
# Go still verifies their checksums and writes only to this account's cache.
shared_proxy=/home/jukebox/go/pkg/mod/cache/download
if [[ -r "$shared_proxy" && -x "$shared_proxy" ]]; then
    export GOPROXY="file://$shared_proxy,${GOPROXY:-https://proxy.golang.org,direct}"
fi
export GOWORK="$work/go.work" CGO_ENABLED=1
cd "$work"
"$go_bin" work init "$ob/src/frontend" "$work/integrations/grpc/go"

cd "$ob/src/frontend"
build_options=(-tags dpumesh -o "$work/frontend")
if [[ -f "$work/frontend_timing.patch" ]]; then
    patch --batch --forward --fuzz=0 --output "$work/rpc.go" \
        "$PWD/rpc.go" "$work/frontend_timing.patch" >&2
    python3 -c 'import json, sys; json.dump({"Replace": {sys.argv[1]: sys.argv[2]}}, sys.stdout)' \
        "$PWD/rpc.go" "$work/rpc.go" > "$work/frontend-overlay.json"
    build_options+=(-overlay "$work/frontend-overlay.json")
fi
"$go_bin" build "${build_options[@]}" .
if ! "$go_bin" tool nm "$work/frontend" | awk '$3 == "dmeshgo/dmeshgrpc.applyScale" { found=1 } END { exit !found }'; then
    echo 'The newly built OB frontend is missing the DPUMesh SCALE handler' >&2
    exit 1
fi
cat "$work/frontend"
'''


def build_frontend(repo, remote, app_user, app_home, fork, host_build, *, timing_patch=None):
    module = repo / 'integrations/grpc/go'
    sources = [module / 'go.mod', module / 'go.sum']
    for directory in (module, module / 'dmeshgrpc'):
        sources.extend(path for path in directory.glob('*.go') if not path.name.endswith('_test.go'))
    sources.extend((repo / 'include/dpumesh').glob('*.h'))
    payload = BytesIO()
    with tarfile.open(fileobj=payload, mode='w', dereference=True) as archive:
        for path in sorted(sources):
            archive.add(path, arcname=path.relative_to(repo).as_posix())
        if timing_patch is not None:
            archive.add(timing_patch, arcname='frontend_timing.patch')
    as_app_user = '''
if [ "$(id -un)" != "$1" ]; then
    exec runuser -u "$1" -- "${@:2}"
fi
shift
exec "$@"
'''
    command = shlex.join(['/bin/bash', '-c', as_app_user, 'dpumesh-ob-build', app_user,
                          '/bin/bash', '-c', BUILD, 'frontend', app_home, fork, host_build])
    return remote('jet2', command, data=payload.getvalue(), timeout=600)
