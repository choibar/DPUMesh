"""vfinit.py: the vf-wait init container of the strawman's dedicated-VF path (vfpath.py), importable by the manifest makers
without the harness. It waits until the pod's VF carries the ready mark (host-vf.sh ready), so the app starts only once its
routes to the DPU and the DPU's switch rules exist."""
import json

INIT = {'name': 'vf-wait', 'image': 'docker.io/library/redis:alpine', 'imagePullPolicy': 'IfNotPresent',
        'command': ['sh', '-c', 'until grep -qs dmesh-ready /sys/class/net/*/ifalias; do sleep 0.2; done'],
        'resources': {'requests': {'cpu': '10m', 'memory': '16Mi'}}}


def add_init(podspec):
    """the vf-wait init container first in a pod spec"""
    podspec.setdefault('initContainers', []).insert(0, json.loads(json.dumps(INIT)))


# Linkerd as is per pod (vfpath.py STRAWMAN_PERPOD): Linkerd's destination controller serves a pod labelled
# linkerd.io/control-plane-ns as meshed (mTLS identity, HTTP/2 hints) only if the pod has a `linkerd-proxy` container whose
# environment names the proxy's inbound, admin and control ports; without it the pod's endpoints are dropped ("failed to
# read pod meta ports"). The pod's real proxy runs on the DPU, so this container only carries that environment and sleeps.
PROXY_STUB = {'name': 'linkerd-proxy', 'image': 'docker.io/library/redis:alpine', 'imagePullPolicy': 'IfNotPresent',
              'command': ['sh', '-c', 'exec sleep infinity'],
              'env': [{'name': 'LINKERD2_PROXY_INBOUND_LISTEN_ADDR', 'value': '0.0.0.0:4143'},
                      {'name': 'LINKERD2_PROXY_ADMIN_LISTEN_ADDR', 'value': '0.0.0.0:4191'},
                      {'name': 'LINKERD2_PROXY_CONTROL_LISTEN_ADDR', 'value': '0.0.0.0:4190'}],
              'resources': {'requests': {'cpu': '1m', 'memory': '8Mi'}}}


def add_proxy_stub(podspec):
    """the linkerd-proxy placeholder last in a pod spec (per-pod Linkerd as is on the DPU)"""
    podspec['containers'].append(json.loads(json.dumps(PROXY_STUB)))
