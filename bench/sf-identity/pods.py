#!/usr/bin/env python3
"""Print the fixture's workload objects: a ResourceClaimTemplate for one host SF
and unprivileged Pods that each get one.

The Pod spec names no device, host path or privilege. The DRA driver's CDI
edits give the container its SF's uverbs node, DPUMESH_DEV and read-only
mounts of the DOCA runtime and the DPUMesh build; CAP_IPC_LOCK covers memory
registration. Nothing the Pod sets says who it is: the DPU names it by its SF.
--restricted instead runs the Pod at the Pod Security "restricted" level
(non-root, no capability at all): the node's container runtime then has to
grant an unlimited memlock (containerd LimitMEMLOCK=infinity).
--channel requests the host agent's channel (dpumesh.io/channel, the
sealed-registration path of dpumeshd --native-channels) instead of an SF: the
device plugin then hands the PF's uverbs node, the runtime mounts and the
registration socket.

    pods.py server            # gRPC server (channel-bench) + Service
    pods.py client <ip:port>  # gRPC client: verified RPCs for a while, repeated
    --app hello               # the native hello example instead of gRPC
"""
import argparse
import json

NAMESPACE = "sf-bench"
LIBRARY_PATH = "/opt/dpumesh/lib:/opt/mellanox/doca/lib/x86_64-linux-gnu"


def pod(name, node, image, command, env, user, labels, restricted=False, channel=False):
    security = {"allowPrivilegeEscalation": False, "privileged": False,
                "capabilities": {"drop": ["ALL"], "add": ["IPC_LOCK"]}}
    if restricted:
        security = {"allowPrivilegeEscalation": False, "privileged": False,
                    "runAsNonRoot": True, "capabilities": {"drop": ["ALL"]},
                    "seccompProfile": {"type": "RuntimeDefault"}}
        user = 1002 if user is None else user
    if user is not None:
        security["runAsUser"] = user
    return {
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "namespace": NAMESPACE, "labels": labels},
        "spec": {
            "nodeSelector": {"kubernetes.io/hostname": node},
            "restartPolicy": "Never", "automountServiceAccountToken": False,
            "terminationGracePeriodSeconds": 5,
            **({} if channel else
               {"resourceClaims": [{"name": "sf", "resourceClaimTemplateName": "sf"}]}),
            "containers": [{
                "name": "app", "image": image, "imagePullPolicy": "Never",
                "command": ["/bin/sh", "-c", command],
                "env": [{"name": "DPUMESH_POD_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}}},
                        {"name": "LD_LIBRARY_PATH", "value": LIBRARY_PATH}] +
                       [{"name": k, "value": v} for k, v in env.items()],
                "resources": ({"requests": {"dpumesh.io/channel": 1}, "limits": {"dpumesh.io/channel": 1}}
                              if channel else {"claims": [{"name": "sf"}]}),
                "securityContext": security,
            }],
        },
    }


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("role", choices=["server", "client"])
    p.add_argument("target", nargs="?", help="client: the server's ip:port")
    p.add_argument("--name")
    p.add_argument("--node", default="jet2")
    p.add_argument("--image", default="dpumesh-sf-app:1")
    p.add_argument("--user", type=int, default=None, help="runAsUser (default: the image's)")
    p.add_argument("--app", choices=["grpc", "hello"], default="grpc")
    p.add_argument("--channel", action="store_true",
                   help="the host agent's channel resource instead of a DRA-allocated SF")
    p.add_argument("--restricted", action="store_true",
                   help="Pod Security restricted: non-root, no capability (needs the node's unlimited memlock)")
    a = p.parse_args()
    namespace = {"name": NAMESPACE}
    if a.restricted:   # the API server itself refuses any Pod above that level
        namespace["labels"] = {"pod-security.kubernetes.io/enforce": "restricted"}
    items = [{"apiVersion": "v1", "kind": "Namespace", "metadata": namespace},
             {"apiVersion": "resource.k8s.io/v1", "kind": "ResourceClaimTemplate",
              "metadata": {"name": "sf", "namespace": NAMESPACE},
              "spec": {"spec": {"devices": {"requests": [
                  {"name": "sf", "exactly": {"deviceClassName": "sf.dpumesh.io"}}]}}}}]
    port = 50051 if a.app == "grpc" else 9095
    if a.role == "server":
        name = a.name or "sf-server"
        serve = ("exec /opt/dpumesh/bin/channel-bench -mode server" if a.app == "grpc"
                 else "exec /opt/dpumesh/bin/hello_dpumesh_server")
        items.append(pod(name, a.node, a.image,
                         f'export DPUMESH_SERVICE="$DPUMESH_POD_IP:{port}"; {serve}',
                         {"DPUMESH_SERVICE_NAME": "sf-server"} if a.channel else {},
                         a.user, {"app": "sf-server"}, a.restricted, a.channel))
        items.append({"apiVersion": "v1", "kind": "Service",
                      "metadata": {"name": "sf-server", "namespace": NAMESPACE},
                      "spec": {"selector": {"app": "sf-server"},
                               "ports": [{"port": port, "targetPort": port}]}})
    else:
        if not a.target:
            p.error("client needs the server's ip:port")
        name = a.name or "sf-client"
        ip, _, tport = a.target.partition(":")
        if a.app == "grpc":
            run = ("while true; do /opt/dpumesh/bin/channel-bench -mode client -warmup 1s "
                   "-duration 5s -concurrency 8 -timeout 30s; sleep 2; done")
            env = {"DPUMESH_SERVICE_IP": ip, "DPUMESH_SERVICE_PORT": tport or str(port)}
        else:
            run = f'while true; do /opt/dpumesh/bin/hello_dpumesh {a.target} "hello from $HOSTNAME"; sleep 2; done'
            env = {}
        items.append(pod(name, a.node, a.image, run, env, a.user, {"app": "sf-client"}, a.restricted,
                         a.channel))
    print(json.dumps({"apiVersion": "v1", "kind": "List", "items": items}, indent=1))


if __name__ == "__main__":
    main()
