#!/usr/bin/env python3
"""Print the fixture's Pods, each with one host SF, and what they need.

    pods.py server            # gRPC server (channel-bench) and its Service
    pods.py client <ip:port>  # gRPC client: verified RPCs for a while, repeated
    --app hello               # the native hello example instead of gRPC

The Pod spec names no device, host path or privilege. The DRA driver gives the
container its SF's uverbs node, DPUMESH_DEV and read-only mounts of the DOCA
runtime and the DPUMesh build. Nothing the Pod sets says who it is: the DPU
names it by its SF.
"""

import argparse
import json

NAMESPACE = "sf-bench"
RUNTIME = "/opt/dpumesh"
LIBRARY_PATH = f"{RUNTIME}/lib:/opt/mellanox/doca/lib/x86_64-linux-gnu"
PORTS = {"grpc": 50051, "hello": 9095}

# What Linkerd needs (design/LINKERD.md): it knows only Pods with the label, and
# must not expect a sidecar on the ports the Pods serve.
LINKERD_LABELS = {"linkerd.io/control-plane-ns": "linkerd"}
LINKERD_ANNOTATIONS = {
    "config.linkerd.io/skip-inbound-ports": ",".join(map(str, PORTS.values()))
}


def namespace(is_restricted):
    metadata = {"name": NAMESPACE}
    if is_restricted:  # the API server refuses any Pod above that level
        metadata["labels"] = {"pod-security.kubernetes.io/enforce": "restricted"}
    return {"apiVersion": "v1", "kind": "Namespace", "metadata": metadata}


def claim_template():
    request = {"name": "sf", "exactly": {"deviceClassName": "sf.dpumesh.io"}}
    return {
        "apiVersion": "resource.k8s.io/v1",
        "kind": "ResourceClaimTemplate",
        "metadata": {"name": "sf", "namespace": NAMESPACE},
        "spec": {"spec": {"devices": {"requests": [request]}}},
    }


def service(name, port):
    return {
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {"name": name, "namespace": NAMESPACE},
        "spec": {"selector": {"app": name}, "ports": [{"port": port, "targetPort": port}]},
    }


def security_context(args):
    context = {
        "allowPrivilegeEscalation": False,
        "privileged": False,
        "capabilities": {"drop": ["ALL"], "add": ["IPC_LOCK"]},  # to register memory
    }
    user = args.user
    if args.restricted:
        context["capabilities"] = {"drop": ["ALL"]}
        context["runAsNonRoot"] = True
        context["seccompProfile"] = {"type": "RuntimeDefault"}
        user = 1002 if user is None else user
    if user is not None:
        context["runAsUser"] = user
    return context


def pod(name, app, script, env, args):
    pod_ip = {"fieldRef": {"fieldPath": "status.podIP"}}
    container = {
        "name": "app",
        "image": args.image,
        "imagePullPolicy": "IfNotPresent",
        "command": ["/bin/sh", "-c", script],
        "env": [
            {"name": "DPUMESH_POD_IP", "valueFrom": pod_ip},
            {"name": "LD_LIBRARY_PATH", "value": LIBRARY_PATH},
            *({"name": k, "value": v} for k, v in env.items()),
        ],
        "securityContext": security_context(args),
    }
    spec = {
        "nodeSelector": {"kubernetes.io/hostname": args.node},
        "restartPolicy": "Never",
        "automountServiceAccountToken": False,
        "terminationGracePeriodSeconds": 5,
        "containers": [container],
    }
    if args.channel:
        channel = {"dpumesh.io/channel": 1}
        container["resources"] = {"requests": channel, "limits": channel}
    else:
        container["resources"] = {"claims": [{"name": "sf"}]}
        spec["resourceClaims"] = [{"name": "sf", "resourceClaimTemplateName": "sf"}]
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": name,
            "namespace": NAMESPACE,
            "labels": {"app": app, **LINKERD_LABELS},
            "annotations": LINKERD_ANNOTATIONS,
        },
        "spec": spec,
    }


def server(args):
    port = PORTS[args.app]
    program = "channel-bench -mode server" if args.app == "grpc" else "hello_dpumesh_server"
    script = f'export DPUMESH_SERVICE="$DPUMESH_POD_IP:{port}"; exec {RUNTIME}/bin/{program}'
    env = {"DPUMESH_SERVICE_NAME": "sf-server"} if args.channel else {}
    return [
        pod(args.name or "sf-server", "sf-server", script, env, args),
        service("sf-server", port),
    ]


def client(args):
    if args.app == "grpc":
        ip, _, port = args.target.partition(":")
        env = {"DPUMESH_SERVICE_IP": ip, "DPUMESH_SERVICE_PORT": port or str(PORTS["grpc"])}
        call = "channel-bench -mode client -warmup 1s -duration 5s -concurrency 8 -timeout 30s"
    else:
        env = {}
        call = f'hello_dpumesh {args.target} "hello from $HOSTNAME"'
    script = f"while true; do {RUNTIME}/bin/{call}; sleep 2; done"
    return [pod(args.name or "sf-client", "sf-client", script, env, args)]


def main():
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("role", choices=["server", "client"])
    p.add_argument("target", nargs="?", help="client: the server's ip:port")
    p.add_argument("--name")
    p.add_argument("--node", default="jet2")
    p.add_argument("--image", default="ubuntu:24.04")
    p.add_argument("--user", type=int, help="runAsUser (default: the image's)")
    p.add_argument("--app", choices=["grpc", "hello"], default="grpc")
    p.add_argument(
        "--channel",
        action="store_true",
        help="serve over the PF, registered by the host agent (dpumesh.io/channel), not an SF",
    )
    p.add_argument(
        "--restricted",
        action="store_true",
        help="Pod Security restricted: non-root, no capability. The node's container "
        "runtime must grant an unlimited memlock (containerd LimitMEMLOCK=infinity)",
    )
    args = p.parse_args()
    if args.role == "client" and not args.target:
        p.error("client needs the server's ip:port")
    items = [namespace(args.restricted), claim_template()]
    items += server(args) if args.role == "server" else client(args)
    print(json.dumps({"apiVersion": "v1", "kind": "List", "items": items}, indent=1))


if __name__ == "__main__":
    main()
