#!/usr/bin/env python3
"""Print the client and server Pods of the two-node fixture and their Services.

The node's device plugin (dpumesh.io/channel) lets each Pod register. The client
only sleeps: measure.py starts channel-bench in it. The server listens on its own
Pod address, so what it registers does not depend on a Service address.
"""

import argparse
import json

NATIVE = "/opt/native"  # the DPUMesh build in the container
SDK = "/opt/mellanox"
VERBS = "/dev/infiniband"
PORT = 50051

CLIENT = "exec sleep infinity"
SERVER = (
    f'export DPUMESH_SERVICE="$DPUMESH_POD_IP:{PORT}"; '
    f'exec taskset -c "$HOST_CPUS" {NATIVE}/bin/channel-bench -mode server'
)


def pod(name, node, script, args):
    env = {
        "DPUMESH_PCI_ADDR": args.host_pci,
        "DPUMESH_SERVER": "DPUMesh0",
        "DPUMESH_SERVICE_NAME": name,
        "DPUMESH_BACKEND_MAX": "16",
        "LD_LIBRARY_PATH": f"{NATIVE}/lib:{SDK}/doca/lib/x86_64-linux-gnu:{SDK}/flexio/lib",
        "HOST_CPUS": args.host_cpus,
        "GOMAXPROCS": "8",
    }
    pod_ip = {"fieldRef": {"fieldPath": "status.podIP"}}
    container = {
        "name": "app",
        "image": args.image,
        "imagePullPolicy": "Never",
        "command": ["/bin/bash", "-ec", script],
        "env": [{"name": k, "value": v} for k, v in env.items()]
        + [{"name": "DPUMESH_POD_IP", "valueFrom": pod_ip}],
        "resources": {
            "requests": {"dpumesh.io/channel": 1},
            "limits": {"dpumesh.io/channel": 1, "memory": "4Gi"},
        },
    }
    spec = {
        "nodeName": node,
        "restartPolicy": "Never",
        "automountServiceAccountToken": False,
        "containers": [container],
    }
    if args.unprivileged:
        container["securityContext"] = {
            "privileged": False,
            "allowPrivilegeEscalation": False,
            "capabilities": {"drop": ["ALL"], "add": ["IPC_LOCK"]},
        }
    else:
        mounts = {"native": (args.host_path, NATIVE), "sdk": (SDK, SDK), "verbs": (VERBS, VERBS)}
        container["securityContext"] = {"privileged": True, "runAsUser": 0}
        container["volumeMounts"] = [
            {"name": volume, "mountPath": path, "readOnly": volume != "verbs"}
            for volume, (_, path) in mounts.items()
        ]
        spec["volumes"] = [
            {"name": volume, "hostPath": {"path": path, "type": "Directory"}}
            for volume, (path, _) in mounts.items()
        ]
    metadata = {
        "name": name,
        "namespace": args.namespace,
        "labels": {"app": name},
        "annotations": {"linkerd.io/inject": "disabled"},
    }
    return {"apiVersion": "v1", "kind": "Pod", "metadata": metadata, "spec": spec}


def service(name, namespace):
    """Registration needs the Pod to be a member of its Service, the client's too."""
    return {
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {"name": name, "namespace": namespace},
        "spec": {"selector": {"app": name}, "ports": [{"port": PORT, "targetPort": PORT}]},
    }


def objects(args):
    items = [{"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": args.namespace}}]
    for name, node, script in (
        ("native-peer-client", args.client_node, CLIENT),
        ("native-peer-server", args.server_node, SERVER),
    ):
        items += [pod(name, node, script, args), service(name, args.namespace)]
    return {"apiVersion": "v1", "kind": "List", "items": items}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--namespace", default="dpumesh-native-peer")
    p.add_argument("--client-node", required=True)
    p.add_argument("--server-node", required=True)
    p.add_argument("--image", required=True)
    p.add_argument("--host-path", default="/opt/dpumesh-native-migration")
    p.add_argument("--host-pci", required=True)
    p.add_argument("--host-cpus", default="4-11")
    p.add_argument(
        "--unprivileged",
        action="store_true",
        help="no privilege and no host path: dpumeshd supplies the device and the libraries "
        f"(--library-mount <build>:{NATIVE} --library-mount {SDK})",
    )
    print(json.dumps(objects(p.parse_args()), indent=2))


if __name__ == "__main__":
    main()
