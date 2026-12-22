"""Which Pod a process may register as, and the record that names it to the DPU.

Pure rules over Kubernetes objects. Readiness governs routing, not eligibility.
"""

from __future__ import annotations

import dataclasses
import re
import socket
import struct
import time
from typing import Any

# The extended resource whose allocation gives a container one channel slot.
CHANNEL_RESOURCE = "dpumesh.io/channel"

# struct dmesh_workload_identity (src/transport/control/local_registration_protocol.h).
IDENTITY_RECORD = struct.Struct("<BB2xQQ32sIQ16s64s254s64s64s254s254s254s65s64s16s")
IDENTITY_TYPE = 1
IDENTITY_VERSION = 1
IDENTITY_TTL_SECONDS = 30
assert IDENTITY_RECORD.size == 1433

SERVICE_NAME_RE = re.compile(r"[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?")

KubernetesObject = dict[str, Any]


class IdentityError(RuntimeError):
    pass


class IdentityNotReady(IdentityError):
    """Kubelet has not published the new container's running status yet."""


@dataclasses.dataclass(frozen=True)
class Workload:
    """A process that asks to be registered: what the kernel says of it, and the
    channel slot it asked through. Only `service_name` is its own word."""

    pod_uid: str
    container_id: str
    service_name: str
    slot_number: int
    device_id: str
    generation: int


def is_ipv4(address: str) -> bool:
    try:
        packed = socket.inet_pton(socket.AF_INET, address)
    except OSError:
        return False
    return socket.inet_ntop(socket.AF_INET, packed) == address


def channel_container(pod: KubernetesObject) -> KubernetesObject:
    """The one container of the Pod that is allocated a channel."""

    def is_one(value: Any) -> bool:
        return value == 1 or value == "1"

    containers = []
    for container in pod.get("spec", {}).get("containers") or []:
        resources = container.get("resources") or {}
        request = (resources.get("requests") or {}).get(CHANNEL_RESOURCE)
        limit = (resources.get("limits") or {}).get(CHANNEL_RESOURCE)
        if is_one(request) and is_one(limit):
            containers.append(container)
        elif request is not None or limit is not None:
            raise IdentityError(f"{CHANNEL_RESOURCE} request and limit must both equal 1")
    if len(containers) != 1:
        raise IdentityError(f"exactly one regular container must request {CHANNEL_RESOURCE}=1")
    return containers[0]


def mounts_service_account_token(pod: KubernetesObject) -> bool:
    spec = pod.get("spec", {}) or {}
    return spec.get("automountServiceAccountToken") is not False or any(
        "serviceAccountToken" in source
        for volume in spec.get("volumes") or []
        for source in (volume.get("projected") or {}).get("sources") or []
    )


def running_container_id(pod: KubernetesObject, container_name: str) -> str:
    container_ids = []
    for status in pod.get("status", {}).get("containerStatuses") or []:
        if status.get("name") != container_name or "running" not in (status.get("state") or {}):
            continue
        container_id = str(status.get("containerID") or "").partition("://")[2]
        if container_id:
            container_ids.append(container_id)
    if not container_ids:
        raise IdentityNotReady("target container has no running container ID yet")
    if len(container_ids) != 1:
        raise IdentityError("target container has no unique running container ID")
    return container_ids[0]


def authorize_service(
    service_name: str, pod: KubernetesObject, services: list[KubernetesObject]
) -> None:
    """A Pod may speak for a Service that selects it and has a dialable address."""
    metadata = pod.get("metadata", {}) or {}
    qualified_name = f"{metadata.get('namespace')}/{service_name}"
    candidates = [
        service
        for service in services
        if service.get("metadata", {}).get("namespace") == metadata.get("namespace")
        and service.get("metadata", {}).get("name") == service_name
    ]
    if len(candidates) != 1:
        raise IdentityError(f"Service {qualified_name} is not unique")
    spec = candidates[0].get("spec", {}) or {}
    labels = metadata.get("labels") or {}
    selector = spec.get("selector") or {}
    if not selector or any(labels.get(key) != value for key, value in selector.items()):
        raise IdentityError(f"Pod is not a member of {qualified_name}")
    ports = spec.get("ports") or [{}]
    port = ports[0].get("port")
    if (
        not is_ipv4(str(spec.get("clusterIP") or ""))
        or not isinstance(port, int)
        or not 0 < port < 65536
    ):
        raise IdentityError(f"Service {qualified_name} has no usable address")


def authorize_workload(
    workload: Workload,
    node_name: str,
    pods: list[KubernetesObject],
    services: list[KubernetesObject],
) -> tuple[KubernetesObject, KubernetesObject]:
    """The Pod and container `workload` runs in, if it may register."""
    matches = [pod for pod in pods if pod.get("metadata", {}).get("uid") == workload.pod_uid]
    if len(matches) != 1:
        raise IdentityError(f"Pod UID resolved to {len(matches)} snapshot objects")
    pod = matches[0]
    if (pod.get("metadata", {}) or {}).get("deletionTimestamp"):
        raise IdentityError("terminating Pod cannot be registered")
    if (pod.get("spec", {}) or {}).get("nodeName") != node_name:
        raise IdentityError("Pod is assigned to another node")
    if mounts_service_account_token(pod):
        raise IdentityError("workload ServiceAccount token must not be mounted")
    container = channel_container(pod)
    if running_container_id(pod, str(container.get("name") or "")) != workload.container_id:
        raise IdentityError("kernel container ID does not match the resource target")
    if workload.service_name:
        authorize_service(workload.service_name, pod, services)
    if not is_ipv4(str(pod.get("status", {}).get("podIP") or "")):
        raise IdentityError("Pod has no canonical IPv4 address")
    return pod, container


def fixed_text(value: str, size: int, field: str, may_be_empty: bool = False) -> bytes:
    """`value` as a zero-padded, zero-terminated ASCII field of `size` bytes."""
    try:
        encoded = value.encode("ascii")
    except UnicodeEncodeError as exc:
        raise IdentityError(f"{field} is not ASCII") from exc
    if (not encoded and not may_be_empty) or len(encoded) >= size or b"\0" in encoded:
        raise IdentityError(f"{field} does not fit canonical field size {size}")
    return encoded.ljust(size, b"\0")


def identity_record(
    workload: Workload,
    pod: KubernetesObject,
    container: KubernetesObject,
    *,
    cluster_id: str,
    node_name: str,
    connection_nonce: bytes,
    daemon_incarnation: bytes,
) -> bytes:
    """The canonical record the DPU stores for one connection."""
    now = int(time.time())
    metadata = pod["metadata"]
    service_account = pod["spec"].get("serviceAccountName", "default")
    return IDENTITY_RECORD.pack(
        IDENTITY_TYPE,
        IDENTITY_VERSION,
        now,
        now + IDENTITY_TTL_SECONDS,
        connection_nonce,
        workload.slot_number,
        workload.generation,
        daemon_incarnation,
        fixed_text(cluster_id, 64, "cluster"),
        fixed_text(node_name, 254, "node"),
        fixed_text(workload.pod_uid, 64, "Pod UID"),
        fixed_text(metadata["namespace"], 64, "namespace"),
        fixed_text(metadata["name"], 254, "Pod name"),
        fixed_text(service_account, 254, "ServiceAccount"),
        fixed_text(container["name"], 254, "container name"),
        fixed_text(workload.container_id, 65, "container ID"),
        fixed_text(workload.service_name, 64, "Service", may_be_empty=True),
        fixed_text(pod["status"]["podIP"], 16, "Pod IP"),
    )
