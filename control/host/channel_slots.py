"""The host's channel slots, and the kubelet device plugin that hands one to
each container: its registration socket, the Comch function's device node and
the runtime libraries, so the Pod needs no privilege and no host path."""

from __future__ import annotations

import os
import stat
import sys
import threading
from concurrent import futures
from pathlib import Path
from typing import Iterator

import grpc

from control.host.deviceplugin.v1beta1 import api_pb2, api_pb2_grpc
from control.host.workload_identity import CHANNEL_RESOURCE

PLUGIN_API_VERSION = "v1beta1"
PLUGIN_ENDPOINT = "dpumesh.sock"
CONTAINER_SOCKET = "/run/dpumesh/channel.sock"
MAX_SLOTS = 127


class Slot:
    def __init__(self, number: int, directory: Path) -> None:
        self.number = number
        self.device_id = f"channel-{number:03d}"
        self.socket_path = directory / f"{self.device_id}.sock"
        self.generation = 0  # counts the processes that asked to register through it


class SlotRegistry:
    """The slots, usable only while the DPU has current feeds and answers on its
    control session."""

    def __init__(self, count: int, directory: Path) -> None:
        self.slots = [Slot(number, directory) for number in range(count)]
        self.is_feed_ready = False
        self.is_control_ready = False
        self.changed = threading.Condition()

    @property
    def is_ready(self) -> bool:
        return self.is_feed_ready and self.is_control_ready

    def set_feed_ready(self, is_ready: bool) -> None:
        with self.changed:
            self.is_feed_ready = is_ready
            self.changed.notify_all()

    def set_control_ready(self, is_ready: bool) -> None:
        with self.changed:
            self.is_control_ready = is_ready
            self.changed.notify_all()

    def devices(self) -> list[api_pb2.Device]:
        """A slot waiting for the DPU to release its last session stays healthy:
        kubelet owns the allocation, and an unhealthy one would churn Pods."""
        health = "Healthy" if self.is_ready else "Unhealthy"
        return [api_pb2.Device(ID=slot.device_id, health=health) for slot in self.slots]


def comch_device_nodes(pci_address: str) -> list[str]:
    """The uverbs node of the Comch function a native channel opens."""
    if not pci_address:
        return []
    if pci_address.count(":") != 2:
        pci_address = f"0000:{pci_address}"
    nodes = list(Path(f"/sys/bus/pci/devices/{pci_address}/infiniband_verbs").glob("uverbs*"))
    if len(nodes) != 1:
        raise RuntimeError(f"no single uverbs device for {pci_address}")
    return [f"/dev/infiniband/{nodes[0].name}"]


class DevicePlugin(api_pb2_grpc.DevicePluginServicer):
    def __init__(
        self, registry: SlotRegistry, pci_address: str, library_mounts: list[tuple[str, str]]
    ) -> None:
        self.registry = registry
        self.environment = {"DPUMESH_REGISTRATION_SOCKET": CONTAINER_SOCKET}
        if pci_address:
            self.environment["DPUMESH_PCI_ADDR"] = pci_address
        self.library_mounts = [
            api_pb2.Mount(host_path=host_path, container_path=container_path, read_only=True)
            for host_path, container_path in library_mounts
        ]
        self.device_nodes = [
            api_pb2.DeviceSpec(host_path=node, container_path=node, permissions="rw")
            for node in comch_device_nodes(pci_address)
        ]

    def GetDevicePluginOptions(self, request, context):  # noqa: N802
        return api_pb2.DevicePluginOptions()

    def ListAndWatch(
        self, request, context
    ) -> Iterator[api_pb2.ListAndWatchResponse]:  # noqa: N802
        while context.is_active():
            yield api_pb2.ListAndWatchResponse(devices=self.registry.devices())
            with self.registry.changed:
                self.registry.changed.wait(timeout=10.0)

    def Allocate(self, request, context):  # noqa: N802
        try:
            responses = [
                self._allocate_container(list(allocation.devices_ids))
                for allocation in request.container_requests
            ]
        except RuntimeError as exc:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        return api_pb2.AllocateResponse(container_responses=responses)

    def _allocate_container(self, device_ids: list[str]) -> api_pb2.ContainerAllocateResponse:
        if len(device_ids) != 1:
            raise RuntimeError("each target container must receive one channel")
        slots = [slot for slot in self.registry.slots if slot.device_id == device_ids[0]]
        if not slots:
            raise RuntimeError(f"unknown channel device {device_ids[0]!r}")
        if not self.registry.is_ready:
            raise RuntimeError(f"channel {device_ids[0]} is unhealthy")
        socket_mount = api_pb2.Mount(
            host_path=str(slots[0].socket_path), container_path=CONTAINER_SOCKET, read_only=True
        )
        return api_pb2.ContainerAllocateResponse(
            envs=self.environment,
            mounts=[socket_mount, *self.library_mounts],
            devices=self.device_nodes,
        )

    def GetPreferredAllocation(self, request, context):  # noqa: N802
        context.abort(grpc.StatusCode.UNIMPLEMENTED, "all DPUmesh channels are equivalent")

    def PreStartContainer(self, request, context):  # noqa: N802
        return api_pb2.PreStartContainerResponse()


class PluginServer:
    """Serves the device plugin and registers it again with every new kubelet."""

    def __init__(self, plugin: DevicePlugin, plugin_directory: Path, stop: threading.Event) -> None:
        self.plugin = plugin
        self.endpoint = plugin_directory / PLUGIN_ENDPOINT
        self.kubelet_socket = plugin_directory / "kubelet.sock"
        self.stop = stop
        self.server: grpc.Server | None = None

    def _kubelet_identity(self) -> tuple[int, int, int]:
        """Changes when kubelet restarts, which makes a new socket."""
        try:
            status = self.kubelet_socket.stat()
        except FileNotFoundError as exc:
            raise RuntimeError("kubelet Device Plugin socket is absent") from exc
        if not stat.S_ISSOCK(status.st_mode):
            raise RuntimeError("kubelet Device Plugin endpoint is not a socket")
        return status.st_dev, status.st_ino, status.st_ctime_ns

    def _start_server(self) -> None:
        self.endpoint.unlink(missing_ok=True)
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
        api_pb2_grpc.add_DevicePluginServicer_to_server(self.plugin, server)
        if server.add_insecure_port(f"unix://{self.endpoint}") != 1:
            raise RuntimeError("cannot bind Device Plugin endpoint")
        server.start()
        os.chmod(self.endpoint, 0o600)
        self.server = server

    def _stop_server(self) -> None:
        if self.server is not None:
            self.server.stop(0).wait(2.0)

    def _register(self) -> tuple[int, int, int]:
        """The identity of the kubelet that accepted the registration."""
        identity = self._kubelet_identity()
        with grpc.insecure_channel(f"unix://{self.kubelet_socket}") as channel:
            grpc.channel_ready_future(channel).result(timeout=5.0)
            api_pb2_grpc.RegistrationStub(channel).Register(
                api_pb2.RegisterRequest(
                    version=PLUGIN_API_VERSION,
                    endpoint=PLUGIN_ENDPOINT,
                    resource_name=CHANNEL_RESOURCE,
                    options=api_pb2.DevicePluginOptions(),
                ),
                timeout=5.0,
            )
        if self._kubelet_identity() != identity:
            raise RuntimeError("kubelet restarted during Device Plugin registration")
        return identity

    def run(self) -> None:
        self.endpoint.parent.mkdir(parents=True, exist_ok=True)
        retry_seconds = 0.02
        registered_kubelet = None
        while not self.stop.is_set():
            try:
                if self.server is None or not self.endpoint.exists():
                    self._stop_server()
                    self._start_server()
                    registered_kubelet = None
                if registered_kubelet != self._kubelet_identity():
                    registered_kubelet = self._register()
                    print(f"dpumeshd: registered {CHANNEL_RESOURCE} with kubelet", flush=True)
                    retry_seconds = 0.02
                # Kubelet removes every Device Plugin socket on restart. Poll
                # fast enough to re-register before its first Pod admission
                # reconciliation; this thread is otherwise idle.
                self.stop.wait(0.02)
            except Exception as exc:
                registered_kubelet = None
                print(
                    f"dpumeshd: Device Plugin registration failed: {exc}",
                    file=sys.stderr,
                    flush=True,
                )
                self.stop.wait(retry_seconds)
                retry_seconds = min(retry_seconds * 2.0, 0.5)

    def close(self) -> None:
        self._stop_server()
        self.endpoint.unlink(missing_ok=True)
