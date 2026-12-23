"""Registers the Host processes that connect through a channel slot's socket.

A process sends the nonce of its Comch connection and the Service it speaks for,
and gets back its Pod's identity, sealed for that connection. What the process
is comes from the kernel, never from what it sends. It then holds the socket
open for as long as its session lives; no other message crosses it.
"""

from __future__ import annotations

import dataclasses
import os
import re
import secrets
import socket
import stat
import struct
import sys
import threading
import time
from pathlib import Path
from typing import TYPE_CHECKING

from control.host.workload_identity import SERVICE_NAME_RE, IdentityNotReady, Workload

if TYPE_CHECKING:
    from control.host.channel_slots import Slot, SlotRegistry
    from control.host.dpu_control import DPUControl
    from control.host.workload_verifier import WorkloadVerifier

# The request of src/transport/host/registration_client.c: magic, nonce, Service.
REQUEST = struct.Struct("<8s32s64s")
REQUEST_MAGIC = b"DMNATIV1"
# How long a process may wait for kubelet to publish its container.
STARTUP_WAIT_SECONDS = 5.0

PEER_CREDENTIALS = struct.Struct("3i")  # struct ucred: pid, uid, gid
POD_UID_RE = re.compile(
    r"[0-9a-f]{8}[-_][0-9a-f]{4}[-_][0-9a-f]{4}[-_][0-9a-f]{4}[-_][0-9a-f]{12}", re.IGNORECASE
)
CONTAINER_ID_RE = re.compile(
    r"(?:cri-containerd|crio|docker)-([0-9a-f]{64})(?:\.scope)?(?:/|$)", re.IGNORECASE
)


@dataclasses.dataclass(frozen=True)
class PeerProcess:
    pid: int
    start_time: str
    pod_uid: str
    container_id: str


def process_start_time(pid: int) -> str:
    """With the PID, names one process for good: a recycled PID starts later."""
    try:
        status = Path(f"/proc/{pid}/stat").read_text(encoding="ascii")
    except (OSError, UnicodeDecodeError) as exc:
        raise RuntimeError(f"cannot read process {pid} start time") from exc
    fields = status.rpartition(")")[2].split()
    if len(fields) < 20:
        raise RuntimeError(f"malformed process {pid} stat")
    return fields[19]


def parse_cgroup_identity(cgroups: str) -> tuple[str, str]:
    """The Pod UID and container ID in a /proc/<pid>/cgroup document."""
    unified = next((line for line in cgroups.splitlines() if line.startswith("0::")), "")
    if "kubepods" not in unified:
        raise RuntimeError("peer is not in the Kubernetes cgroup-v2 tree")
    pod = POD_UID_RE.search(unified)
    container = CONTAINER_ID_RE.search(unified)
    if pod is None or container is None:
        raise RuntimeError("peer cgroup has no canonical Pod/container identity")
    return pod.group(0).replace("_", "-").lower(), container.group(1).lower()


def identify_peer(connection: socket.socket) -> PeerProcess:
    """The connected process and the Pod and container the kernel has it in."""
    credentials = connection.getsockopt(
        socket.SOL_SOCKET, socket.SO_PEERCRED, PEER_CREDENTIALS.size
    )
    pid, _uid, _gid = PEER_CREDENTIALS.unpack(credentials)
    start_time = process_start_time(pid)
    try:
        cgroups = Path(f"/proc/{pid}/cgroup").read_text(encoding="ascii")
    except (OSError, UnicodeDecodeError) as exc:
        raise RuntimeError(f"cannot read process {pid} cgroup") from exc
    if process_start_time(pid) != start_time:
        raise RuntimeError("peer PID was recycled while evidence was read")
    return PeerProcess(pid, start_time, *parse_cgroup_identity(cgroups))


def parse_request(packet: bytes) -> tuple[bytes, str]:
    """The connection nonce and the Service name ("" for none)."""
    if len(packet) != REQUEST.size:
        raise ValueError("invalid native registration request length")
    magic, nonce, service_field = REQUEST.unpack(packet)
    if magic != REQUEST_MAGIC or not any(nonce):
        raise ValueError("invalid native registration challenge")
    name, terminator, padding = service_field.partition(b"\0")
    if not terminator or any(padding):
        raise ValueError("noncanonical Service field")
    service_name = name.decode("ascii")
    if service_name and SERVICE_NAME_RE.fullmatch(service_name) is None:
        raise ValueError("invalid Service name")
    return nonce, service_name


def wait_identity_record(
    verifier: WorkloadVerifier,
    workload: Workload,
    nonce: bytes,
    stop: threading.Event,
    deadline: float,
) -> bytes:
    """Wait only for container startup; every attempt repeats authorization.

    A process can connect before kubelet publishes its running container ID.
    Never relax the ID/allocation check, or retry a permanent identity error.
    """
    while True:
        try:
            return verifier.identity_record(workload, nonce)
        except IdentityNotReady:
            remaining_seconds = deadline - time.monotonic()
            if remaining_seconds <= 0 or stop.wait(min(0.1, remaining_seconds)):
                raise


def bind_socket(path: Path) -> socket.socket:
    """Listen at `path`, replacing the socket an earlier daemon left there.

    A stopped daemon leaves its socket file in place, so that the container
    runtime never creates a directory at this mount source. The file is replaced
    only once the new socket listens.
    """
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{secrets.token_hex(4)}")
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    try:
        listener.bind(str(temporary))
        os.chown(temporary, 0, 0)
        os.chmod(temporary, 0o666)
        listener.listen(128)
        listener.settimeout(1.0)
        mode = path.lstat().st_mode if os.path.lexists(path) else stat.S_IFSOCK
        if stat.S_ISDIR(mode):
            path.rmdir()  # created by the runtime for an absent mount source; never a full one
        elif not stat.S_ISSOCK(mode):
            raise RuntimeError(f"refusing to replace non-socket path {path}")
        os.replace(temporary, path)
        return listener
    except Exception:
        listener.close()
        temporary.unlink(missing_ok=True)
        raise


class RegistrationServer:
    """One thread per slot, serving one process at a time."""

    def __init__(
        self,
        *,
        registry: SlotRegistry,
        verifier: WorkloadVerifier,
        control: DPUControl,
        request_timeout_seconds: float,
        stop: threading.Event,
    ) -> None:
        self.registry = registry
        self.verifier = verifier
        self.control = control
        self.request_timeout_seconds = request_timeout_seconds
        self.stop = stop
        self.listeners: list[socket.socket] = []

    def start(self) -> None:
        for slot in self.registry.slots:
            listener = bind_socket(slot.socket_path)
            self.listeners.append(listener)
            threading.Thread(target=self._serve_slot, args=(slot, listener), daemon=True).start()

    def close(self) -> None:
        for listener in self.listeners:
            listener.close()

    def _serve_slot(self, slot: Slot, listener: socket.socket) -> None:
        while not self.stop.is_set():
            try:
                connection, _ = listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            if self.registry.is_ready:
                slot.generation += 1
                self._serve_process(slot, connection)
            connection.close()

    def _serve_process(self, slot: Slot, connection: socket.socket) -> None:
        """Seal the process's identity, hold it until the session ends, then
        keep the slot until the DPU has released everything of it."""

        def log(message: object) -> None:
            print(f"dpumeshd: native {slot.device_id}: {message}", file=sys.stderr, flush=True)

        connection.settimeout(self.request_timeout_seconds)
        try:
            nonce, service_name = parse_request(connection.recv(REQUEST.size + 1))
            process = identify_peer(connection)
            workload = Workload(
                process.pod_uid,
                process.container_id,
                service_name,
                slot.number,
                slot.device_id,
                slot.generation,
            )
            deadline = time.monotonic() + STARTUP_WAIT_SECONDS
            record = wait_identity_record(self.verifier, workload, nonce, self.stop, deadline)
            if process_start_time(process.pid) != process.start_time:
                raise ValueError("process changed while verifying registration")
            assertion, control_session = self.control.seal(record)
        except Exception as error:
            log(error)
            return

        session = f"pod={workload.pod_uid} generation={workload.generation}"
        log(f"identity sealed {session}")
        try:
            if connection.send(assertion) != len(assertion):
                raise ValueError("incomplete native registration reply")
            self._hold_session(connection, process, workload, control_session)
        except Exception as error:
            log(error)
        connection.close()
        if self._retire(nonce):
            log(f"retirement confirmed {session}")

    def _hold_session(
        self,
        connection: socket.socket,
        process: PeerProcess,
        workload: Workload,
        control_session: bytes,
    ) -> None:
        """Return when the process ends its session or the DPU control session
        changes; raise when the workload may no longer be registered."""
        connection.settimeout(1.0)
        while not self.stop.is_set():
            try:
                connection.recv(1)
                return
            except socket.timeout:
                pass
            if (
                self.control.session != control_session
                or process_start_time(process.pid) != process.start_time
            ):
                return
            snapshot = self.verifier.observed()
            if snapshot is None:
                raise ValueError("Kubernetes watch is no longer authoritative")
            self.verifier.authorize(workload, snapshot)

    def _retire(self, nonce: bytes) -> bool:
        """Wait for the DPU's proof of cleanup. A slot is never recycled on a
        timeout or a grace period; false only when the daemon stops first."""
        while not self.stop.is_set():
            try:
                if self.control.retire(nonce):
                    return True
            except (OSError, ValueError):
                pass
            self.stop.wait(0.1)
        return False
