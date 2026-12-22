"""The TLS control session with the paired DPU, and the registration assertions
sealed under it (src/transport/control/local_registration_protocol.h)."""

from __future__ import annotations

import hmac
import socket
import ssl
import struct
import threading
from pathlib import Path

from control.controller.client import mutual_tls_context
from control.host.workload_identity import IDENTITY_RECORD

PROTOCOL_MAGIC = b"DMESHLC2"  # DMESH_LOCAL_MAGIC
PROTOCOL_VERSION = 6  # DMESH_LOCAL_VERSION
# struct dmesh_local_request: operation, sequence, control session, connection nonce.
REQUEST = struct.Struct("<B7xQ16s32s")
# struct dmesh_local_response: magic, control session, sequence, status.
RESPONSE = struct.Struct("<8s16sQI")
OPERATION_PING = 1
OPERATION_UNREGISTER = 3
OPERATION_STATUS = 4
STATUS_OK = 0

# struct dmesh_registration_assertion_msg: this header, the identity record, the MAC.
ASSERTION_HEADER = struct.Struct("<BB2x")
ASSERTION_TYPE = 16  # DMESH_MSG_REG_ASSERTION
SEAL_LABEL = b"dpumesh-registration"


def seal(control_session: bytes, record: bytes) -> bytes:
    """The assertion of one identity record: HMAC-SHA256 over header and record
    under a key derived from the control session's id."""
    if len(record) != IDENTITY_RECORD.size:
        raise ValueError("not a canonical identity record")
    body = ASSERTION_HEADER.pack(ASSERTION_TYPE, PROTOCOL_VERSION) + record
    key = hmac.digest(control_session, SEAL_LABEL, "sha256")
    return body + hmac.digest(key, body, "sha256")


def read_response(stream: ssl.SSLSocket) -> tuple[bytes, int, int]:
    """The control session, sequence and status of the DPU's next response."""
    response = bytearray()
    while len(response) < RESPONSE.size:
        chunk = stream.recv(RESPONSE.size - len(response))
        if not chunk:
            raise ConnectionError("DPU control connection closed")
        response += chunk
    magic, session, sequence, status = RESPONSE.unpack(response)
    if magic != PROTOCOL_MAGIC:
        raise ConnectionError("DPU control response has another protocol's magic")
    return session, sequence, status


class DPUControl:
    """One session at a time. The DPU greets each connection with a new session
    id and admits it only after retiring the previous one, so what an old
    session sealed no longer verifies."""

    def __init__(
        self, address: tuple[str, int], server_name: str, ca: Path, certificate: Path, key: Path
    ) -> None:
        self.address = address
        self.server_name = server_name
        self.tls_context = mutual_tls_context(ca, certificate, key)
        self.lock = threading.Lock()
        self.stream: ssl.SSLSocket | None = None
        self.session: bytes | None = None
        self.sequence = 0

    def connect(self) -> None:
        with self.lock:
            if self.stream is not None:
                return
            with socket.create_connection(self.address, timeout=5) as connection:
                stream = self.tls_context.wrap_socket(connection, server_hostname=self.server_name)
            try:
                session, sequence, status = read_response(stream)
                if sequence or status or not any(session):
                    raise ConnectionError("invalid DPU control greeting")
            except Exception:
                stream.close()
                raise
            self.stream, self.session, self.sequence = stream, session, 0

    def request(self, operation: int, connection_nonce: bytes = bytes(32)) -> int:
        """The status the DPU answers with."""
        with self.lock:
            if self.stream is None:
                raise ConnectionError("DPU control session is unavailable")
            self.sequence += 1
            try:
                self.stream.sendall(
                    REQUEST.pack(operation, self.sequence, self.session, connection_nonce)
                )
                session, sequence, status = read_response(self.stream)
                if (session, sequence) != (self.session, self.sequence):
                    raise ConnectionError("DPU control response mismatch")
                return status
            except Exception:
                self.stream.close()
                self.stream = None
                raise

    def ping(self) -> None:
        if self.request(OPERATION_PING) != STATUS_OK:
            raise ConnectionError("DPU heartbeat refused")

    def retire(self, connection_nonce: bytes) -> bool:
        """End one connection's registration; true once the DPU holds nothing of
        it. A replacement session may ask: the DPU never reuses a nonce."""
        self.request(OPERATION_UNREGISTER, connection_nonce)
        return self.request(OPERATION_STATUS, connection_nonce) == STATUS_OK

    def seal(self, record: bytes) -> tuple[bytes, bytes]:
        """The sealed assertion and the session it is sealed under. Without a
        live session nothing is sealed, so registration fails closed."""
        with self.lock:
            if self.stream is None:
                raise ConnectionError("DPU control session is unavailable")
            return seal(self.session, record), self.session

    def close(self) -> None:
        with self.lock:
            if self.stream is not None:
                self.stream.close()
            self.stream = None
