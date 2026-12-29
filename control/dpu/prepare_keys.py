#!/usr/bin/env python3
"""The private keys a DPU makes for itself, before its programs start.

The node key, by which the other DPUs know this one, is made once and kept. The
key for Linkerd is made at every start, with the request for the certificate
that the proxy sends to Linkerd's identity service.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey


def write_new(path: Path, content: bytes, mode: int) -> None:
    """Complete or not there: a key half written would be kept for good."""
    temporary = path.with_name(f".{path.name}.new")
    temporary.unlink(missing_ok=True)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC
    with os.fdopen(os.open(temporary, flags, mode), "wb") as file:
        file.write(content)
        file.flush()
        os.fsync(file.fileno())
    os.replace(temporary, path)


def prepare_node_key(path: Path) -> None:
    """`path` holds the raw private key, and `path` with .pub the public one in hex."""
    if not path.exists():
        write_new(path, Ed25519PrivateKey.generate().private_bytes_raw(), 0o400)
    public_key = Ed25519PrivateKey.from_private_bytes(path.read_bytes()).public_key()
    write_new(path.with_suffix(".pub"), public_key.public_bytes_raw().hex().encode() + b"\n", 0o644)


def prepare_linkerd_identity(directory: Path, name: str) -> None:
    key = ec.generate_private_key(ec.SECP256R1())
    request = (
        x509.CertificateSigningRequestBuilder()
        .subject_name(x509.Name([]))
        .add_extension(x509.SubjectAlternativeName([x509.DNSName(name)]), critical=False)
        .sign(key, hashes.SHA256())
    )
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    private_key = key.private_bytes(
        serialization.Encoding.DER,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    write_new(directory / "key.p8", private_key, 0o400)
    write_new(directory / "csr.der", request.public_bytes(serialization.Encoding.DER), 0o444)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--node-key", type=Path, required=True)
    parser.add_argument("--linkerd-name", required=True, help="the proxy's identity")
    parser.add_argument("--linkerd-dir", type=Path, required=True)
    args = parser.parse_args()
    prepare_node_key(args.node_key)
    prepare_linkerd_identity(args.linkerd_dir, args.linkerd_name)
    return 0


if __name__ == "__main__":
    sys.exit(main())
