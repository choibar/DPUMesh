#!/usr/bin/env python3
"""Gets this program's certificate from the controller, and renews it.

Runs beside the DRA driver on a host and beside the proxy on a DPU, which read
the file again when it changes. It holds the private key and the certificate.
The key is made here, anew for every certificate, and is not sent.
"""

from __future__ import annotations

import argparse
import json
import os
import ssl
import sys
import time
import urllib.request
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from control.controller.certificates import LIFETIME, private_key_pem  # noqa: E402

MAX_CERTIFICATE_BYTES = 16 * 1024
MAX_RETRY_SECONDS = 60.0


def write_private(path: Path, content: bytes) -> None:
    """Replaces `path` in one step by a file only its owner reads. Key and
    certificate share a file, so a reader never sees one of them renewed alone."""
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.new")
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_CLOEXEC | os.O_NOFOLLOW
    with os.fdopen(os.open(temporary, flags, 0o600), "wb") as file:
        file.write(content)
    os.replace(temporary, path)


def request_certificate(args: argparse.Namespace) -> None:
    """One new key and its certificate, installed in `args.output`."""
    key = ec.generate_private_key(ec.SECP256R1())
    request = (
        x509.CertificateSigningRequestBuilder()
        .subject_name(x509.Name([]))
        .sign(key, hashes.SHA256())
    )
    body = {
        "token": args.token_file.read_text(encoding="ascii").strip(),
        "request": request.public_bytes(serialization.Encoding.PEM).decode("ascii"),
    }
    tls = ssl.create_default_context(cafile=str(args.ca))
    tls.minimum_version = ssl.TLSVersion.TLSv1_3
    with urllib.request.urlopen(
        urllib.request.Request(
            args.controller.rstrip("/") + "/certificate",
            data=json.dumps(body).encode("ascii"),
            headers={"Content-Type": "application/json"},
        ),
        timeout=args.timeout,
        context=tls,
    ) as response:
        answer = response.read(MAX_CERTIFICATE_BYTES)
    if x509.load_pem_x509_certificate(answer).public_key() != key.public_key():
        raise ValueError("the certificate is for another key")
    write_private(args.output, private_key_pem(key) + answer)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--controller", required=True, help="https://host:port of the controller")
    parser.add_argument("--ca", type=Path, required=True, help="CA of the controller")
    parser.add_argument("--token-file", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--timeout", type=float, default=15.0)
    args = parser.parse_args()
    if not args.controller.startswith("https://"):
        parser.error("--controller must use https")
    return args


def main() -> int:
    args = parse_args()
    retry_seconds = 1.0
    while True:
        try:
            request_certificate(args)
        except (OSError, ValueError) as exc:
            print(f"dpumesh-certificate: {exc}", file=sys.stderr, flush=True)
            time.sleep(retry_seconds)
            retry_seconds = min(retry_seconds * 2, MAX_RETRY_SECONDS)
            continue
        retry_seconds = 1.0
        print(f"dpumesh-certificate: new certificate in {args.output}", flush=True)
        # The other half of its life is for a controller that is away.
        time.sleep(LIFETIME.total_seconds() / 2)


if __name__ == "__main__":
    sys.exit(main())
