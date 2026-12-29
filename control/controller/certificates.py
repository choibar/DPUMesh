"""The controller as the certificate authority of the hosts and DPUs.

A program on a node sends the public key it made and its ServiceAccount token.
Kubernetes says which account and which node the token belongs to. The account
decides whether the certificate is a host's or a DPU's, the node whose it is.
What the request itself says about names is ignored.
"""

from __future__ import annotations

import datetime
from pathlib import Path
from typing import Any, NamedTuple

from cryptography import x509
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

HOST_URI_PREFIX = "spiffe://dpumesh.io/node/"
DPU_URI_PREFIX = "spiffe://dpumesh.io/dpu/"

# What a token must be made for, so that one meant for another service is refused.
TOKEN_AUDIENCE = "dpumesh-controller"
NODE_CLAIM = "authentication.kubernetes.io/node-name"

LIFETIME = datetime.timedelta(hours=24)
CLOCK_SKEW = datetime.timedelta(minutes=5)


class CertificateRefused(RuntimeError):
    """The caller gets no certificate; the message says why."""


class TokenOwner(NamedTuple):
    account: str  # <namespace>/<name>
    node: str


def token_owner(review: dict[str, Any]) -> TokenOwner:
    """Who a TokenReview's answer names: a ServiceAccount's Pod on a node."""
    status = review.get("status") or {}
    if status.get("authenticated") is not True or TOKEN_AUDIENCE not in (
        status.get("audiences") or []
    ):
        raise CertificateRefused("Kubernetes does not accept the token")
    user = status.get("user") or {}
    kind, _, account = str(user.get("username", "")).partition("system:serviceaccount:")
    nodes = (user.get("extra") or {}).get(NODE_CLAIM) or []
    if kind or account.count(":") != 1 or len(nodes) != 1 or not nodes[0]:
        raise CertificateRefused("the token names no ServiceAccount on one node")
    return TokenOwner(account.replace(":", "/"), str(nodes[0]))


def requested_public_key(request_pem: str) -> ec.EllipticCurvePublicKey:
    """The key of a certificate request, which the requester proves to hold."""
    try:
        request = x509.load_pem_x509_csr(request_pem.encode("ascii"))
        key = request.public_key()
        if not request.is_signature_valid or not isinstance(key, ec.EllipticCurvePublicKey):
            raise CertificateRefused("the request needs a valid signature by an EC key")
    except (ValueError, InvalidSignature) as exc:
        raise CertificateRefused("malformed certificate request") from exc
    return key


class CertificateAuthority:
    def __init__(self, certificate: Path, key: Path) -> None:
        self.certificate = x509.load_pem_x509_certificate(certificate.read_bytes())
        self.key = serialization.load_pem_private_key(key.read_bytes(), password=None)
        if self.key.public_key() != self.certificate.public_key():
            raise ValueError(f"{key} is not the key of {certificate}")

    def _issue(
        self,
        key: ec.EllipticCurvePublicKey,
        common_name: str,
        names: list[x509.GeneralName],
        usages: list[x509.ObjectIdentifier],
    ) -> bytes:
        now = datetime.datetime.now(datetime.timezone.utc)
        certificate = (
            x509.CertificateBuilder()
            .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)]))
            .issuer_name(self.certificate.subject)
            .public_key(key)
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - CLOCK_SKEW)
            .not_valid_after(now + LIFETIME)
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .add_extension(x509.SubjectAlternativeName(names), critical=False)
            .add_extension(x509.ExtendedKeyUsage(usages), critical=False)
            .add_extension(
                x509.AuthorityKeyIdentifier.from_issuer_public_key(self.key.public_key()),
                critical=False,
            )
            .sign(self.key, hashes.SHA256())
        )
        return certificate.public_bytes(serialization.Encoding.PEM)

    def issue_host(self, key: ec.EllipticCurvePublicKey, node: str) -> bytes:
        """A host's name for its DPU. It serves nothing, and is not the DPU's name."""
        return self._issue(
            key,
            "dpumesh-host",
            [x509.UniformResourceIdentifier(HOST_URI_PREFIX + node)],
            [ExtendedKeyUsageOID.CLIENT_AUTH],
        )

    def issue_dpu(self, key: ec.EllipticCurvePublicKey, node: str) -> bytes:
        """A DPU's name, for the controller and for its host."""
        return self._issue(
            key,
            "dpumesh-dpu",
            [
                x509.UniformResourceIdentifier(DPU_URI_PREFIX + node),
                x509.DNSName(f"dpu.{node}.dpumesh"),
            ],
            [ExtendedKeyUsageOID.CLIENT_AUTH, ExtendedKeyUsageOID.SERVER_AUTH],
        )

    def issue_controller(self, name: str) -> bytes:
        """The controller's own certificate for the DNS name `name`, with its new key."""
        key = ec.generate_private_key(ec.SECP256R1())
        certificate = self._issue(
            key.public_key(),
            "dpumesh-controller",
            [x509.DNSName(name)],
            [ExtendedKeyUsageOID.SERVER_AUTH],
        )
        return private_key_pem(key) + certificate


def private_key_pem(key: ec.EllipticCurvePrivateKey) -> bytes:
    return key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
