"""ed25519 signing for signed messages (TB1, P5, D3).

Two named keys are used:
- ``orchestrator`` signs task specs so agents cannot self-assign scope (TB1).
- ``runner`` signs verdicts; the promoter verifies before merging (P5). A compromised
  runner cannot merge (it has no merge capability), and a forged verdict fails verification.

D3: v1 uses local keys; transparency-log countersigning is a deferred hardening milestone.
"""

from __future__ import annotations

from pathlib import Path

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)


def ensure_keypair(keys_dir: str, name: str) -> tuple[Path, Path]:
    d = Path(keys_dir)
    d.mkdir(parents=True, exist_ok=True)
    priv_path, pub_path = d / f"{name}_ed25519.key", d / f"{name}_ed25519.pub"
    if not priv_path.exists():
        priv = Ed25519PrivateKey.generate()
        priv_path.write_bytes(
            priv.private_bytes(
                encoding=serialization.Encoding.Raw,
                format=serialization.PrivateFormat.Raw,
                encryption_algorithm=serialization.NoEncryption(),
            )
        )
        pub_path.write_bytes(
            priv.public_key().public_bytes(
                encoding=serialization.Encoding.Raw,
                format=serialization.PublicFormat.Raw,
            )
        )
    return priv_path, pub_path


def sign(keys_dir: str, name: str, data: bytes) -> str:
    priv_path, _ = ensure_keypair(keys_dir, name)
    priv = Ed25519PrivateKey.from_private_bytes(priv_path.read_bytes())
    return priv.sign(data).hex()


def verify(keys_dir: str, name: str, data: bytes, signature_hex: str) -> bool:
    _, pub_path = ensure_keypair(keys_dir, name)
    pub = Ed25519PublicKey.from_public_bytes(pub_path.read_bytes())
    try:
        pub.verify(bytes.fromhex(signature_hex), data)
        return True
    except Exception:
        return False
