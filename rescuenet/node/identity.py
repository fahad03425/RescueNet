from __future__ import annotations

import base64
import hashlib
import hmac
import json
from pathlib import Path
from typing import Any, Optional

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)

# Fields covered by origin Ed25519 signature (ttl is intentionally excluded so relays may decrement it)
SIGNED_EVENT_FIELDS = (
    "protocol_version",
    "event_id",
    "origin_node",
    "sequence_number",
    "event_type",
    "entity_id",
    "priority",
    "timestamp",
    "logical_clock",
    "vector_clock",
    "payload",
)


def canonical_event_bytes(event_dict: dict[str, Any]) -> bytes:
    """Serialize immutable event fields into deterministic canonical JSON bytes."""
    canonical = {field: event_dict.get(field) for field in SIGNED_EVENT_FIELDS}
    return json.dumps(canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode(
        "utf-8"
    )


class NodeIdentity:
    """Manages a node's persistent Ed25519 cryptographic identity."""

    def __init__(self, node_id: str, role: str, keys_dir: Path) -> None:
        self.node_id = node_id
        self.role = role
        self.keys_dir = keys_dir
        self.keys_dir.mkdir(parents=True, exist_ok=True)
        self._private_key_path = self.keys_dir / f"{node_id}_ed25519.pem"
        self._private_key = self._load_or_generate()
        self._public_key = self._private_key.public_key()

    def _load_or_generate(self) -> Ed25519PrivateKey:
        if self._private_key_path.exists():
            raw = self._private_key_path.read_bytes()
            key = serialization.load_pem_private_key(raw, password=None)
            if not isinstance(key, Ed25519PrivateKey):
                raise ValueError(f"Key at {self._private_key_path} is not Ed25519")
            return key
        key = Ed25519PrivateKey.generate()
        pem = key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
        self._private_key_path.write_bytes(pem)
        return key

    @property
    def public_key_b64(self) -> str:
        raw = self._public_key.public_bytes(
            encoding=serialization.Encoding.Raw,
            format=serialization.PublicFormat.Raw,
        )
        return base64.b64encode(raw).decode("ascii")

    def sign_event(self, event_dict: dict[str, Any]) -> str:
        sig = self._private_key.sign(canonical_event_bytes(event_dict))
        return base64.b64encode(sig).decode("ascii")

    @staticmethod
    def verify_event_signature(event_dict: dict[str, Any], public_key_b64: str) -> bool:
        sig_b64 = event_dict.get("signature")
        if not sig_b64 or not public_key_b64:
            return False
        try:
            pub_bytes = base64.b64decode(public_key_b64.encode("ascii"))
            sig_bytes = base64.b64decode(sig_b64.encode("ascii"))
            pub = Ed25519PublicKey.from_public_bytes(pub_bytes)
            pub.verify(sig_bytes, canonical_event_bytes(event_dict))
            return True
        except (InvalidSignature, ValueError, TypeError):
            return False

    @staticmethod
    def compute_internal_token(secret: str, sender_node_id: str) -> str:
        digest = hmac.new(
            secret.encode("utf-8"),
            sender_node_id.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        return f"{sender_node_id}:{digest}"

    @staticmethod
    def verify_internal_token(secret: str, token: Optional[str]) -> Optional[str]:
        if not token or ":" not in token:
            return None
        sender_id, provided_digest = token.split(":", 1)
        expected = hmac.new(
            secret.encode("utf-8"),
            sender_id.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        if hmac.compare_digest(provided_digest, expected):
            return sender_id
        return None


class TrustRegistry:
    """Local trust and role registry mapping node_id -> {public_key, role}."""

    def __init__(self, registry_path: Path, auto_trust: bool = True) -> None:
        self.registry_path = registry_path
        self.auto_trust = auto_trust
        self._entries: dict[str, dict[str, str]] = {}
        self._load()

    def _load(self) -> None:
        if self.registry_path.exists():
            try:
                data = json.loads(self.registry_path.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    self._entries = data
            except (json.JSONDecodeError, OSError):
                self._entries = {}

    def _save(self) -> None:
        self.registry_path.parent.mkdir(parents=True, exist_ok=True)
        self.registry_path.write_text(
            json.dumps(self._entries, indent=2, sort_keys=True),
            encoding="utf-8",
        )

    def register_node(self, node_id: str, public_key_b64: str, role: str = "NODE") -> bool:
        """Register or verify a node's public key. Returns False on key-mismatch spoofing."""
        existing = self._entries.get(node_id)
        if existing:
            if existing["public_key"] != public_key_b64:
                return False
            if role and existing.get("role") != role:
                existing["role"] = role
                self._save()
            return True
        self._entries[node_id] = {"public_key": public_key_b64, "role": role or "NODE"}
        self._save()
        return True

    def get_public_key(self, node_id: str) -> Optional[str]:
        entry = self._entries.get(node_id)
        return entry["public_key"] if entry else None

    def get_role(self, node_id: str) -> str:
        entry = self._entries.get(node_id)
        return entry.get("role", "NODE") if entry else "NODE"

    def is_responder(self, node_id: str) -> bool:
        return self.get_role(node_id) == "RESPONDER"

    def list_trusted(self) -> dict[str, dict[str, str]]:
        return dict(self._entries)
