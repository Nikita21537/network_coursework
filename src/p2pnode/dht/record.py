from __future__ import annotations

import json
import time
from dataclasses import dataclass


@dataclass(frozen=True)
class NodeRecord:
    node_id: bytes
    identity_public_key: bytes
    addresses: tuple[str, ...]
    sequence_number: int
    issued_at: int               # unix ms
    expires_at: int              # unix ms
    signature: bytes             # 64 байта Ed25519

    def __post_init__(self) -> None:
        if len(self.node_id) != 32:
            raise ValueError("node_id must be 32 bytes")
        if len(self.identity_public_key) != 32:
            raise ValueError("identity_public_key must be 32 bytes")
        if not self.addresses:
            raise ValueError("addresses must be non-empty")
        if self.sequence_number < 0:
            raise ValueError("sequence_number must be >= 0")
        if self.expires_at <= self.issued_at:
            raise ValueError("expires_at must be > issued_at")

    def canonical_body(self) -> bytes:
        body = {
            "node_id": self.node_id.hex(),
            "identity_public_key": self.identity_public_key.hex(),
            "addresses": list(self.addresses),
            "sequence_number": self.sequence_number,
            "issued_at": self.issued_at,
            "expires_at": self.expires_at,
        }
        return json.dumps(
            body, separators=(",", ":"), sort_keys=True
        ).encode("utf-8")

    def to_dict(self) -> dict:
        d = json.loads(self.canonical_body().decode("utf-8"))
        d["signature"] = self.signature.hex()
        return d

    @classmethod
    def from_dict(cls, d: dict) -> "NodeRecord":
        # FIX: KeyError/TypeError/ValueError → ValueError
        try:
            return cls(
                node_id=bytes.fromhex(d["node_id"]),
                identity_public_key=bytes.fromhex(
                    d["identity_public_key"]
                ),
                addresses=tuple(
                    str(a) for a in d["addresses"]
                ),
                sequence_number=int(d["sequence_number"]),
                issued_at=int(d["issued_at"]),
                expires_at=int(d["expires_at"]),
                signature=bytes.fromhex(d["signature"]),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(
                f"invalid NodeRecord dict: {exc}"
            ) from exc

    def is_expired(self, now_ms: int | None = None) -> bool:
        now = now_ms if now_ms is not None else int(time.time() * 1000)
        return now >= self.expires_at